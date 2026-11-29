"""Static guard for LLM-written dbt model SQL (Ruling R23). Nothing is rendered or executed here.

Layer 1 scans the UNMODIFIED text (comments and string literals included) for every Jinja opener
and requires each to be exactly `ref('x')`, `source('silver','tickets')` or `dim_key('col'[,'Label'])`.
Layer 2 substitutes those calls with placeholders and checks the sqlglot (spark) AST: one
SELECT/UNION/WITH..SELECT statement, only placeholder or CTE tables, no star except count(*),
only allowlisted Spark built-in functions, no PII identifier. The AST is the authority; a few
cheap text checks stay because they only ever add rejections.

Messages carry names only (model, function, table placeholders), never data.
"""
from __future__ import annotations

import re

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.tokens import TokenType

from agents.tools import _ALLOWED_FUNCS, _OPERATOR_FUNC_CLASSES, _spark_func_name

IDENT = r"[a-z_][a-z0-9_]*"
SOURCE_TABLES = frozenset({"tickets"})  # not tickets_quarantine: raw rows that failed validation
# gold needs a few more built-ins than the interactive agent tools
GOLD_FUNCS = _ALLOWED_FUNCS | frozenset(
    """collect_list collect_set array_agg percentile_cont percentile_disc last_day next_day make_date
    date_diff datediff timestampdiff timestampadd to_unix_timestamp unix_date unix_seconds try_to_timestamp
    nth_value first_value last_value cume_dist percent_rank try_add try_subtract try_multiply
    array array_distinct array_size map_keys map_values struct named_struct typeof not""".split()
)
RAW_PREFIX = re.compile(
    r"(?<![\w])(silver|bronze|meta|gold|spark_catalog|delta|parquet|text|csv|json|orc|avro|binaryfile|"
    r"information_schema)\s*\.\s*[\w`]", re.I)
_OPEN = re.compile(r"\{[{%#]")
_Q = r"""(['"])"""
_REF = re.compile(rf"\{{\{{\s*ref\(\s*{_Q}({IDENT})\1\s*\)\s*\}}\}}")
_SRC = re.compile(rf"\{{\{{\s*source\(\s*{_Q}silver\1\s*,\s*{_Q}({IDENT})\2\s*\)\s*\}}\}}")
_DK = re.compile(rf"\{{\{{\s*dim_key\(\s*{_Q}((?:{IDENT}\.)?{IDENT}|cast\(null as string\))\1\s*(?:,\s*{_Q}([A-Za-z0-9_ ]{{1,40}})\3\s*)?\)\s*\}}\}}")
_BAD_NODES = tuple(getattr(exp, n) for n in (
    "Command", "Create", "Insert", "Delete", "Update", "Merge", "Drop", "Alter", "Use", "Set", "Lateral",
    "Values", "Pragma", "Copy", "LoadData", "Grant", "TruncateTable", "Transaction", "Commit", "Rollback",
    "Analyze", "Cache", "Uncache", "Describe", "Show", "Refresh", "AlterTable") if hasattr(exp, n))
_QUERY_TRANSFORM = getattr(exp, "QueryTransform", None)
_ROOTS = (exp.Select, exp.Union, exp.Intersect, exp.Except)


def _jinja_errors(sql: str) -> tuple[list[str], str]:
    """Check every opener against the allowlist; return (errors, sql with calls replaced)."""
    errs: list[str] = []
    if re.search(r"\[\[|\[%", sql):
        errs.append("found [[ or [% delimiters: write dbt calls with real double curly braces")
    out: list[str] = []
    i = 0
    for m in _OPEN.finditer(sql):
        if m.start() < i:
            continue
        for rx, kind in ((_REF, "ref"), (_SRC, "src"), (_DK, "dk")):
            hit = rx.match(sql, m.start())
            if hit:
                break
        else:
            errs.append("only {{ ref('x') }}, {{ source('silver','tickets') }} and "
                        "{{ dim_key('col'[, 'Label']) }} Jinja is allowed anywhere (comments and literals included)")
            continue
        if kind == "src" and hit.group(3) not in SOURCE_TABLES:
            errs.append(f"source table {hit.group(3)!r} is not allowed; use one of {sorted(SOURCE_TABLES)}")
        if kind == "ref":
            rep = f" __ref__{hit.group(2)} "
        elif kind == "src":
            rep = f" __src__{hit.group(3)} "
        else:
            col = hit.group(2)
            rep = f" sha2(cast(coalesce({col}, 'u') as string), 256) "
        out.append(sql[i:m.start()])
        out.append(rep)
        i = hit.end()
    out.append(sql[i:])
    return sorted(set(errs)), "".join(out)


def _ast_errors(sql: str, pii: set[str]) -> list[str]:
    try:
        if any(t.token_type == TokenType.SEMICOLON for t in sqlglot.tokenize(sql, read="spark")):
            return ["must be a single statement (no semicolons)"]
        stmts = [s for s in sqlglot.parse(sql, read="spark") if s is not None]
    except SqlglotError:
        return ["SQL could not be parsed"]
    except Exception as e:
        return [f"SQL could not be parsed ({type(e).__name__})"]
    if len(stmts) != 1:
        return ["must be a single SELECT/WITH statement"]
    root = stmts[0]
    if not isinstance(root, _ROOTS):
        return [f"must be a SELECT/UNION/WITH..SELECT, got {type(root).__name__}"]
    ctes = {c.alias.lower() for c in root.find_all(exp.CTE)}
    errs: set[str] = set()
    for node in root.walk():
        if isinstance(node, _BAD_NODES) or (_QUERY_TRANSFORM and isinstance(node, _QUERY_TRANSFORM)):
            errs.add(f"{type(node).__name__} is not allowed")
        if isinstance(node, exp.Star) and not isinstance(node.parent, exp.Count):
            errs.add("wildcard * is only allowed inside count(*); list columns explicitly")
        if isinstance(node, exp.Table):
            name = node.name.lower()
            ok = isinstance(node.this, exp.Identifier) and not node.db and not node.catalog and (
                name.startswith(("__ref__", "__src__")) or name in ctes)
            if not ok:
                errs.add("tables must come from ref()/source() (or a CTE of this statement)")
        if isinstance(node, exp.Dot) and any(isinstance(n, exp.Func) for n in (node.this, node.expression)):
            errs.add("qualified function calls are not allowed")
        if isinstance(node, exp.Func) and not isinstance(node, _OPERATOR_FUNC_CLASSES):
            fn = _spark_func_name(node)
            if fn not in GOLD_FUNCS:
                errs.add(f"function {fn!r} is not allowed (Spark built-ins only)")
        if isinstance(node, exp.Identifier) and node.name.lower() in pii:
            errs.add(f"references PII column {node.name!r}")
    return sorted(errs)


def sql_errors(name: str, sql: str, pii: list[str]) -> list[str]:
    p = f"model {name}:"
    if not sql.strip():
        return [f"{p} sql is empty"]
    lowered = {n.lower() for n in pii}
    errs = [f"{p} {e}" for e in _jinja_errors(sql)[0]]
    if errs:
        return errs  # do not even parse text that still holds unallowed Jinja
    _, text = _jinja_errors(sql)
    flat = text.replace("`", "")
    if RAW_PREFIX.search(flat) or re.search(r"`[^`]*/[^`]*`", text):
        errs.append(f"{p} references a raw table schema or file path; use ref()/source() only")
    errs += [f"{p} {e}" for e in _ast_errors(text, lowered)]
    return errs

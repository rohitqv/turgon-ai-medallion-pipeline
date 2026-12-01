"""Static guard for LLM-written dbt model SQL (Ruling R23). Nothing is rendered or executed here.

Layer 1 scans the UNMODIFIED text (comments and string literals included) for every Jinja opener
and requires each to be exactly `ref('x')`, `source('silver','tickets')` or `dim_key('col'[,'Label'])`.
Layer 2 substitutes those calls with placeholders and lexes the result the way PostgreSQL does,
rejecting every construct where a lexer could disagree with Postgres about what is code, a string
or a comment (dollar quotes, E''/U&'' strings, backslashes, nested comments, control characters,
non-ASCII outside literals). Layer 3 checks the sqlglot (postgres) AST: one SELECT/UNION/WITH..SELECT
statement, only placeholder or CTE tables, no star except count(*), only GOLD_FUNCS (the
PostgreSQL allow-list, checked both on the parsed node and on the name as written before its
parenthesis), never a server/file/config function, only plain cast types, no PII identifier. The
AST is the authority; a few cheap text checks stay because they only ever add rejections.

The validation build then runs as the least-privilege role `dbt_proposal` (reads gold and only the
non-PII silver columns, so any whole-row reference fails in the database; owns only gold_proposal),
so this guard is not the only line of defence, but it is the main one.

Messages carry names only (model, function, table placeholders), never data.
"""
from __future__ import annotations

import re

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.tokens import TokenType

IDENT = r"[a-z_][a-z0-9_]*"
SOURCE_TABLES = frozenset({"tickets"})  # not tickets_quarantine: raw rows that failed validation
# PostgreSQL allow-list for model SQL (separate from the Spark list of the interactive tools).
# Rulings: `case` (sqlglot renders CASE and its inner If node as `case`) and `exists` (the EXISTS
# subquery predicate is an exp.Func) are syntax, not functions.
GOLD_FUNCS = frozenset(
    """count sum avg min max stddev stddev_samp stddev_pop variance var_samp var_pop percentile_cont percentile_disc mode
    row_number rank dense_rank ntile lag lead first_value last_value nth_value cume_dist percent_rank
    length char_length character_length lower upper trim ltrim rtrim btrim substr substring concat concat_ws
    coalesce nullif greatest least round floor ceil ceiling abs sign sqrt power exp ln log mod cast
    left right reverse replace translate initcap position strpos split_part regexp_replace starts_with
    md5 sha256 encode convert_to to_char to_date to_timestamp date_trunc date_part extract make_date age
    current_date current_timestamp now bool_and bool_or every array_agg string_agg
    case exists""".split()
)
# Rejected whatever GOLD_FUNCS says (defence against a future allow-list edit): server, file, config
# functions, and every function that serialises a whole row (they expose PII without naming it).
_DENIED_FUNC = re.compile(
    r"(pg_|dblink|lo_|query_to_xml)\w*|current_setting|set_config"
    r"|row|row_to_json|to_jsonb?|jsonb?_build_\w+|hstore\w*|record_\w+|hash_record\w*|quote_\w+"
    r"|num_nonnulls|num_nulls|\w+_out")
# `rel.name` where `name` is not a column is Postgres attribute notation for `name(rel)`, and that
# includes aggregates (`t.jsonb_agg` = jsonb_agg(t)): the whole row, PII included, as one value.
# The guard is handed no column list (only PII names), so it cannot tell a real column from a
# function by lookup; it rejects every name that is a function taking a whole row: the allow-list,
# the deny list, these families, and every PostgreSQL 16 catalog function callable with one
# record/anyelement/"any" argument (enumerated from pg_proc). The database is the second barrier:
# dbt_proposal holds SELECT only on the non-PII silver columns, so any whole-row use fails there.
_ATTR_FUNC = re.compile(
    r"jsonb?\w*|xml\w*|array_\w+|row_to_json|to_json\w*|string_agg|array_agg|hstore\w*|any_value"
    r"|\w+_(out|send)|count|concat|cume_dist|dense_rank|first_value|last_value|lag|lead|mode"
    r"|num_nonnulls|num_nulls|percent_rank|rank|hash_record\w*|record_\w+|quote_literal|quote_nullable"
    r"|pg_\w+")
# Operators sqlglot models as Func subclasses (`a ~ 'x'`, `a ^ b`): not calls, nothing to look up.
_OPERATOR_FUNC_CLASSES = (exp.RegexpLike, exp.Pow)
# Words written before `(` that are syntax, not function calls (`group by (`, `within group (`).
_CALL_SYNTAX = frozenset({"by", "group", "within", "sets"})
# SQL keywords sqlglot tokenizes as keywords that may legitimately precede `(`.
_KEYWORD_BEFORE_PAREN = frozenset(
    """in over as filter on and or not when then else select from join where having union intersect except
    all distinct is between like ilike using case any some exists limit offset cube rollup""".split())
_CAST_TYPES = frozenset(getattr(exp.DataType.Type, t) for t in (
    "TEXT VARCHAR CHAR NCHAR NVARCHAR BPCHAR INT BIGINT SMALLINT TINYINT DECIMAL FLOAT DOUBLE BOOLEAN "
    "DATE TIMESTAMP TIMESTAMPTZ TIMESTAMPNTZ TIME TIMETZ INTERVAL").split() if hasattr(exp.DataType.Type, t))
RAW_PREFIX = re.compile(
    r"(?<![\w])(silver|bronze|meta|gold|gold_proposal|spark_catalog|delta|parquet|text|csv|json|orc|avro|"
    r"binaryfile|information_schema|pg_catalog|pg_temp|public)\s*\.\s*[\w`]", re.I)
_OPEN = re.compile(r"\{[{%#]")
_Q = r"""(['"])"""
_REF = re.compile(rf"\{{\{{\s*ref\(\s*{_Q}({IDENT})\1\s*\)\s*\}}\}}")
_SRC = re.compile(rf"\{{\{{\s*source\(\s*{_Q}silver\1\s*,\s*{_Q}({IDENT})\2\s*\)\s*\}}\}}")
_DK = re.compile(rf"\{{\{{\s*dim_key\(\s*{_Q}((?:{IDENT}\.)?{IDENT}|cast\(null as text\))\1\s*(?:,\s*{_Q}([A-Za-z0-9_ ]{{1,40}})\3\s*)?\)\s*\}}\}}")
_BAD_NODES = tuple(getattr(exp, n) for n in (
    "Command", "Create", "Insert", "Delete", "Update", "Merge", "Drop", "Alter", "Use", "Set", "Lateral",
    "Values", "Pragma", "Copy", "LoadData", "Grant", "TruncateTable", "Transaction", "Commit", "Rollback",
    "Analyze", "Cache", "Uncache", "Describe", "Show", "Refresh", "AlterTable", "Version", "TableSample",
    "HistoricalData", "Lock", "Into") if hasattr(exp, n))
_QUERY_TRANSFORM = getattr(exp, "QueryTransform", None)
_ROOTS = (exp.Select, exp.Union, exp.Intersect, exp.Except)


def _jinja_errors(sql: str) -> tuple[list[str], str, set[str]]:
    """Check every opener against the allowlist; return (errors, sql with calls replaced, the exact
    placeholder table names produced). Placeholders are substituted without padding: the adjacency
    check guarantees the neighbouring characters cannot change tokenization."""
    errs: list[str] = []
    placeholders: set[str] = set()
    if "${" in sql:
        errs.append("'${' (Spark variable substitution) is not allowed")
    if re.search(r"__(ref|src)__", sql, re.I):
        errs.append("placeholder-like names (__ref__/__src__) are reserved")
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
        before = sql[m.start() - 1] if m.start() else " "
        after = sql[hit.end()] if hit.end() < len(sql) else " "
        if not (re.fullmatch(r"[\s(),;]", before) and re.fullmatch(r"[\s(),;]", after)):
            errs.append("a dbt call may only be preceded and followed by whitespace, ( ) , or the start/end of "
                        "the text (no concatenation, quoting or operators glued to it)")
            continue
        if kind == "ref":
            rep = f"__ref__{hit.group(2)}"
            placeholders.add(rep)
        elif kind == "src":
            rep = f"__src__{hit.group(3)}"
            placeholders.add(rep)
        else:
            col = hit.group(2)
            rep = f"encode(sha256(convert_to(cast(coalesce({col}, 'u') as text), 'UTF8')), 'hex')"  # the macro
        out.append(sql[i:m.start()])
        out.append(rep)
        i = hit.end()
    out.append(sql[i:])
    return sorted(set(errs)), "".join(out), placeholders


# Postgres truncates identifiers to NAMEDATALEN-1 bytes, so two longer names that differ only past
# byte 63 are the same name to Postgres but different names to the guard.
MAX_IDENT_BYTES = 63
_LONG_IDENT = f"identifier longer than {MAX_IDENT_BYTES} bytes is not allowed"


def _too_long(name: str) -> bool:
    return len(name.encode("utf-8")) > MAX_IDENT_BYTES


_NILADIC = frozenset({"user", "current_user", "session_user", "current_database", "current_catalog",
                      "current_schema", "current_role", "system_user", "input_file_name"})


def _lex_errors(sql: str) -> list[str]:
    """Walk the text the way PostgreSQL's lexer does (standard_conforming_strings on) and reject
    everything whose meaning could differ between Postgres and the guard's parser. Only '...'
    strings (with ''), "..." identifiers (with ""), -- line comments and un-nested /* */ comments
    remain, and those every SQL lexer reads alike."""
    errs: set[str] = set()
    if re.search(r"[\x00-\x08\x0b-\x1f\x7f]", sql):  # \r, \f, \v, NUL...: only \n and \t are allowed
        errs.add("control characters (only newline and tab) are not allowed")
    i, n = 0, len(sql)
    while i < n:
        c = sql[i]
        if sql.startswith("--", i):
            j = sql.find("\n", i)
            i = n if j < 0 else j
        elif sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            if j < 0:
                errs.add("unterminated /* comment")
                break
            if "/*" in sql[i + 2:j + 2]:  # Postgres nests, and reads `/*/` as a nested opener
                errs.add("nested /* comments are not allowed")
            i = j + 2
        elif c in "'\"":
            j = i + 1
            while True:
                j = sql.find(c, j)
                if j < 0 or not sql.startswith(c, j + 1):
                    break
                j += 2
            if j < 0:
                errs.add("unterminated string literal or quoted identifier")
                break
            if "\\" in sql[i + 1:j]:
                errs.add("backslashes in string literals and quoted identifiers are not allowed")
            if c == '"' and _too_long(sql[i + 1:j].replace('""', '"')):
                errs.add(_LONG_IDENT)
            i = j + 1
        elif c.isascii() and (c.isalnum() or c == "_"):  # a word: identifier, keyword or number
            j = re.compile(r"[A-Za-z0-9_]*").match(sql, i).end()
            if not c.isdigit() and _too_long(sql[i:j]):
                errs.add(_LONG_IDENT)
            if sql.startswith("'", j):
                # E'' escape strings; B''/X'' have no '' escape in Postgres; N''; typed literals glued on
                errs.add("prefixed literals (E'...' escape strings, B'', X'', N'') are not allowed; "
                         "write plain '...' literals, separated from names by a space")
            elif sql[j - 1] in "uU" and sql.startswith("&", j):
                errs.add("U&'...' unicode escape strings and identifiers are not allowed")
            i = j
        else:
            if c == "$":
                errs.add("'$' (dollar-quoted strings, parameters) is not allowed outside string literals")
            elif c == "\\":
                errs.add("backslashes are not allowed")
            elif c == "`":
                errs.add("backtick quoting is not allowed (PostgreSQL quotes identifiers with \"...\")")
            elif c == ";":
                errs.add("must be a single statement (no semicolons)")
            elif not c.isascii():
                errs.add("non-ASCII characters are only allowed inside string literals and comments")
            i += 1
    return sorted(errs)


def _pg_func_name(node: exp.Func) -> str:
    """The function name as PostgreSQL spells it (sqlglot's canonical sql_name can differ)."""
    if isinstance(node, exp.Anonymous):
        return str(node.name).lower()
    m = re.match(r"\s*([A-Za-z_]\w*)", node.sql(dialect="postgres", comments=False))
    return m.group(1).lower() if m else ""


def _func_errors(name: str) -> str | None:
    if _DENIED_FUNC.fullmatch(name) or name not in GOLD_FUNCS:
        return f"function {name!r} is not allowed (PostgreSQL built-ins from the allow-list only)"
    return None


def _written_call_errors(tokens) -> set[str]:
    """Every name written directly before `(` (comments and whitespace between are skipped by the
    tokenizer, as Postgres skips them) must be an allowed function, whatever sqlglot parses it into."""
    errs: set[str] = set()
    for tok, nxt in zip(tokens, tokens[1:]):
        if nxt.token_type != TokenType.L_PAREN:
            continue
        name = tok.text.lower()
        if tok.token_type == TokenType.IDENTIFIER:
            errs.add("quoted function names are not allowed")
        elif _DENIED_FUNC.fullmatch(name):
            errs.add(_func_errors(name))
        elif tok.token_type == TokenType.VAR:
            if name not in _CALL_SYNTAX and (err := _func_errors(name)):
                errs.add(err)
        elif re.fullmatch(r"[a-z_]\w*", name) and name not in _KEYWORD_BEFORE_PAREN and (err := _func_errors(name)):
            errs.add(err)  # a keyword-typed name (format, row, array, values...) used as a call
    return errs


def _scope_errors(node: exp.Expression, visible: frozenset[str], placeholders: set[str], errs: set[str]) -> None:
    """Scope-aware table check: a CTE is visible to later CTEs and to its own statement body only,
    never to itself or earlier CTEs (those would resolve to the catalog / session views)."""
    with_ = node.args.get("with")
    with_ = with_ if isinstance(with_, exp.With) else None
    vis = visible
    if with_ is not None:
        if with_.args.get("recursive"):
            errs.add("recursive CTEs are not allowed")
        for cte in with_.expressions:
            _scope_errors(cte.this, vis, placeholders, errs)
            vis = vis | {cte.alias.lower()}
    if isinstance(node, exp.Table):
        name = node.name
        ok = isinstance(node.this, exp.Identifier) and not node.db and not node.catalog and (
            name in placeholders or name.lower() in vis)
        if not ok:
            errs.add("tables must come from ref()/source() (or an earlier CTE visible in scope)")
    for key, val in node.args.items():
        if key == "with":
            continue
        for child in (val if isinstance(val, list) else [val]):
            if isinstance(child, exp.Expression):
                _scope_errors(child, vis, placeholders, errs)


def _relation_names(root: exp.Expression) -> set[str]:
    """Every name a row could be referenced by: aliases, CTE names, table names, and the names dbt
    renders ref()/source() to (`"db"."silver"."tickets"` -> `tickets`)."""
    names: set[str] = set()
    for node in root.walk():
        if isinstance(node, exp.TableAlias) and node.name:
            names.add(node.name.lower())
        elif isinstance(node, exp.Table) and node.name:
            name = node.name.lower()
            names.add(name)
            names.add(re.sub(r"^__(ref|src)__", "", name))
    return names


def _whole_row_errors(root: exp.Expression) -> set[str]:
    """Postgres lets a relation name stand for its whole row (`t`, `cast(t as text)`, `(t).col`) and
    calls single-argument functions and aggregates in attribute notation (`t.to_jsonb` = `to_jsonb(t)`,
    `t.jsonb_agg` = `jsonb_agg(t)`): both expose
    every column, PII included, without naming it."""
    errs: set[str] = set()
    rels = _relation_names(root)
    for node in root.walk():
        if isinstance(node, exp.Column) and not isinstance(node.this, exp.Star):
            name = node.name.lower()
            if not node.table and name in rels:
                errs.add("whole-row references are not allowed (name columns explicitly)")
            if node.table and (name in GOLD_FUNCS or _DENIED_FUNC.fullmatch(name) or _ATTR_FUNC.fullmatch(name)):
                errs.add("attribute-notation function calls on a row (t.func) are not allowed")
        if isinstance(node, exp.Dot) and not isinstance(node.this, (exp.Identifier, exp.Column, exp.Dot)):
            errs.add("field selection on a composite value ((x).field) is not allowed")
    return errs


def _ast_errors(sql: str, pii: set[str], placeholders: set[str]) -> list[str]:
    try:
        tokens = sqlglot.tokenize(sql, read="postgres")
        if any(t.token_type == TokenType.SEMICOLON for t in tokens):
            return ["must be a single statement (no semicolons)"]
        stmts = [s for s in sqlglot.parse(sql, read="postgres") if s is not None]
    except SqlglotError:
        return ["SQL could not be parsed"]
    except Exception as e:
        return [f"SQL could not be parsed ({type(e).__name__})"]
    if len(stmts) != 1:
        return ["must be a single SELECT/WITH statement"]
    root = stmts[0]
    if not isinstance(root, _ROOTS):
        return [f"must be a SELECT/UNION/WITH..SELECT, got {type(root).__name__}"]
    errs: set[str] = _written_call_errors(tokens)
    _scope_errors(root, frozenset(), placeholders, errs)
    errs |= _whole_row_errors(root)
    for node in root.walk():
        if isinstance(node, exp.Identifier) and _too_long(node.name) or (
                isinstance(node, exp.Anonymous) and _too_long(str(node.name))):
            errs.add(_LONG_IDENT)
        if isinstance(node, _BAD_NODES) or (_QUERY_TRANSFORM and isinstance(node, _QUERY_TRANSFORM)):
            errs.add(f"{type(node).__name__} is not allowed")
        if isinstance(node, exp.Star) and not isinstance(node.parent, exp.Count):
            errs.add("wildcard * is only allowed inside count(*); list columns explicitly")
        if isinstance(node, exp.TableAlias) and node.args.get("columns"):
            errs.add("column lists on table/CTE aliases are not allowed (positional renames hide columns)")
        if isinstance(node, exp.Column) and not node.table and node.name.lower() in _NILADIC:
            errs.add(f"{node.name.lower()} is not allowed")
        if isinstance(node, exp.Dot) and any(isinstance(n, exp.Func) for n in (node.this, node.expression)):
            errs.add("qualified function calls are not allowed")
        if isinstance(node, exp.Func) and not isinstance(node, _OPERATOR_FUNC_CLASSES):
            if err := _func_errors(_pg_func_name(node)):
                errs.add(err)
        if isinstance(node, exp.DataType) and node.this not in _CAST_TYPES:
            errs.add(f"type {node.sql(dialect='postgres')!r} is not allowed (use text, numeric, integer, "
                     "double precision, boolean, date, timestamp or interval)")
        if isinstance(node, exp.Identifier) and node.name.lower() in pii:
            errs.add(f"references PII column {node.name!r}")
    return sorted(errs)


def sql_errors(name: str, sql: str, pii: list[str]) -> list[str]:
    p = f"model {name}:"
    if not sql.strip():
        return [f"{p} sql is empty"]
    lowered = {n.lower() for n in pii}
    jerrs, text, placeholders = _jinja_errors(sql)
    if jerrs:
        return [f"{p} {e}" for e in jerrs]  # do not even parse text that still holds unallowed Jinja
    lex = _lex_errors(text)
    if lex:
        return [f"{p} {e}" for e in lex]  # never parse text Postgres might read differently
    errs: list[str] = []
    flat = re.sub(r'[`"]', "", text)
    if re.search(r"\bas\s+of\b|\btablesample\b|@\s*v?\d", flat, re.I):
        errs.append(f"{p} time travel (VERSION/TIMESTAMP AS OF) and TABLESAMPLE are not allowed")
    if RAW_PREFIX.search(flat) or re.search(r"`[^`]*/[^`]*`", text):
        errs.append(f"{p} references a raw table schema or file path; use ref()/source() only")
    try:
        errs += [f"{p} {e}" for e in _ast_errors(text, lowered, placeholders)]
    except Exception as e:  # never abort the run on a guard bug: reject, naming only the type
        errs.append(f"{p} could not be checked ({type(e).__name__}); rejected")
    return errs

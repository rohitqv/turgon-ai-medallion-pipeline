"""Static guard for the ad-hoc Spark SQL an agent sends to the `run_sql` tool.

`guard_select` accepts exactly one SELECT (sqlglot, Spark dialect) over `bronze_agent` only: an
AST node allowlist, Spark built-in functions only, no CTEs, at most 2 joins and none of them
cartesian, `${` rejected (Spark variable substitution). The statement is re-rendered from the AST
(no comments), re-parsed and re-checked; only that rendering, wrapped with a forced LIMIT, is
returned for execution. Nothing is executed here.

Not to be confused with `agents.gold.sql_guard`, which checks LLM-written dbt model SQL for
PostgreSQL: a different dialect, input and threat model.
"""
from __future__ import annotations

import re

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from agents.evidence.errors import ToolGuardError

ALLOWED_TABLES = frozenset({"bronze_agent"})
MAX_ROWS = 50
MAX_JOINS = 2

# Node-type allowlist: any AST node outside it (QueryTransform, CTE/With, Lateral, Unnest,
# Values, Hint, Pivot, table sampling, DDL/DML, ...) is rejected. Function nodes are further
# restricted by name below; operators come in through the Binary / Unary bases.
_ALLOWED_NODES = (
    exp.Select, exp.Union, exp.Intersect, exp.Except, exp.From, exp.Table, exp.TableAlias, exp.Alias,
    exp.Column, exp.Identifier, exp.Star, exp.Literal, exp.Null, exp.Boolean, exp.Where, exp.Group,
    exp.Having, exp.Qualify, exp.Order, exp.Ordered, exp.Limit, exp.Offset, exp.Join, exp.Subquery,
    exp.Paren, exp.Tuple, exp.Bracket, exp.Dot, exp.Distinct, exp.Window, exp.Filter, exp.Interval,
    exp.DataType, exp.DataTypeParam, exp.Var, exp.WindowSpec, exp.Between, exp.In, exp.Binary, exp.Unary, exp.Func,
)
# Spark built-ins only (sql_name of typed nodes / lowercase name of anonymous calls). No
# generators (explode, sequence, repeat, ...), reflection, file access or UDF-capable calls.
_ALLOWED_FUNCS = frozenset(
    """count sum avg mean min max stddev stddev_samp stddev_pop variance var_samp var_pop approx_count_distinct
    first last any_value median mode percentile approx_percentile percentile_approx row_number rank dense_rank
    ntile lag lead length char_length character_length bit_length lower upper lcase ucase trim ltrim rtrim btrim
    substr substring concat concat_ws coalesce nullif ifnull nvl nvl2 if case cast try_cast round floor ceil
    ceiling abs sign sqrt power pow exp ln log mod pmod greatest least isnull isnotnull isnan nanvl try_divide
    regexp_extract regexp_replace regexp_like rlike regexp split instr locate position replace translate initcap
    left right reverse startswith endswith contains chr ascii to_date to_timestamp date_format year month day
    dayofmonth dayofweek dayofyear hour minute second quarter weekofyear datediff date_add date_sub add_months
    months_between date_trunc trunc unix_timestamp from_unixtime current_date current_timestamp now size
    cardinality array_contains md5 sha sha1 sha2 hash crc32 count_if bool_and bool_or every some extract
    date_part substring_index levenshtein soundex exists""".split()
)
# Func classes whose Spark rendering is an infix operator (name cannot be read off the text).
_OPERATOR_FUNC_CLASSES = (exp.RegexpLike,)
_BANNED_FUNC_HINT = "only Spark built-in scalar/aggregate/window functions are allowed"

def _spark_func_name(node: exp.Func) -> str:
    """The function name as Spark spells it (sqlglot's canonical sql_name differs, e.g. to_date)."""
    if isinstance(node, exp.Anonymous):
        return str(node.name).lower()
    m = re.match(r"\s*([A-Za-z_]\w*)", node.sql(dialect="spark", comments=False))
    return m.group(1).lower() if m else ""


def _conjuncts(e: exp.Expression) -> list[exp.Expression]:
    while isinstance(e, exp.Paren):
        e = e.this
    if isinstance(e, exp.And):
        return _conjuncts(e.this) + _conjuncts(e.expression)
    return [e]


def _check_join(join: exp.Join, scope: set[str]) -> None:
    """Every join needs an equality between a column of the joined side and a column of another
    side (qualified by table alias); a top-level OR or any non-equi-only ON is a cartesian risk."""
    msg = "joins need an ON a.x = b.y equality between two different table aliases (no cartesian/CROSS/OR joins)"
    if join.args.get("kind") == "CROSS":
        raise ToolGuardError(msg)
    if join.args.get("using"):
        return
    on = join.args.get("on")
    if on is None:
        raise ToolGuardError(msg)
    top = on
    while isinstance(top, exp.Paren):
        top = top.this
    if isinstance(top, exp.Or):
        raise ToolGuardError(msg)
    right = join.this.alias_or_name.lower()  # Spark resolves qualifiers case-insensitively
    if not right:  # an unaliased side cannot be referenced; unqualified columns would resolve elsewhere
        raise ToolGuardError("joined tables/subqueries must have a name or alias; " + msg)
    for c in _conjuncts(on):
        if isinstance(c, exp.EQ) and isinstance(c.this, exp.Column) and isinstance(c.expression, exp.Column):
            l, r = c.this.table.lower(), c.expression.table.lower()
            if not l or not r:  # unqualified columns may resolve to either side (tautology risk)
                continue
            other = r if l == right else l if r == right else None
            if other and other != right and other in scope:  # other side must already be in scope
                return
    raise ToolGuardError(msg)


def _check_tree(root: exp.Expression) -> None:
    if not isinstance(root, (exp.Select, exp.Union, exp.Intersect, exp.Except)):
        raise ToolGuardError(f"only SELECT statements are allowed, got {type(root).__name__}")
    joins = 0
    for node in root.walk():
        if isinstance(node, (exp.CTE, exp.With)):
            raise ToolGuardError("WITH / CTEs are not allowed: use subqueries")
        if not isinstance(node, _ALLOWED_NODES):
            raise ToolGuardError(f"{type(node).__name__} is not allowed in agent SQL")
        if isinstance(node, exp.Func) and not isinstance(node, _OPERATOR_FUNC_CLASSES):
            name = _spark_func_name(node)
            if name not in _ALLOWED_FUNCS:
                raise ToolGuardError(f"function {name!r} is not allowed ({_BANNED_FUNC_HINT})")
        if isinstance(node, exp.Dot) and any(isinstance(n, exp.Func) for n in (node.this, node.expression)):
            raise ToolGuardError("qualified function calls are not allowed")
        if isinstance(node, exp.Table):
            if not isinstance(node.this, exp.Identifier) or node.db or node.catalog or node.name.lower() not in ALLOWED_TABLES:
                raise ToolGuardError(f"table {node.sql(dialect='spark')!r} is not allowed: query only {sorted(ALLOWED_TABLES)}")
        if isinstance(node, exp.Select) and node.args.get("joins"):
            frm = node.args.get("from")
            first = frm.this.alias_or_name.lower() if frm is not None and frm.this is not None else ""
            scope = {first} if first else set()  # an unaliased FROM subquery is never a valid join partner
            for j in node.args["joins"]:
                joins += 1
                _check_join(j, scope)
                scope.add(j.this.alias_or_name.lower())
    if joins > MAX_JOINS:
        raise ToolGuardError(f"at most {MAX_JOINS} joins are allowed")


def _parse_one_stmt(sql: str) -> exp.Expression:
    try:
        stmts = [x for x in sqlglot.parse(sql, read="spark") if x is not None]
    except SqlglotError as e:
        raise ToolGuardError(f"SQL parse error: {e}") from e
    except Exception as e:  # parser bugs (IndexError on malformed TRANSFORM, ...) are rejections too
        raise ToolGuardError(f"SQL could not be parsed ({type(e).__name__})") from e
    if len(stmts) != 1:
        raise ToolGuardError(f"exactly one statement is allowed, got {len(stmts)}")
    return stmts[0]


def guard_select(sql: str) -> str:
    """Validate `sql` as a single read-only SELECT over `bronze_agent`; return the SQL to execute.

    The parsed AST is rendered without comments, re-parsed and re-checked, and ONLY that
    rendering is returned, wrapped as `SELECT * FROM (<sql>) _q LIMIT 50` so the row cap holds
    whatever LIMIT the caller wrote (or omitted). Text containing `${` is rejected outright
    (Spark variable substitution would expand `${env:...}` inside string literals).
    """
    if "${" in sql:
        raise ToolGuardError("'${' (variable substitution) is not allowed")
    first = _parse_one_stmt(sql)
    _check_tree(first)
    rendered = first.sql(dialect="spark", comments=False)
    again = _parse_one_stmt(rendered)
    _check_tree(again)
    final = again.sql(dialect="spark", comments=False)
    if "${" in rendered or "${" in final:
        raise ToolGuardError("'${' (variable substitution) is not allowed")
    return f"SELECT * FROM ({final}) _q LIMIT {MAX_ROWS}"


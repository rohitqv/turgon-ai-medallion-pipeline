"""Read-only LangChain tools for the schema / DQ / review agents.

Every guardrail is enforced here in code, never by prompt:
  * `run_sql`: exactly one SELECT (sqlglot) over `bronze_agent` only, forced LIMIT 50, 5 s Spark
    job-group timeout, output capped at 50 rows / 4,000 chars. The statement is re-rendered from
    the AST (no comments), re-parsed and re-checked; only that rendering is executed.
  * all tools read the PII-masked `bronze_agent` view only and never write anything.
  * tools return strings and never raise: failures come back as "ERROR: <message>" so the
    graph can feed them to the model.
"""
from __future__ import annotations

import json
import re
import threading
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, TypeVar

import sqlglot
from langchain_core.tools import BaseTool, tool
from pydantic import ValidationError
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from sqlglot import exp
from sqlglot.errors import SqlglotError

from agents.evidence.profiler import VIEW, profile_one
from pipeline.silver.contracts import (_REF_PARAMS, ContractError, Rule, SchemaContract, _check_output_names,
                                       _referenced, validate_rule)
from pipeline.silver.engine import resolve_aliases
from pipeline.silver.enrich import load_seeds
from pipeline.common.spark import SUBST_CONF, no_variable_substitution  # noqa: F401
from pipeline.silver.rule_types import RULE_TYPES, RuleContext, is_null_token, reason_name

T = TypeVar("T")
_TOOL_LOCK = threading.Lock()
ALLOWED_TABLES = frozenset({"bronze_agent"})
MAX_ROWS = 50
MAX_CHARS = 4000
TIMEOUT_S = 5.0  # run_sql (spec)
TOOL_TIMEOUT_S = 30.0  # profile_column / test_cast / test_rule: bounded, but they scan the whole view
MAX_JOINS = 2
EXAMPLES = 10
TRUNC_MARK = "[truncated]"
CAST_TYPES = ("timestamp", "double", "int")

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


class ToolGuardError(Exception):
    """A tool call violated a code-enforced guardrail."""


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


# --------------------------------------------------------------------------- execution helpers


def _cap(text: str) -> str:
    if len(text) <= MAX_CHARS:
        return text
    return text[: MAX_CHARS - len(TRUNC_MARK) - 1] + "\n" + TRUNC_MARK


def _render(columns: list[str], rows: list) -> str:
    shown = rows[:MAX_ROWS]
    head = f"columns: {', '.join(columns)}; rows: {len(shown)}"
    lines = [json.dumps(r.asDict(recursive=True), default=str, ensure_ascii=False) for r in shown]
    return _cap("\n".join([head, *lines]))


def _with_timeout(spark: SparkSession, fn: Callable[[], T], seconds: float, what: str = "query") -> T:
    """Run `fn` in its own Spark job group; cancel the group after `seconds`."""
    sc = spark.sparkContext
    group = f"agent-tool-{uuid.uuid4().hex}"
    fired = threading.Event()

    def cancel() -> None:
        fired.set()
        sc.cancelJobGroup(group)

    timer = threading.Timer(seconds, cancel)
    timer.daemon = True
    # Spark expands ${env:X}/${system:X} inside SQL text before parsing: off while agent tools run
    # (guard_select also rejects '${'); restored in `finally`.
    with _TOOL_LOCK, no_variable_substitution(spark):  # conf + job group are session-global: serialize
        try:
            sc.setJobGroup(group, "agent read-only tool", interruptOnCancel=True)
            timer.start()
            return fn()
        except Exception as e:
            if fired.is_set():
                raise ToolGuardError(f"{what} timed out after {seconds:g}s") from e
            raise
        finally:
            timer.cancel()
            sc.setLocalProperty("spark.jobGroup.id", None)
            sc.setLocalProperty("spark.job.description", None)
            sc.setLocalProperty("spark.job.interruptOnCancel", None)


def _collect_sql(spark: SparkSession, sql: str) -> tuple[list[str], list]:
    df = spark.sql(sql)
    return list(df.columns), df.collect()


def _view(spark: SparkSession) -> DataFrame:
    # fail closed: only the registered temp view counts, never a same-named table
    try:
        registered = bool(spark.catalog.getTable(VIEW).isTemporary)  # temp views shadow tables
    except Exception:
        registered = False
    if not registered:
        raise ToolGuardError(f"temporary view {VIEW} is not registered")
    return spark.table(VIEW)


def _examples(df: DataFrame, affected, cols: list[str], reason: str | None) -> list[dict]:
    """Up to EXAMPLES affected rows: raw input values (`_raw_<col>`) plus the rule's reason."""
    sel = [F.col(f"_raw_{c}").alias(c) for c in cols]
    if reason and reason in df.columns:
        sel.append(F.col(reason).alias("reason"))
    rows = df.where(F.coalesce(affected, F.lit(False))).select(*sel).limit(EXAMPLES).collect()
    return [r.asDict() for r in rows]


def _apply_rule(rule: Rule, ctx: RuleContext, df: DataFrame, cols: list[str]) -> tuple[int, int, list[dict]]:
    raw = df.withColumns({f"_raw_{c}": F.col(c) for c in cols})
    out = RULE_TYPES[rule.type].apply(raw, rule, ctx)
    out_df = out.df.cache()
    try:
        affected = out_df.where(F.coalesce(out.affected, F.lit(False))).count()
        total = out_df.count()
        ex = _examples(out_df, out.affected, cols, reason_name(rule.id))
    finally:
        out_df.unpersist()
    return affected, total, ex


def _report(head: str, examples: list[dict]) -> str:
    lines = [head, f"examples (max {EXAMPLES}):"]
    lines += [json.dumps(e, default=str, ensure_ascii=False) for e in examples]
    return _cap("\n".join(lines))


def _guarded(fn: Callable[[], str]) -> str:
    """Run a tool body; every failure becomes an 'ERROR: ...' string for the model."""
    try:
        return fn()
    except (ToolGuardError, ContractError) as e:
        return f"ERROR: {e}"
    except ValidationError as e:
        return f"ERROR: invalid input: {e}"
    except Exception as e:  # Spark / Py4J errors: report, never raise to the LLM
        msg = " ".join(str(e).split())
        return f"ERROR: {type(e).__name__}: {msg[:500]}"


@dataclass
class CastStats:
    rule_type: str
    total: int
    considered: int
    ok: int
    failed: int
    rate: float
    examples: list[dict]


def cast_stats(df: DataFrame, column: str, target_type: str, formats: list[str]) -> CastStats:
    """Success of casting `column` of `df` to `target_type` via the silver rule types. Shared by the
    `test_cast` tool and by code validators (no text parsing). Raises ToolGuardError on bad input."""
    if target_type not in CAST_TYPES:
        raise ToolGuardError(f"target_type must be one of {list(CAST_TYPES)}, got {target_type!r}")
    if column not in df.columns:
        raise ToolGuardError(f"unknown column {column!r}; columns: {df.columns}")
    if target_type == "timestamp":
        if not formats:
            raise ToolGuardError("timestamp cast needs at least one format")
        rtype, params = "parse_timestamp", {"formats": list(formats)}
    elif target_type == "int":
        rtype, params = "parse_number", {"integer": True}
    elif list(formats) == ["money"]:
        rtype, params = "parse_money", {"allow_negative": True}
    else:
        rtype, params = "parse_number", {}
    rule = Rule(id="cast_test", type=rtype, columns=[column], params=params, action="flag",
                why="cast test", proposed_by="agent:test_cast")
    ctx = RuleContext(run_date=datetime.now(timezone.utc).date())
    considered = df.where(F.col(f"`{column}`").isNotNull() & ~is_null_token(F.col(f"`{column}`"))).count()
    failed, total, ex = _apply_rule(rule, ctx, df, [column])
    ok = considered - failed
    rate = round(ok / considered, 4) if considered else 0.0
    return CastStats(rtype, total, considered, ok, failed, rate, ex)


class CannotDryRun(Exception):
    """The rule is valid but reads columns that bronze_agent does not have (enrichment outputs)."""

    def __init__(self, columns: list[str]):
        super().__init__(f"cannot dry-run: columns {columns} are not in bronze_agent")
        self.columns = columns


@dataclass
class RuleStats:
    rule_id: str
    affected: int
    total: int
    examples: list[dict]

    @property
    def rate(self) -> float:
        return round(self.affected / self.total, 4) if self.total else 0.0


def _prepare_rule(spark: SparkSession, contract: SchemaContract | None, rule: Rule,
                  seeds_dir: Path | None) -> tuple[DataFrame, list[str], RuleContext]:
    """Validate `rule` against the masked view and return (view df, columns it reads, context)."""
    if contract is not None:
        _check_output_names(contract)  # load_rules-level contract checks
    df = _view(spark)
    if contract is None:
        available = set(df.columns)
    else:
        df = resolve_aliases(df, contract)
        available = {c.name for c in contract.columns} | {c for e in contract.enrichments for c in e.columns}
    validate_rule(rule, contract, available)
    df = _lineage_standins(df, rule)
    cols = list(dict.fromkeys([*rule.columns, *_referenced(rule.params)]))
    absent = [c for c in cols if c not in df.columns]
    if absent:
        raise CannotDryRun(absent)
    seeds = {}
    seed = rule.params.get("seed")
    if isinstance(seed, str):
        if seeds_dir is not None:
            sdir = seeds_dir
        else:
            from pipeline.common.settings import get_settings

            sdir = get_settings().seeds_dir
        seeds = load_seeds(spark, sdir)
        if seed not in seeds:
            raise ToolGuardError(f"seed {seed!r} not found in {sdir}")
    ctx = RuleContext(run_date=datetime.now(timezone.utc).date(), entity_values={}, seeds=seeds)
    return df, cols, ctx


def _lineage_standins(df: DataFrame, rule: Rule) -> DataFrame:
    """The masked view drops lineage (`_*`) columns, yet cross-row rule types read them: dedup and
    corroborate break ties on `_row_hash`, and dedup's `order_by` defaults to `_ingested_at`. Add
    stand-ins so those rules can still be dry-run: `_row_hash` hashes the masked row, any other
    lineage column a param names is NULL. Affected counts do not depend on which duplicate wins,
    and every stand-in is derived from the masked view, so the agent learns nothing new."""
    add: dict[str, Column] = {}
    if "_row_hash" not in df.columns:
        add["_row_hash"] = F.sha2(F.to_json(F.struct(*[F.col(f"`{c}`") for c in df.columns])), 256)
    params = RULE_TYPES[rule.type].params_model.model_validate(rule.params).model_dump() \
        if rule.type in RULE_TYPES else rule.params  # with defaults, e.g. dedup's order_by
    for key, value in params.items():
        if key not in _REF_PARAMS:
            continue
        for name in [value] if isinstance(value, str) else value if isinstance(value, list) else []:
            if isinstance(name, str) and name.startswith("_") and name not in df.columns and name not in add:
                add[name] = F.lit(None).cast("string")
    return df.withColumns(add) if add else df


def rule_stats(spark: SparkSession, contract: SchemaContract | None, rule: Rule,
               seeds_dir: Path | None = None) -> RuleStats:
    """Dry-run ONE rule on the masked `bronze_agent` view (no default rules). Shared by the `test_rule`
    tool and by code validators (no text parsing). Raises ContractError / ToolGuardError on invalid
    rules and CannotDryRun for rules reading enrichment outputs."""
    df, cols, ctx = _prepare_rule(spark, contract, rule, seeds_dir)
    affected, total, ex = _apply_rule(rule, ctx, df, cols)
    return RuleStats(rule.id, affected, total, ex)


def rule_affected_ids(spark: SparkSession, contract: SchemaContract | None, rule: Rule, id_column: str,
                      seeds_dir: Path | None = None) -> set[str]:
    """Values of `id_column` for the rows ONE rule affects on the view (same dry-run as `rule_stats`).
    Used by the evaluation harness to compare a rule's footprint with planted rows."""
    df, cols, ctx = _prepare_rule(spark, contract, rule, seeds_dir)
    raw = df.withColumns({f"_raw_{c}": F.col(c) for c in cols})
    out = RULE_TYPES[rule.type].apply(raw, rule, ctx)
    rows = out.df.where(F.coalesce(out.affected, F.lit(False))).select(F.col(id_column).cast("string")).collect()
    return {r[0] for r in rows}


# --------------------------------------------------------------------------- tools

TOOL_NAMES = ("profile_column", "run_sql", "test_cast", "test_rule")


def make_tools(
    spark: SparkSession,
    contract: SchemaContract | None,
    names: list[str] | None = None,
    seeds_dir: Path | None = None,
) -> list[BaseTool]:
    """Build the agent tools (all four, or only `names`). Unknown names raise ValueError."""
    if names is not None:
        unknown = sorted(set(names) - set(TOOL_NAMES))
        if unknown:
            raise ValueError(f"unknown tool(s) {unknown}; available: {list(TOOL_NAMES)}")

    def bounded(fn: Callable[[], str], what: str) -> str:
        return _guarded(lambda: _with_timeout(spark, fn, TOOL_TIMEOUT_S, what))

    @tool
    def profile_column(column: str) -> str:
        """Profile one column of the masked bronze view: null rate, null-token rate, distinct count, top values, length range and value shapes (digits->9, letters->A). PII columns report counts only."""

        def run() -> str:
            df = _view(spark)
            if column not in df.columns:
                raise ToolGuardError(f"unknown column {column!r}; columns: {df.columns}")
            return _cap(profile_one(df, column).model_dump_json())

        return bounded(run, "profile_column")

    @tool
    def run_sql(query: str) -> str:
        """Run ONE read-only SELECT against the view bronze_agent (no CTEs, no cartesian joins, Spark built-in functions only). At most 50 rows are returned (LIMIT is forced), 5 second timeout, output truncated to 4000 characters."""

        def run() -> str:
            sql = guard_select(query)
            _view(spark)
            cols, rows = _with_timeout(spark, lambda: _collect_sql(spark, sql), TIMEOUT_S)
            return _render(cols, rows)

        return _guarded(run)

    @tool
    def test_cast(column: str, target_type: str, formats: list[str]) -> str:
        """Test casting a bronze_agent column to target_type in {"timestamp","double","int"}. `formats` are Spark datetime patterns for timestamp (ignored for numbers; for double, ["money"] also strips currency symbols). Reports success rate over non-null, non-null-token values and up to 10 failing raw examples."""

        def run() -> str:
            st = cast_stats(_view(spark), column, target_type, formats)
            return _report(
                f"tested {column} as {target_type} ({st.rule_type}): total={st.total} considered={st.considered} "
                f"ok={st.ok} failed={st.failed} success_rate={st.rate}",
                st.examples,
            )

        return bounded(run, "test_cast")

    @tool
    def test_rule(rule_json: str) -> str:
        """Apply ONE proposed silver rule (JSON: id, type, columns, params, action, optional flag) to bronze_agent, with no default rules. Validates it against the contract rules first. Reports affected count, rate and up to 10 example rows (input columns + reason)."""

        def run() -> str:
            try:
                data = json.loads(rule_json)
            except json.JSONDecodeError as e:
                raise ToolGuardError(f"rule_json is not valid JSON: {e}") from e
            if not isinstance(data, dict):
                raise ToolGuardError("rule_json must be a JSON object")
            data.setdefault("why", "agent test")
            data.setdefault("proposed_by", "agent:test_rule")
            rule = Rule.model_validate(data)
            try:
                st = rule_stats(spark, contract, rule, seeds_dir)
            except CannotDryRun as e:
                return (f"rule {rule.id} is valid but cannot be dry-run: column(s) {e.columns} are enrichment "
                        "outputs and enrichments are not joined in bronze_agent")
            return _report(f"rule {rule.id} ({rule.type}, {rule.action}): affected={st.affected} total={st.total} "
                           f"rate={st.rate}", st.examples)

        return bounded(run, "test_rule")

    by_name = {t.name: t for t in (profile_column, run_sql, test_cast, test_rule)}
    return [by_name[n] for n in (names if names is not None else TOOL_NAMES)]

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
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, TypeVar

import sqlglot
from langchain_core.tools import BaseTool, tool
from pydantic import ValidationError
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from sqlglot import exp
from sqlglot.errors import SqlglotError

from agents.profiler import VIEW, profile_one
from pipeline.silver.contracts import ContractError, Rule, SchemaContract, _check_output_names, _referenced, validate_rule
from pipeline.silver.enrich import load_seeds
from pipeline.silver.rule_types import RULE_TYPES, RuleContext, is_null_token, reason_name

T = TypeVar("T")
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
    exp.DataType, exp.DataTypeParam, exp.Var, exp.Between, exp.In, exp.Binary, exp.Unary, exp.Func,
)
# Spark built-ins only (sql_name of typed nodes / lowercase name of anonymous calls). No
# generators (explode, sequence, repeat, ...), reflection, file access or UDF-capable calls.
_ALLOWED_FUNCS = frozenset(
    """count sum avg mean min max stddev stddev_samp stddev_pop variance var_samp var_pop approx_count_distinct
    first last any_value median mode percentile approx_percentile row_number rank dense_rank ntile lag lead
    length char_length character_length bit_length lower upper lcase ucase trim ltrim rtrim btrim substr substring
    concat concat_ws coalesce nullif ifnull nvl nvl2 if case cast try_cast round floor ceil ceiling abs sign sqrt
    power pow exp ln log mod pmod greatest least isnull isnotnull isnan regexp_extract regexp_replace regexp_like
    rlike regexp split instr locate position replace translate initcap left right reverse startswith endswith
    contains to_date to_timestamp date_format year month day dayofmonth dayofweek dayofyear hour minute second
    quarter weekofyear datediff date_add date_sub add_months months_between date_trunc trunc unix_timestamp
    from_unixtime current_date current_timestamp now size cardinality array_contains md5 sha1 sha2 hash crc32
    like ilike between not abs bool_and bool_or every some count_if sum_distinct collect_set_size
    extract date_part substring_index levenshtein soundex""".split()
)
_BANNED_FUNC_HINT = "only Spark built-in scalar/aggregate/window functions are allowed"


class ToolGuardError(Exception):
    """A tool call violated a code-enforced guardrail."""


def _check_tree(root: exp.Expression) -> None:
    if not isinstance(root, (exp.Select, exp.Union, exp.Intersect, exp.Except)):
        raise ToolGuardError(f"only SELECT statements are allowed, got {type(root).__name__}")
    joins = 0
    for node in root.walk():
        if isinstance(node, (exp.CTE, exp.With)):
            raise ToolGuardError("WITH / CTEs are not allowed: use subqueries")
        if not isinstance(node, _ALLOWED_NODES):
            raise ToolGuardError(f"{type(node).__name__} is not allowed in agent SQL")
        if isinstance(node, exp.Func) and not isinstance(node, (exp.Binary, exp.Unary)):
            name = (node.name if isinstance(node, exp.Anonymous) else node.sql_name()).lower()
            if name not in _ALLOWED_FUNCS:
                raise ToolGuardError(f"function {name!r} is not allowed ({_BANNED_FUNC_HINT})")
        if isinstance(node, exp.Dot) and any(isinstance(n, exp.Func) for n in (node.this, node.expression)):
            raise ToolGuardError("qualified function calls are not allowed")
        if isinstance(node, exp.Table):
            if not isinstance(node.this, exp.Identifier) or node.db or node.catalog or node.name.lower() not in ALLOWED_TABLES:
                raise ToolGuardError(f"table {node.sql(dialect='spark')!r} is not allowed: query only {sorted(ALLOWED_TABLES)}")
        if isinstance(node, exp.Join):
            joins += 1
            on, using = node.args.get("on"), node.args.get("using")
            if node.args.get("kind") == "CROSS" or not (using or (on is not None and on.find(exp.Column) is not None)):
                raise ToolGuardError("cartesian / comma / CROSS joins are not allowed: join with a column condition")
    if joins > MAX_JOINS:
        raise ToolGuardError(f"at most {MAX_JOINS} joins are allowed")


def guard_select(sql: str) -> str:
    """Validate `sql` as a single read-only SELECT over `bronze_agent`; return the SQL to execute.

    The parsed AST is rendered without comments, re-parsed and re-checked, and ONLY that
    rendering is returned, wrapped as `SELECT * FROM (<sql>) _q LIMIT 50` so the row cap holds
    whatever LIMIT the caller wrote (or omitted).
    """
    try:
        stmts = [s for s in sqlglot.parse(sql, read="spark") if s is not None]
    except SqlglotError as e:
        raise ToolGuardError(f"SQL parse error: {e}") from e
    if len(stmts) != 1:
        raise ToolGuardError(f"exactly one statement is allowed, got {len(stmts)}")
    _check_tree(stmts[0])
    rendered = stmts[0].sql(dialect="spark", comments=False)
    try:
        again = [s for s in sqlglot.parse(rendered, read="spark") if s is not None]
    except SqlglotError as e:
        raise ToolGuardError(f"SQL parse error: {e}") from e
    if len(again) != 1:
        raise ToolGuardError("exactly one statement is allowed")
    _check_tree(again[0])
    final = again[0].sql(dialect="spark", comments=False)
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
    sc.setJobGroup(group, "agent read-only tool", interruptOnCancel=True)
    timer.start()
    try:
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
    if not spark.catalog.tableExists(VIEW):
        raise ToolGuardError(f"view {VIEW} does not exist yet")
    return spark.table(VIEW)


def _resolve_aliases(df: DataFrame, contract: SchemaContract | None) -> DataFrame:
    """Rename contract aliases present in the view to contract names (as the silver engine does)."""
    if contract is None:
        return df
    for spec in contract.columns:
        if spec.name not in df.columns:
            alias = next((a for a in spec.aliases if a in df.columns), None)
            if alias:
                df = df.withColumnRenamed(alias, spec.name)
    return df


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
            cols, rows = _with_timeout(spark, lambda: _collect_sql(spark, sql), TIMEOUT_S)
            return _render(cols, rows)

        return _guarded(run)

    @tool
    def test_cast(column: str, target_type: str, formats: list[str]) -> str:
        """Test casting a bronze_agent column to target_type in {"timestamp","double","int"}. `formats` are Spark datetime patterns for timestamp (ignored for numbers; for double, ["money"] also strips currency symbols). Reports success rate over non-null, non-null-token values and up to 10 failing raw examples."""

        def run() -> str:
            if target_type not in CAST_TYPES:
                raise ToolGuardError(f"target_type must be one of {list(CAST_TYPES)}, got {target_type!r}")
            df = _view(spark)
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
            return _report(
                f"tested {column} as {target_type} ({rtype}): total={total} considered={considered} "
                f"ok={ok} failed={failed} success_rate={rate}",
                ex,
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
            if contract is not None:
                _check_output_names(contract)  # load_rules-level contract checks
            df = _resolve_aliases(_view(spark), contract)
            enrich = {c for e in contract.enrichments for c in e.columns} if contract else set()
            validate_rule(rule, contract, set(df.columns) | enrich)
            cols = list(dict.fromkeys([*rule.columns, *_referenced(rule.params)]))
            absent = [c for c in cols if c not in df.columns]
            if absent:
                raise ToolGuardError(f"column(s) {absent} are enrichment outputs, not available in bronze_agent")
            seeds = {}
            seed = rule.params.get("seed")
            if isinstance(seed, str):
                if seeds_dir is not None:
                    sdir = seeds_dir
                else:
                    from pipeline.settings import get_settings

                    sdir = get_settings().seeds_dir
                seeds = load_seeds(spark, sdir)
                if seed not in seeds:
                    raise ToolGuardError(f"seed {seed!r} not found in {sdir}")
            ctx = RuleContext(run_date=datetime.now(timezone.utc).date(), entity_values={}, seeds=seeds)
            affected, total, ex = _apply_rule(rule, ctx, df, cols)
            rate = round(affected / total, 4) if total else 0.0
            return _report(f"rule {rule.id} ({rule.type}, {rule.action}): affected={affected} total={total} rate={rate}", ex)

        return bounded(run, "test_rule")

    by_name = {t.name: t for t in (profile_column, run_sql, test_cast, test_rule)}
    return [by_name[n] for n in (names if names is not None else TOOL_NAMES)]

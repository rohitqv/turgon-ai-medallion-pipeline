"""Read-only LangChain tools for the schema / DQ / review agents.

Every guardrail is enforced here in code, never by prompt:
  * `run_sql`: exactly one SELECT (sqlglot), only the agent views, forced LIMIT 50, 5 s Spark
    job-group timeout, output capped at 50 rows / 4,000 chars.
  * all tools read the PII-masked `bronze_agent` view only and never write anything.
  * tools return strings and never raise: failures come back as "ERROR: <message>" so the
    graph can feed them to the model.
"""
from __future__ import annotations

import json
import re
import threading
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Callable

import sqlglot
from langchain_core.tools import BaseTool, tool
from pydantic import ValidationError
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from sqlglot import exp
from sqlglot.errors import SqlglotError

from agents import profiler
from agents.profiler import VIEW, ColumnProfile
from pipeline.silver.contracts import ContractError, Rule, SchemaContract, _referenced, validate_rule
from pipeline.silver.enrich import load_seeds
from pipeline.silver.rule_types import RULE_TYPES, RuleContext, is_null_token, marker_name, reason_name

ALLOWED_TABLES = frozenset({"bronze_agent", "silver_agent"})
MAX_ROWS = 50
MAX_CHARS = 4000
TIMEOUT_S = 5.0
EXAMPLES = 10
TRUNC_MARK = "[truncated]"
CAST_TYPES = ("timestamp", "double", "int")

# Functions that read files or reflect into the JVM.
_DENIED_FUNCS = frozenset(
    {
        "read_files", "input_file_name", "input_file_block_start", "input_file_block_length",
        "reflect", "try_reflect", "java_method", "call_function", "from_xml", "schema_of_xml",
        "current_user", "session_user", "current_catalog", "current_database", "current_schema",
    }
)
_FORBIDDEN_NODES = tuple(
    getattr(exp, n)
    for n in ("DDL", "DML", "Insert", "Update", "Delete", "Merge", "Create", "Drop", "Alter", "Command",
              "Set", "Use", "Copy", "TruncateTable", "LoadData", "Describe", "Show")
    if hasattr(exp, n)
)
_SET_OPS = (getattr(exp, "SetOperation", exp.Union),)


class ToolGuardError(Exception):
    """A tool call violated a code-enforced guardrail."""


def guard_select(sql: str) -> str:
    """Validate `sql` as a single read-only SELECT over the agent views; return SQL with LIMIT 50.

    The returned statement is `SELECT * FROM (<sql>) _q LIMIT 50`, so the row cap holds whatever
    LIMIT the caller wrote (or omitted).
    """
    try:
        stmts = [s for s in sqlglot.parse(sql, read="spark") if s is not None]
    except SqlglotError as e:
        raise ToolGuardError(f"SQL parse error: {e}") from e
    if len(stmts) != 1:
        raise ToolGuardError(f"exactly one statement is allowed, got {len(stmts)}")
    root = stmts[0]
    if not isinstance(root, (exp.Select, *_SET_OPS)):
        raise ToolGuardError(f"only SELECT statements are allowed, got {type(root).__name__}")
    for node in root.walk():
        if isinstance(node, _FORBIDDEN_NODES):
            raise ToolGuardError(f"{type(node).__name__} is not allowed")
        if isinstance(node, exp.Func):
            names = {node.sql_name().lower(), (node.name or "").lower()}
            bad = names & _DENIED_FUNCS
            if bad:
                raise ToolGuardError(f"function {sorted(bad)[0]!r} is not allowed")
    ctes = {c.alias.lower() for c in root.find_all(exp.CTE)}
    for t in root.find_all(exp.Table):
        if isinstance(t.this, exp.Func):
            raise ToolGuardError("table-valued functions are not allowed")
        name = t.name.lower()
        if t.db or t.catalog or not (name in ALLOWED_TABLES or (name in ctes)):
            raise ToolGuardError(
                f"table {t.sql(dialect='spark')!r} is not allowed: query only {sorted(ALLOWED_TABLES)}"
            )
    inner = root.sql(dialect="spark")
    return f"SELECT * FROM ({inner}) _q LIMIT {MAX_ROWS}"


# --------------------------------------------------------------------------- execution helpers


def _cap(text: str) -> str:
    if len(text) <= MAX_CHARS:
        return text
    return text[: MAX_CHARS - len(TRUNC_MARK) - 1] + "\n" + TRUNC_MARK


def _render(columns: list[str], rows: list, total: int | None = None) -> str:
    shown = rows[:MAX_ROWS]
    head = f"columns: {', '.join(columns)}; rows: {len(shown)}"
    if len(rows) > MAX_ROWS or (total is not None and total > len(shown)):
        head += f" (of {total if total is not None else '>' + str(MAX_ROWS)})"
    lines = [json.dumps(r.asDict(recursive=True), default=str, ensure_ascii=False) for r in shown]
    return _cap("\n".join([head, *lines]))


def _run_with_timeout(spark: SparkSession, sql: str) -> list:
    sc = spark.sparkContext
    group = f"agent-sql-{uuid.uuid4().hex}"
    fired = threading.Event()

    def cancel() -> None:
        fired.set()
        sc.cancelJobGroup(group)

    timer = threading.Timer(TIMEOUT_S, cancel)
    timer.daemon = True
    sc.setJobGroup(group, "agent read-only query", interruptOnCancel=True)
    timer.start()
    try:
        return spark.sql(sql).collect()
    except Exception as e:
        if fired.is_set():
            raise ToolGuardError(f"query timed out after {TIMEOUT_S:g}s") from e
        raise
    finally:
        timer.cancel()
        sc.setLocalProperty("spark.jobGroup.id", None)
        sc.setLocalProperty("spark.job.description", None)
        sc.setLocalProperty("spark.job.interruptOnCancel", None)


def _view(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(VIEW):
        raise ToolGuardError(f"view {VIEW} does not exist yet")
    return spark.table(VIEW)


def _examples(df: DataFrame, affected, cols: list[str], reason: str | None) -> list[dict]:
    """Up to EXAMPLES affected rows: raw input values (`_raw_<col>`) plus the rule's reason."""
    sel = [F.col(f"_raw_{c}").alias(c) for c in cols]
    if reason and reason in df.columns:
        sel.append(F.col(reason).alias("reason"))
    rows = df.where(F.coalesce(affected, F.lit(False))).select(*sel).limit(EXAMPLES).collect()
    return [r.asDict() for r in rows]


def _apply_rule(spark: SparkSession, rule: Rule, ctx: RuleContext, df: DataFrame, cols: list[str]) -> tuple[int, int, list[dict]]:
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

    @tool
    def profile_column(column: str) -> str:
        """Profile one column of the masked bronze view: null rate, null-token rate, distinct count, top values, length range and value shapes (digits->9, letters->A). PII columns report counts only."""

        def run() -> str:
            df = _view(spark)
            if column not in df.columns:
                raise ToolGuardError(f"unknown column {column!r}; columns: {df.columns}")
            st = profiler._stats(df, [column])
            s, total = st[column], st["__total__"]["total"]
            c = profiler._clean(profiler._q(column).cast("string"))
            pii = column.lower() in {n.lower() for n in profiler._MASKED.get(VIEW, ())}
            prof = ColumnProfile(
                name=column,
                null_rate=profiler._rate(s["nulls"], total),
                null_token_rate=profiler._rate(s["tokens"], total),
                distinct=s["distinct"],
                top_values=[] if pii else profiler._top(df, c, profiler.TOP_VALUES, profiler.VALUE_TRUNC),
                min_len=s["lo"],
                max_len=s["hi"],
                shapes=[] if pii else profiler._top(df, profiler._shape(c), profiler.TOP_SHAPES, profiler.SHAPE_TRUNC),
            )
            return _cap(prof.model_dump_json())

        return _guarded(run)

    @tool
    def run_sql(query: str) -> str:
        """Run ONE read-only SELECT against the views bronze_agent / silver_agent. At most 50 rows are returned (LIMIT is forced), 5 second timeout, output truncated to 4000 characters."""

        def run() -> str:
            sql = guard_select(query)
            rows = _run_with_timeout(spark, sql)
            return _render(list(rows[0].asDict().keys()) if rows else [], rows)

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
            failed, _, ex = _apply_rule(spark, rule, ctx, df, [column])
            ok = considered - failed
            rate = round(ok / considered, 4) if considered else 0.0
            return _report(
                f"tested {column} as {target_type} ({rtype}): total={df.count()} considered={considered} "
                f"ok={ok} failed={failed} success_rate={rate}",
                ex,
            )

        return _guarded(run)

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
            df = _view(spark)
            validate_rule(rule, contract, set(df.columns))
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
            cols = list(dict.fromkeys([*rule.columns, *[c for c in _referenced(rule.params) if c in df.columns]]))
            affected, total, ex = _apply_rule(spark, rule, ctx, df, cols)
            rate = round(affected / total, 4) if total else 0.0
            return _report(f"rule {rule.id} ({rule.type}, {rule.action}): affected={affected} total={total} rate={rate}", ex)

        return _guarded(run)

    by_name = {t.name: t for t in (profile_column, run_sql, test_cast, test_rule)}
    return [by_name[n] for n in (names if names is not None else TOOL_NAMES)]

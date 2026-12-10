"""Read-only LangChain tools for the schema / DQ / review agents.

Every guardrail is enforced in code, never by prompt:
  * `run_sql`: exactly one SELECT over `bronze_agent` only (checked by `sql_guard.guard_select`),
    forced LIMIT 50, 5 s Spark job-group timeout, output capped at 50 rows / 4,000 chars.
  * `test_cast` / `test_rule` call the same `dry_run` functions the code validators use.
  * all tools read the PII-masked `bronze_agent` view only and never write anything.
  * tools return strings and never raise: failures come back as "ERROR: <message>" so the
    graph can feed them to the model.
"""
from __future__ import annotations

import json
import threading
import uuid
from pathlib import Path
from typing import Callable, TypeVar

from langchain_core.tools import BaseTool, tool
from pydantic import ValidationError
from pyspark.sql import SparkSession

from agents.evidence.dry_run import EXAMPLES, CannotDryRun, cast_stats, rule_stats
from agents.evidence.errors import ToolGuardError
from agents.evidence.profiler import bronze_view, profile_one
from agents.evidence.sql_guard import MAX_ROWS, guard_select
from pipeline.silver.contracts import ContractError, Rule, SchemaContract
from pipeline.common.spark import SUBST_CONF, no_variable_substitution  # noqa: F401

T = TypeVar("T")
_TOOL_LOCK = threading.Lock()
MAX_CHARS = 4000
TIMEOUT_S = 5.0  # run_sql (spec)
TOOL_TIMEOUT_S = 30.0  # profile_column / test_cast / test_rule: bounded, but they scan the whole view
TRUNC_MARK = "[truncated]"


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
            df = bronze_view(spark)
            if column not in df.columns:
                raise ToolGuardError(f"unknown column {column!r}; columns: {df.columns}")
            return _cap(profile_one(df, column).model_dump_json())

        return bounded(run, "profile_column")

    @tool
    def run_sql(query: str) -> str:
        """Run ONE read-only SELECT against the view bronze_agent (no CTEs, no cartesian joins, Spark built-in functions only). At most 50 rows are returned (LIMIT is forced), 5 second timeout, output truncated to 4000 characters."""

        def run() -> str:
            sql = guard_select(query)
            bronze_view(spark)
            cols, rows = _with_timeout(spark, lambda: _collect_sql(spark, sql), TIMEOUT_S)
            return _render(cols, rows)

        return _guarded(run)

    @tool
    def test_cast(column: str, target_type: str, formats: list[str]) -> str:
        """Test casting a bronze_agent column to target_type in {"timestamp","double","int"}. `formats` are Spark datetime patterns for timestamp (ignored for numbers; for double, ["money"] also strips currency symbols). Reports success rate over non-null, non-null-token values and up to 10 failing raw examples."""

        def run() -> str:
            st = cast_stats(bronze_view(spark), column, target_type, formats)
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

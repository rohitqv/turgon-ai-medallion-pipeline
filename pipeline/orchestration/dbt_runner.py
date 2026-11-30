"""Run the gold dbt project in-process, sharing the active SparkSession."""
from __future__ import annotations

from dataclasses import dataclass, field

from dbt.cli.main import dbtRunner
from pyspark.sql import SparkSession

from pipeline.common.settings import Settings
from pipeline.common.spark import no_variable_substitution


@dataclass
class DbtRunResult:
    success: bool
    failures: list[str] = field(default_factory=list)


def run_dbt(spark: SparkSession, settings: Settings, args: list[str]) -> DbtRunResult:
    """Invoke dbt with `args`; the `session` method reuses `spark` via getOrCreate."""
    # dbt-spark's `session` method picks up the active session; `spark` is used only for its conf.
    dbt_dir = str(settings.dbt_dir)
    full = [
        *args,
        "--project-dir", dbt_dir,
        "--profiles-dir", dbt_dir,
        "--target-path", str(settings.state_dir / "dbt_target"),
        "--log-path", str(settings.state_dir / "dbt_logs"),
    ]
    # Spark expands `${env:NAME}` in SQL text by default; model SQL is LLM-written, so never allow it.
    with no_variable_substitution(spark):
        res = dbtRunner().invoke(full)
    failures: list[str] = []
    if res.exception is not None:
        failures.append(str(res.exception))
    inner = res.result
    for r in getattr(inner, "results", None) or []:
        if str(getattr(r.status, "value", r.status)) in ("error", "fail"):
            failures.append(f"{r.node.name}: {r.message}")
    return DbtRunResult(success=bool(res.success) and not failures, failures=failures)


if __name__ == "__main__":  # `make docs`: generate then serve dbt docs on :8080
    import sys

    from pipeline.common.settings import get_settings
    from pipeline.common.spark import get_spark

    if sys.argv[1:] != ["docs"]:
        raise SystemExit("usage: python -m pipeline.orchestration.dbt_runner docs")
    _settings = get_settings()
    _spark = get_spark(_settings, app="dbt-docs")
    if run_dbt(_spark, _settings, ["docs", "generate"]).success:
        run_dbt(_spark, _settings, ["docs", "serve", "--port", "8080", "--host", "0.0.0.0"])

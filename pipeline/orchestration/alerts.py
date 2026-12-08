"""Threshold-based end-of-run alerts. `evaluate` is pure Python (no Spark)."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

import yaml
from pyspark.sql import SparkSession

from pipeline.orchestration.summary import block, paint, plural

REQUIRED_KEYS = (
    "quarantine_rate_fail",
    "row_count_change_warn",
    "null_rate_delta_warn",
    "unmapped_enum_warn",
    "parse_rate_warn",
    "dbt_test_failure",
)

_ALERTS_SCHEMA = (
    "run_id STRING, `check` STRING, severity STRING, value DOUBLE, "
    "threshold DOUBLE, message STRING"
)


@dataclass(frozen=True)
class Alert:
    check: str
    severity: Literal["warn", "fail"]
    value: float
    threshold: float
    message: str


@dataclass
class RunStats:
    rows_bronze: int
    rows_silver: int
    rows_quarantined: int
    null_rates: dict[str, float] = field(default_factory=dict)
    parse_rates: dict[str, float] = field(default_factory=dict)
    unmapped_rates: dict[str, float] = field(default_factory=dict)
    dbt_failures: list[str] = field(default_factory=list)


def load_thresholds(path: str | Path) -> dict:
    data = yaml.safe_load(Path(path).read_text()) or {}
    if not isinstance(data, dict):
        raise ValueError(f"thresholds file {path} must be a mapping")
    missing = [k for k in REQUIRED_KEYS if k not in data]
    if missing:
        raise ValueError(f"thresholds missing required keys: {', '.join(missing)}")
    return data


def evaluate(current: RunStats, previous: RunStats | None, thresholds: dict) -> list[Alert]:
    alerts: list[Alert] = []

    total = current.rows_silver + current.rows_quarantined
    if total > 0:
        rate = current.rows_quarantined / total
        limit = float(thresholds["quarantine_rate_fail"])
        if rate > limit:
            alerts.append(Alert(
                "quarantine_rate", "fail", rate, limit,
                f"quarantine rate {rate:.1%} exceeds {limit:.1%} "
                f"({current.rows_quarantined} of {total} rows)",
            ))

    for col, rate in current.parse_rates.items():
        limit = float(thresholds["parse_rate_warn"])
        if rate < limit:
            alerts.append(Alert(
                f"parse_rate:{col}", "warn", rate, limit,
                f"timestamp parse rate for {col} is {rate:.1%}, below {limit:.1%}",
            ))

    for col, rate in current.unmapped_rates.items():
        limit = float(thresholds["unmapped_enum_warn"])
        if rate > limit:
            alerts.append(Alert(
                f"unmapped_enum:{col}", "warn", rate, limit,
                f"unmapped enum values in {col} are {rate:.1%}, above {limit:.1%}",
            ))

    if current.dbt_failures:
        alerts.append(Alert(
            "dbt_test_failure", str(thresholds["dbt_test_failure"]),  # type: ignore[arg-type]
            float(len(current.dbt_failures)), 0.0,
            "dbt tests failed: " + ", ".join(current.dbt_failures),
        ))

    if previous is not None:
        prev_rows = previous.rows_bronze
        if prev_rows > 0:
            change = (current.rows_bronze - prev_rows) / prev_rows
            limit = float(thresholds["row_count_change_warn"])
            if abs(change) > limit:
                alerts.append(Alert(
                    "row_count_change", "warn", change, limit,
                    f"bronze rows changed {change:+.1%} "
                    f"({prev_rows} -> {current.rows_bronze}), limit +/-{limit:.0%}",
                ))
        limit = float(thresholds["null_rate_delta_warn"])
        for col, rate in current.null_rates.items():
            if col not in previous.null_rates:
                continue
            delta = rate - previous.null_rates[col]
            if abs(delta) > limit:
                alerts.append(Alert(
                    f"null_rate_delta:{col}", "warn", delta, limit,
                    f"null rate of {col} moved {delta * 100:+.1f} pts "
                    f"({previous.null_rates[col]:.1%} -> {rate:.1%})",
                ))

    alerts.sort(key=lambda a: (a.severity != "fail", a.check))
    return alerts


def persist(spark: SparkSession, run_id: str, alerts: list[Alert]) -> None:
    if not alerts:
        return
    from pipeline.common.meta import ensure_meta_tables

    ensure_meta_tables(spark)
    rows = [
        (run_id, a.check, a.severity, float(a.value), float(a.threshold), a.message)
        for a in alerts
    ]
    spark.createDataFrame(rows, _ALERTS_SCHEMA).write.format("delta").mode(
        "append"
    ).saveAsTable("meta.alerts")


def format_summary(
    alerts: list[Alert],
    current: RunStats,
    *,
    title: str = "Run summary",
    run_id: str | None = None,
    duration: float | None = None,
    color: bool = False,
) -> str:
    fails = sum(a.severity == "fail" for a in alerts)
    warns = sum(a.severity == "warn" for a in alerts)
    rows = [("run", run_id)] if run_id else []
    rows += [
        ("bronze", plural(current.rows_bronze, "row")),
        ("silver", plural(current.rows_silver, "row")),
        ("quarantined", plural(current.rows_quarantined, "row")),
    ]
    if duration is not None:
        rows.append(("duration", f"{duration:.1f}s"))
    rows.append(("alerts", f"{fails} fail, {warns} warn" if alerts else "none"))
    lines = [
        f"  {paint(f'{a.severity.upper():<4}', a.severity, color)}  {a.check:<28} "
        f"value={a.value:.4g} threshold={a.threshold:.4g}  {a.message}"
        for a in alerts
    ]
    return block(title, rows, lines, color=color)

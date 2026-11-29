"""Orchestrated pipeline run: bronze -> drift -> silver -> gold -> alerts (no LLM, no API key)."""
from __future__ import annotations

import dataclasses
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StructType, StringType

from pipeline.alerts import Alert, RunStats, evaluate, format_summary, load_thresholds, persist
from pipeline.bronze import _header, ingest
from pipeline.gold import run_dbt
from pipeline.meta import RunLog, ensure_meta_tables, new_run_id, table_version
from pipeline.settings import Settings, get_settings
from pipeline.silver.contracts import ContractError, SchemaContract, load_contract, load_rules
from pipeline.silver.drift import check_drift
from pipeline.silver.engine import CircuitBreakerTripped, RowConservationError, SilverResult, build_silver
from pipeline.silver.enrich import SeedMissingError
from pipeline.spark import get_spark

log = logging.getLogger("pipeline")


class _StageFailed(Exception):
    """Expected stage failure: recorded as a `failed` stage row, reported as one log line."""


def _versions(spark: SparkSession, tables: list[str]) -> dict[str, int]:
    out: dict[str, int] = {}
    for t in tables:
        if spark.catalog.tableExists(t):
            try:
                out[t] = table_version(spark, t)
            except Exception:  # not a Delta table (e.g. a view): no version to record
                continue
    return out


def _check_new_files(spark: SparkSession, settings: Settings, contract: SchemaContract, files: list[str]):
    """Drift per newly ingested file, from its own header (bronze's merged schema would hide missing columns)."""
    missing: dict[str, list[str]] = {}
    extra: set[str] = set()
    for name in files:
        cols = _header(Path(settings.root) / name)
        if not cols:
            continue
        df = spark.createDataFrame([], StructType([StructField(c, StringType()) for c in cols]))
        report = check_drift(spark, df, contract, None)
        if report.missing:
            missing[name] = report.missing
        extra.update(report.extra)
    return missing, sorted(extra)


def _rollback_files(spark: SparkSession, table: str, names: list[str]) -> None:
    """Un-ingest files that failed the drift gate so the next run sees (and rejects) them again."""
    for name in names:
        q = name.replace("'", "''")
        if spark.catalog.tableExists(table):
            spark.sql(f"DELETE FROM {table} WHERE _source_file = '{q}'")
        spark.sql(f"DELETE FROM meta.file_manifest WHERE source_file = '{q}'")


def _null_rates(spark: SparkSession, table: str) -> dict[str, float]:
    df = spark.table(table)
    cols = [c for c in df.columns if not c.startswith("_")]
    if not cols:
        return {}
    row = df.agg(F.count(F.lit(1)).alias("_n"), *[F.count(F.col(f"`{c}`")).alias(c) for c in cols]).first()
    n = row["_n"]
    return {c: (1 - row[c] / n if n else 0.0) for c in cols}


def _previous_stats(spark: SparkSession) -> RunStats | None:
    rows = spark.table("meta.run_stats").orderBy(F.col("created_at").desc()).limit(1).collect()
    return RunStats(**json.loads(rows[0]["stats_json"])) if rows else None


def _alerts_stage(spark, log_, run_id, thresholds, stats, extra_alerts, *, persist_stats=True) -> list[Alert]:
    with log_.stage("alerts") as rec:
        previous = _previous_stats(spark)
        alerts = evaluate(stats, previous, thresholds) + extra_alerts
        alerts.sort(key=lambda a: (a.severity != "fail", a.check))
        persist(spark, run_id, alerts)
        tables = ["meta.alerts"] if alerts else []
        if persist_stats:
            spark.createDataFrame(
                [(run_id, json.dumps(dataclasses.asdict(stats)), datetime.now(timezone.utc))],
                "run_id STRING, stats_json STRING, created_at TIMESTAMP",
            ).write.format("delta").mode("append").saveAsTable("meta.run_stats")
            tables.append("meta.run_stats")
        rec.rows_out = len(alerts)
        rec.delta_versions = _versions(spark, tables)
        rec.message = f"{sum(a.severity == 'fail' for a in alerts)} fail, {sum(a.severity == 'warn' for a in alerts)} warn"
    print(format_summary(alerts, stats))
    return alerts


def main(settings: Settings | None = None) -> int:
    settings = settings or get_settings()
    cfg = settings.config_dir
    try:  # fail fast, before any Spark work
        contract = load_contract(cfg / "silver_schema.yml")
        rules = load_rules(cfg / "silver_rules.yml", contract)
        thresholds = load_thresholds(cfg / "thresholds.yml")
    except (ContractError, ValueError, OSError) as e:
        log.error("config error: %s", " ".join(str(e).split()))
        return 1

    spark = get_spark(settings)
    ensure_meta_tables(spark)
    run_id = new_run_id()
    runlog = RunLog(spark, run_id)
    bronze_t, silver_t = f"bronze.{contract.source}", f"silver.{contract.source}"
    log.info("run %s starting", run_id)

    try:
        with runlog.stage("bronze") as rec:
            res = ingest(spark, settings.raw_dir, run_id, root=settings.root)
            rec.rows_out = res.rows
            rec.delta_versions = _versions(spark, [bronze_t, "meta.file_manifest"])
            rec.message = f"ingested {len(res.files_ingested)} file(s), skipped {len(res.files_skipped)}"
    except ValueError as e:
        log.error("bronze failed: %s", " ".join(str(e).split()))
        return 1

    extra_cols: list[str] = []
    try:
        with runlog.stage("drift") as rec:
            if not res.files_ingested:
                rec.message = "no new files"
            else:
                missing, extra_cols = _check_new_files(spark, settings, contract, res.files_ingested)
                rec.message = f"extra columns: {extra_cols}" if extra_cols else "no drift"
                if missing:
                    _rollback_files(spark, bronze_t, list(missing))
                    raise _StageFailed(
                        "blocking schema drift, required columns missing: "
                        + "; ".join(f"{f}: {cols}" for f, cols in missing.items())
                    )
    except _StageFailed as e:
        log.error("%s", e)
        return 1

    if not spark.catalog.tableExists(bronze_t):
        log.error("no bronze data: nothing to build (raw dir %s has no non-empty CSV files)", settings.raw_dir)
        return 1

    silver_result: SilverResult | None = None
    breaker: CircuitBreakerTripped | None = None
    try:
        with runlog.stage("silver") as rec:
            try:
                silver_result = build_silver(
                    spark, contract, rules, settings.seeds_dir, run_id,
                    datetime.now(timezone.utc).date(), float(thresholds["quarantine_rate_fail"]),
                )
            except CircuitBreakerTripped as e:
                breaker = e
                raise
            rec.rows_in, rec.rows_out = silver_result.rows_in, silver_result.rows_out
            rec.rows_quarantined = silver_result.rows_quarantined
            rec.delta_versions = _versions(spark, [silver_t, f"{silver_t}_quarantine"])
    except CircuitBreakerTripped:
        log.error("circuit breaker tripped: %s", breaker)
        res_ = breaker.result if breaker else None
        if res_ is not None:  # still surface the fail alert in meta.alerts and the summary
            stats = RunStats(res_.rows_in, res_.rows_out, res_.rows_quarantined, {}, res_.parse_rates, res_.unmapped_rates)
            _alerts_stage(spark, runlog, run_id, thresholds, stats, [], persist_stats=False)
        return 1
    except (RowConservationError, SeedMissingError) as e:
        log.error("silver failed: %s", " ".join(str(e).split()))
        return 1

    dbt_failures: list[str] = []
    try:
        with runlog.stage("gold") as rec:
            for args in (["seed"], ["build"]):
                dbt_failures += run_dbt(spark, settings, args).failures
            names = [r["tableName"] for r in spark.sql("SHOW TABLES IN gold").collect()]
            rec.delta_versions = _versions(spark, [f"gold.{n}" for n in names])
            if dbt_failures:
                raise _StageFailed(f"dbt failures: {dbt_failures}")
    except _StageFailed as e:
        log.error("gold failed: %s", " ".join(str(e).split())[:500])

    bronze_rows = spark.table(bronze_t).count()
    stats = RunStats(
        rows_bronze=bronze_rows,
        rows_silver=silver_result.rows_out,
        rows_quarantined=silver_result.rows_quarantined,
        null_rates=_null_rates(spark, silver_t),
        parse_rates=silver_result.parse_rates,
        unmapped_rates=silver_result.unmapped_rates,
        dbt_failures=dbt_failures,
    )
    extra_alerts = [
        Alert(f"drift_extra:{c}", "warn", 1.0, 0.0, f"column {c!r} is not in the schema contract")
        for c in extra_cols
    ]
    alerts = _alerts_stage(spark, runlog, run_id, thresholds, stats, extra_alerts)
    return 1 if any(a.severity == "fail" for a in alerts) else 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sys.exit(main())

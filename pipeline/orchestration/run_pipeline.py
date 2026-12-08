"""Run the full pipeline, or bronze/silver independently (no LLM, no API key)."""
from __future__ import annotations

import argparse
import csv
import dataclasses
import json
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg2.sql as sql
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StructType, StringType

from pipeline.orchestration.alerts import Alert, RunStats, evaluate, format_summary, load_thresholds, persist
from pipeline.bronze.ingest import _file_hash, _header, ingest
from pipeline.orchestration.dbt_runner import run_dbt
from pipeline.common.db import bootstrap, connect, list_tables, read_table
from pipeline.common.meta import RunLog, ensure_meta_tables, new_run_id, table_version
from pipeline.common.settings import Settings, get_settings
from pipeline.silver.contracts import ContractError, SchemaContract, load_contract, load_rules
from pipeline.silver.drift import check_drift
from pipeline.silver.engine import CircuitBreakerTripped, RowConservationError, SilverResult, build_silver
from pipeline.silver.enrich import SeedMissingError
from pipeline.silver.interface import ALL_PROVIDERS, interface_errors, interface_path, load_gold_interface
from pipeline.orchestration.summary import format_bronze, use_color
from pipeline.common.spark import get_spark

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


def _candidates(spark: SparkSession, raw_dir: Path) -> tuple[list[Path], list[str], dict[str, str]]:
    """Raw CSVs whose content hash is not yet in meta.file_manifest, names of those that are
    (already ingested), and files that cannot be hashed."""
    seen = {r.file_hash for r in spark.table("meta.file_manifest").select("file_hash").collect()}
    new: list[Path] = []
    already: list[str] = []
    problems: dict[str, str] = {}
    for p in sorted(Path(raw_dir).glob("*.csv")):
        try:
            if _file_hash(p) not in seen:
                new.append(p)
            else:
                already.append(p.name)
        except OSError as e:
            problems[p.name] = f"unreadable ({type(e).__name__})"
    return new, already, problems


def _check_candidates(spark: SparkSession, contract: SchemaContract | None, paths: list[Path]):
    """Drift per candidate file from its own header, before anything is ingested.

    Returns (clean paths, problems {file name: reason}, extra columns).
    """
    clean: list[Path] = []
    problems: dict[str, str] = {}
    extra: set[str] = set()
    for path in paths:
        try:
            cols = _header(path)
            empty = path.stat().st_size == 0
        except (OSError, UnicodeDecodeError, csv.Error) as e:
            problems[path.name] = f"unreadable ({type(e).__name__})"
            continue
        if not cols:
            if empty:
                clean.append(path)  # zero-byte file: nothing to check, ingest records it
            else:
                problems[path.name] = "first line is blank; cannot determine CSV header"
            continue
        if contract is None:  # first ingestion supplies the evidence for the schema agent
            clean.append(path)
            continue
        df = spark.createDataFrame([], StructType([StructField(c, StringType()) for c in cols]))
        report = check_drift(spark, df, contract, None)
        if report.missing:
            problems[path.name] = f"required columns missing: {report.missing}"
        else:
            clean.append(path)
        extra.update(report.extra)
    return clean, problems, sorted(extra)


def _null_rates(spark: SparkSession, settings: Settings, schema: str, table: str) -> dict[str, float]:
    df = read_table(spark, settings, schema, table)
    cols = [c for c in df.columns if not c.startswith("_")]
    if not cols:
        return {}
    row = df.agg(F.count(F.lit(1)).alias("_n"), *[F.count(F.col(f"`{c}`")).alias(c) for c in cols]).first()
    n = row["_n"]
    return {c: (1 - row[c] / n if n else 0.0) for c in cols}


def _previous_stats(spark: SparkSession) -> RunStats | None:
    rows = spark.table("meta.run_stats").orderBy(F.col("created_at").desc()).limit(1).collect()
    return RunStats(**json.loads(rows[0]["stats_json"])) if rows else None


def _alerts_stage(
    spark, log_, run_id, thresholds, stats, extra_alerts, *,
    persist_stats=True, title="Run summary", started: float | None = None,
) -> list[Alert]:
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
    duration = time.monotonic() - started if started is not None else None
    print(format_summary(alerts, stats, title=title, run_id=run_id, duration=duration, color=use_color()))
    return alerts


def main(settings: Settings | None = None, *, stage: str = "all") -> int:
    if stage not in {"all", "bronze", "silver"}:
        raise ValueError(f"unknown stage: {stage}")
    settings = settings or get_settings()
    contract = None
    try:  # fail fast, before any Spark work
        if stage != "bronze" or settings.contract_path.exists():
            contract = load_contract(settings.contract_path, settings.wiring_path)
        interface = []
        if stage != "bronze":
            rules = load_rules(settings.rules_path, contract, settings.manual_rules_path)
            thresholds = load_thresholds(settings.thresholds_path)
            # Full runs require gold's interface. Silver can be built before gold is designed,
            # but must honour an interface once one has been declared.
            if stage == "all" or interface_path(settings).exists():
                interface = interface_errors(load_gold_interface(interface_path(settings), contract.source), contract, rules.rules, ALL_PROVIDERS)
    except (ContractError, ValueError, OSError) as e:
        log.error("config error: %s", " ".join(str(e).split()))
        return 1
    if interface:
        log.error("config error: %s", "; ".join(interface))
        return 1

    bootstrap(settings)
    spark = get_spark(settings)
    ensure_meta_tables(spark)
    run_id = new_run_id()
    runlog = RunLog(spark, run_id)
    bronze_t = f"bronze.{contract.source if contract else 'tickets'}"
    log.info("run %s starting", run_id)
    started = time.monotonic()
    title = "Silver" if stage == "silver" else "Run summary"

    extra_cols: list[str] = []
    problems: dict[str, str] = {}
    clean: list[Path] = []
    if stage != "silver":
        already: list[str] = []
        try:
            with runlog.stage("drift") as rec:
                new, already, problems = _candidates(spark, settings.raw_dir)
                clean, bad, extra_cols = _check_candidates(spark, contract, new)
                problems.update(bad)
                rec.message = "no new files" if not (clean or problems) else (
                    "no contract yet; ingesting for schema discovery" if contract is None else
                    f"extra columns: {extra_cols}" if extra_cols else "no drift"
                )
                if problems:
                    detail = "; ".join(f"{n}: {r}" for n, r in problems.items())
                    rec.message = "blocked: " + detail
                    raise _StageFailed(f"blocking schema drift, not ingested: {detail}")
        except _StageFailed as e:
            log.error("%s", e)

        try:
            with runlog.stage("bronze") as rec:
                res = ingest(spark, settings.raw_dir, run_id, root=settings.root, only=clean)
                skipped = already + res.files_skipped
                rec.rows_out = res.rows
                rec.delta_versions = _versions(spark, [bronze_t, "meta.file_manifest"])
                rec.message = f"ingested {len(res.files_ingested)} file(s), skipped {len(skipped)}"
        except ValueError as e:
            log.error("bronze failed: %s", " ".join(str(e).split()))
            return 1
        print(format_bronze(
            run_id=run_id, ingested=res.files_ingested, skipped=skipped, blocked=sorted(problems),
            rows=res.rows, duration=time.monotonic() - started, color=use_color(),
        ))
        if problems:
            return 1

    if not spark.catalog.tableExists(bronze_t):
        log.error("no bronze data: run `make bronze` with non-empty CSV files in %s first", settings.raw_dir)
        return 1
    if stage == "bronze":
        return 0

    silver_result: SilverResult | None = None
    breaker: CircuitBreakerTripped | None = None
    try:
        with runlog.stage("silver") as rec:
            if stage == "silver":
                drift = check_drift(spark, spark.table(bronze_t), contract, None)
                if drift.missing:
                    raise _StageFailed(f"required columns missing from bronze: {drift.missing}")
                extra_cols = drift.extra
            try:
                silver_result = build_silver(
                    spark, contract, rules, settings.seeds_dir, run_id,
                    datetime.now(timezone.utc).date(), float(thresholds["quarantine_rate_fail"]), settings,
                )
            except CircuitBreakerTripped as e:
                breaker = e
                raise
            rec.rows_in, rec.rows_out = silver_result.rows_in, silver_result.rows_out
            rec.rows_quarantined = silver_result.rows_quarantined
    except CircuitBreakerTripped:
        log.error("circuit breaker tripped: %s", breaker)
        res_ = breaker.result if breaker else None
        if res_ is not None:  # still surface the fail alert in meta.alerts and the summary
            stats = RunStats(res_.rows_in, res_.rows_out, res_.rows_quarantined, {}, res_.parse_rates, res_.unmapped_rates)
            _alerts_stage(spark, runlog, run_id, thresholds, stats, [], persist_stats=False, title=title, started=started)
        return 1
    except (RowConservationError, SeedMissingError, _StageFailed) as e:
        log.error("silver failed: %s", " ".join(str(e).split()))
        return 1

    if stage == "silver":
        stats = RunStats(
            silver_result.rows_in, silver_result.rows_out, silver_result.rows_quarantined,
            _null_rates(spark, settings, "silver", contract.source),
            silver_result.parse_rates, silver_result.unmapped_rates,
        )
        alerts = _alerts_stage(
            spark, runlog, run_id, thresholds, stats, _drift_alerts(extra_cols),
            persist_stats=False,  # incomplete runs must not replace the full-run comparison baseline
            title=title, started=started,
        )
        return 1 if any(a.severity == "fail" for a in alerts) else 0

    dbt_failures: list[str] = []
    try:
        with runlog.stage("gold") as rec:
            for args in (["seed"], ["build"]):
                dbt_failures += run_dbt(settings, args).failures
            rec.rows_out = _gold_row_count(settings)
            if dbt_failures:
                raise _StageFailed(f"dbt failures: {dbt_failures}")
    except _StageFailed as e:
        log.error("gold failed: %s", " ".join(str(e).split())[:500])

    bronze_rows = spark.table(bronze_t).count()
    stats = RunStats(
        rows_bronze=bronze_rows,
        rows_silver=silver_result.rows_out,
        rows_quarantined=silver_result.rows_quarantined,
        null_rates=_null_rates(spark, settings, "silver", contract.source),
        parse_rates=silver_result.parse_rates,
        unmapped_rates=silver_result.unmapped_rates,
        dbt_failures=dbt_failures,
    )
    alerts = _alerts_stage(spark, runlog, run_id, thresholds, stats, _drift_alerts(extra_cols), started=started)
    return 1 if any(a.severity == "fail" for a in alerts) else 0


def _drift_alerts(extra_cols: list[str]) -> list[Alert]:
    return [
        Alert(f"drift_extra:{c}", "warn", 1.0, 0.0, f"column {c!r} is not in the schema contract")
        for c in extra_cols
    ]


def _gold_row_count(settings: Settings) -> int:
    """Total rows across the gold tables, one count query per table as `dbt_gold`."""
    conn = connect(settings, "dbt_gold")
    try:
        total = 0
        with conn.cursor() as cur:
            for name in list_tables(settings, "gold"):
                cur.execute(sql.SQL("select count(*) from {}").format(sql.Identifier("gold", name)))
                total += cur.fetchone()[0]
        return total
    finally:
        conn.close()


def cli(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=("all", "bronze", "silver"), default="all")
    args = parser.parse_args(argv)
    return main(stage=args.stage)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)  # "Closing down clientserver connection" on exit
    try:
        code = cli()
    finally:
        # Stop explicitly so the event log is finalised and the history server lists the run as completed.
        # Here, not in cli(): only the process entry point owns the session (tests share one).
        active = SparkSession.getActiveSession()
        if active is not None:
            active.stop()
    sys.exit(code)

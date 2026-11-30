from __future__ import annotations

import logging
import secrets
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Iterator

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

_DDL = {
    "meta.file_manifest": (
        "file_hash STRING, source_file STRING, rows BIGINT, "
        "ingested_at TIMESTAMP, run_id STRING"
    ),
    "meta.pipeline_runs": (
        "run_id STRING, stage STRING, status STRING, rows_in BIGINT, "
        "rows_out BIGINT, rows_quarantined BIGINT, started_at TIMESTAMP, "
        "finished_at TIMESTAMP, delta_versions MAP<STRING,BIGINT>, message STRING"
    ),
    "meta.alerts": (
        "run_id STRING, `check` STRING, severity STRING, value DOUBLE, "
        "threshold DOUBLE, message STRING"
    ),
    "meta.run_stats": "run_id STRING, stats_json STRING, created_at TIMESTAMP",
    "meta.column_tags": (
        "table_name STRING, column_name STRING, semantic_type STRING, "
        "sensitivity STRING, contract_version INT"
    ),
}

_RUNS_SCHEMA = _DDL["meta.pipeline_runs"]


def new_run_id() -> str:
    return f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{secrets.token_hex(3)}"


def ensure_meta_tables(spark: SparkSession) -> None:
    spark.sql("CREATE SCHEMA IF NOT EXISTS meta")
    for name, cols in _DDL.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS {name} ({cols}) USING delta")


@dataclass
class StageRecord:
    rows_in: int = 0
    rows_out: int = 0
    rows_quarantined: int = 0
    delta_versions: dict[str, int] = field(default_factory=dict)
    message: str = ""


class RunLog:
    def __init__(self, spark: SparkSession, run_id: str):
        self.spark = spark
        self.run_id = run_id

    def _write(self, name: str, status: str, rec: StageRecord, started: datetime) -> None:
        ensure_meta_tables(self.spark)
        row = (
            self.run_id,
            name,
            status,
            int(rec.rows_in),
            int(rec.rows_out),
            int(rec.rows_quarantined),
            started,
            datetime.now(timezone.utc),
            {k: int(v) for k, v in rec.delta_versions.items()},
            rec.message,
        )
        df = self.spark.createDataFrame([row], _RUNS_SCHEMA)
        df.write.format("delta").mode("append").saveAsTable("meta.pipeline_runs")

    @contextmanager
    def stage(self, name: str) -> Iterator[StageRecord]:
        rec = StageRecord()
        started = datetime.now(timezone.utc)
        try:
            yield rec
        except Exception as exc:
            text = " ".join(str(exc).split())[:300]
            rec.message = f"{type(exc).__name__}: {text}"
            try:
                self._write(name, "failed", rec, started)
            except Exception:
                logging.getLogger(__name__).exception(
                    "failed to write pipeline_runs row for stage %s", name
                )
            raise
        self._write(name, "success", rec, started)


def table_version(spark: SparkSession, table: str) -> int:
    row = spark.sql(f"DESCRIBE HISTORY {table}").selectExpr("max(version) AS v").first()
    return int(row.v)


def last_run_stats(spark: SparkSession, stage: str) -> dict | None:
    runs = spark.table("meta.pipeline_runs")
    rows = (
        runs.where((F.col("stage") == stage) & (F.col("status") == "success"))
        .orderBy("finished_at", ascending=False)
        .limit(1)
        .collect()
    )
    return rows[0].asDict() if rows else None

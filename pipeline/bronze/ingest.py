"""Bronze ingestion: raw CSV -> Delta `bronze.tickets` (all STRING + lineage).

Idempotent per file via sha256 of the file bytes recorded in meta.file_manifest.
"""
from __future__ import annotations

import csv
import hashlib
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, Row, StringType, StructField, StructType

from pipeline.common.meta import ensure_meta_tables

TABLE = "bronze.tickets"
_SEP = "\x1f"
_NULL = "\x00"


@dataclass
class BronzeResult:
    files_ingested: list[str] = field(default_factory=list)
    files_skipped: list[str] = field(default_factory=list)
    rows: int = 0


def _file_hash(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _header(path: Path) -> list[str]:
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        return next(csv.reader(f), [])


def _source_name(path: Path, root: Path) -> str:
    path, root = path.resolve(), root.resolve()
    try:
        return path.relative_to(root).as_posix()
    except ValueError:
        return path.as_posix()


def _read_file(spark: SparkSession, path: Path, cols: list[str]):
    schema = StructType(
        [StructField(c, StringType(), True) for c in cols]
        + [StructField("_corrupt_record", StringType(), True)]
    )
    df = (
        spark.read.csv(
            str(path),
            schema=schema,
            header=True,
            multiLine=True,
            mode="PERMISSIVE",
            escape='"',
            columnNameOfCorruptRecord="_corrupt_record",
        )
    )
    # A single multiLine file is unsplittable (one partition), so zipWithIndex
    # preserves file order: index+1 is the 1-based data-record ordinal.
    out_schema = StructType(df.schema.fields + [StructField("_source_row", LongType(), False)])
    rdd = df.rdd.zipWithIndex().map(lambda r: Row(*r[0], r[1] + 1))
    return spark.createDataFrame(rdd, out_schema)


def read_strings(spark: SparkSession, path: Path):
    """All-STRING read of one CSV exactly as ingest reads it; no lineage, manifest or table writes."""
    cols = _header(path)
    if not cols:
        raise ValueError(f"{path}: cannot determine CSV header")
    return _read_file(spark, path, cols)


def header(path: Path) -> list[str]:
    return _header(path)


def _record(spark: SparkSession, fhash: str, name: str, n: int, run_id: str) -> None:
    manifest = spark.createDataFrame(
        [(fhash, name, n, datetime.now(timezone.utc), run_id)],
        "file_hash STRING, source_file STRING, rows BIGINT, ingested_at TIMESTAMP, run_id STRING",
    )
    manifest.write.format("delta").mode("append").saveAsTable("meta.file_manifest")


def ingest(
    spark: SparkSession, raw_dir: Path, run_id: str, root: Path | None = None, *, only: list[Path] | None = None
) -> BronzeResult:
    root = Path(root) if root is not None else Path.cwd()
    ensure_meta_tables(spark)
    spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    result = BronzeResult()
    seen = {r.file_hash for r in spark.table("meta.file_manifest").select("file_hash").collect()}

    paths = sorted(Path(p) for p in only) if only is not None else sorted(Path(raw_dir).glob("*.csv"))
    for path in paths:
        name = _source_name(path, root)
        fhash = _file_hash(path)
        if fhash in seen:
            result.files_skipped.append(name)
            continue
        cols = _header(path)
        if path.stat().st_size > 0 and not cols:
            raise ValueError(f"{path}: first line is blank; cannot determine CSV header")
        if path.stat().st_size == 0:  # zero-byte file: nothing to read; record it so it is skipped next run
            _record(spark, fhash, name, 0, run_id)
            seen.add(fhash)
            result.files_ingested.append(name)
            continue
        df = _read_file(spark, path, cols).cache()
        n = df.count()
        row_hash = F.sha2(
            F.concat_ws(_SEP, *[F.coalesce(F.col(f"`{c}`"), F.lit(_NULL)) for c in cols]), 256
        )
        out = (
            df.withColumn("_source_file", F.lit(name))
            .withColumn("_file_hash", F.lit(fhash))
            .withColumn("_row_hash", row_hash)
            .withColumn("_ingested_at", F.lit(datetime.now(timezone.utc)).cast("timestamp"))
            .withColumn("_run_id", F.lit(run_id))
        )
        # delete -> append -> manifest: a crash before the manifest insert is
        # healed on rerun because the delete clears the partial append.
        if spark.catalog.tableExists(TABLE):
            spark.sql(f"DELETE FROM {TABLE} WHERE _file_hash = '{fhash}'")
        (
            out.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(TABLE)
        )
        _record(spark, fhash, name, n, run_id)
        df.unpersist()
        seen.add(fhash)
        result.files_ingested.append(name)
        result.rows += n
    return result

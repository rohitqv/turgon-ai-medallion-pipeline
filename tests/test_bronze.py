import shutil
from pathlib import Path

import pytest
from pyspark.sql.types import StringType

from pipeline.bronze.ingest import ingest
from pipeline.common.meta import ensure_meta_tables

FIX = Path(__file__).parent / "fixtures" / "bronze"


@pytest.fixture(autouse=True)
def clean(spark):
    ensure_meta_tables(spark)
    spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    spark.sql("DROP TABLE IF EXISTS bronze.tickets")
    spark.sql("DELETE FROM meta.file_manifest")
    yield


def _raw(tmp_path, *names):
    d = tmp_path / "raw"
    d.mkdir()
    for n in names:
        shutil.copy(FIX / n, d / n)
    return d


def test_ingest_keeps_every_record(spark, tmp_path):
    res = ingest(spark, _raw(tmp_path, "small.csv"), "r1")
    assert res.rows == 5
    df = spark.table("bronze.tickets")
    assert df.count() == 5
    for f in df.schema.fields:
        if f.name != "_source_row" and f.name != "_ingested_at":
            assert isinstance(f.dataType, StringType), f.name
    assert df.where("description = 'Leak, kitchen sink'").count() == 1


def test_lineage_columns_populated(spark, tmp_path):
    ingest(spark, _raw(tmp_path, "small.csv"), "r1")
    df = spark.table("bronze.tickets")
    for c in ["_source_file", "_source_row", "_file_hash", "_row_hash", "_ingested_at", "_run_id"]:
        assert df.where(f"{c} IS NULL").count() == 0, c
    got = {r.ticket_id: r._source_row for r in df.collect()}
    assert got == {"T1": 1, "T2": 2, "T3": 3, "T4": 4, "T5": 5}
    assert df.select("_run_id").distinct().first()[0] == "r1"


def test_second_run_is_noop(spark, tmp_path):
    raw = _raw(tmp_path, "small.csv")
    ingest(spark, raw, "r1")
    res = ingest(spark, raw, "r2")
    assert len(res.files_skipped) == 1 and res.files_skipped[0].endswith("/small.csv")
    assert res.files_ingested == [] and res.rows == 0
    assert spark.table("bronze.tickets").count() == 5


def test_bom_crlf_multiline(spark, tmp_path):
    ingest(spark, _raw(tmp_path, "bom_crlf_multiline.csv"), "r1")
    df = spark.table("bronze.tickets")
    assert df.columns[0] == "ticket_id"
    assert df.count() == 3
    desc = df.where("ticket_id = 'T2'").first().description
    assert "Line one" in desc and "line two" in desc and "\n" in desc
    got = {r.ticket_id: r._source_row for r in df.collect()}
    assert got == {"T1": 1, "T2": 2, "T3": 3}


def test_header_only_file(spark, tmp_path):
    res = ingest(spark, _raw(tmp_path, "header_only.csv"), "r1")
    assert res.rows == 0 and len(res.files_ingested) == 1
    m = spark.table("meta.file_manifest").collect()
    assert len(m) == 1 and m[0].rows == 0


def test_partial_failure_rerun_no_double_count(spark, tmp_path):
    raw = _raw(tmp_path, "small.csv")
    ingest(spark, raw, "r1")
    spark.sql("DELETE FROM meta.file_manifest")  # simulate crash before manifest insert
    res = ingest(spark, raw, "r2")
    assert res.rows == 5
    assert spark.table("bronze.tickets").count() == 5


def test_root_relative_source_file(spark, tmp_path):
    raw = _raw(tmp_path, "small.csv")
    ingest(spark, raw, "r1", root=tmp_path)
    assert spark.table("bronze.tickets").first()._source_file == "raw/small.csv"


def test_zero_byte_file(spark, tmp_path):
    res = ingest(spark, _raw(tmp_path, "empty.csv"), "r1")
    assert res.rows == 0 and len(res.files_ingested) == 1
    m = spark.table("meta.file_manifest").collect()
    assert len(m) == 1 and m[0].rows == 0
    assert not spark.catalog.tableExists("bronze.tickets")
    res2 = ingest(spark, tmp_path / "raw", "r2")
    assert len(res2.files_skipped) == 1


def test_leading_blank_line_not_lost(spark, tmp_path):
    raw = _raw(tmp_path, "leading_blank.csv")
    with pytest.raises(ValueError, match="leading_blank.csv"):
        ingest(spark, raw, "r1")
    assert spark.table("meta.file_manifest").count() == 0


def test_only_limits_ingested_files(spark, tmp_path):
    raw = _raw(tmp_path, "small.csv", "header_only.csv")
    res = ingest(spark, raw, "r1", root=tmp_path, only=[raw / "small.csv"])
    assert [Path(f).name for f in res.files_ingested] == ["small.csv"]
    assert spark.table("meta.file_manifest").count() == 1

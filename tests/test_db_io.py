from datetime import datetime

import pytest
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pipeline.common import db


def _staging(settings):
    return [t for t in db.list_tables(settings, "silver") if t.endswith("__staging")]


def test_roundtrip_types(spark, settings):
    schema = T.StructType([
        T.StructField("s", T.StringType()),
        T.StructField("ts", T.TimestampType()),
        T.StructField("d", T.DoubleType()),
        T.StructField("i", T.IntegerType()),
        T.StructField("b", T.BooleanType()),
        T.StructField("arr", T.ArrayType(T.StringType())),
    ])
    rows = [("a", datetime(2024, 1, 2, 3, 4, 5), 1.5, 7, True, ["x", "y"]),
            (None, None, None, None, None, None)]
    df = spark.createDataFrame(rows, schema)
    db.write_tables_atomic(spark, settings, "silver", {"rt": df})
    out = db.read_table(spark, settings, "silver", "rt")
    assert out.dtypes == df.dtypes
    key = lambda r: (r.s is None, r.s)
    assert sorted(out.collect(), key=key) == sorted(df.collect(), key=key)


def test_swap_replaces_rows_and_drops_staging(spark, settings):
    db.write_tables_atomic(spark, settings, "silver", {"rt2": spark.range(3)})
    db.write_tables_atomic(spark, settings, "silver", {"rt2": spark.range(1)})
    assert db.read_table(spark, settings, "silver", "rt2").count() == 1
    tables = db.list_tables(settings, "silver")
    assert "rt2" in tables
    assert not _staging(settings)


def test_failed_write_keeps_live_tables(spark, settings):
    db.write_tables_atomic(spark, settings, "silver", {"a": spark.range(2), "b": spark.range(2)})
    bad = spark.range(3).select(F.raise_error(F.lit("boom")).alias("x"))
    with pytest.raises(Exception):
        db.write_tables_atomic(spark, settings, "silver", {"a": spark.range(5), "b": bad})
    assert db.read_table(spark, settings, "silver", "a").count() == 2
    assert db.read_table(spark, settings, "silver", "b").count() == 2
    assert not _staging(settings)


def test_comments_applied(spark, settings):
    df = spark.range(1).withColumnRenamed("id", "x")
    db.write_tables_atomic(spark, settings, "silver", {"c": df}, comments={"c": {"x": "it's a note"}})
    conn = db.connect(settings)
    try:
        with conn.cursor() as cur:
            cur.execute("select col_description('silver.c'::regclass, 1)")
            assert cur.fetchone()[0] == "it's a note"
    finally:
        conn.close()


def test_dbt_roles_can_read_swapped_table(spark, settings):
    db.write_tables_atomic(spark, settings, "silver", {"rd": spark.range(2)})
    conn = db.connect(settings, "dbt_gold")
    try:
        with conn.cursor() as cur:
            cur.execute("select count(*) from silver.rd")
            assert cur.fetchone()[0] == 2
    finally:
        conn.close()


def test_introspection(spark, settings):
    db.write_tables_atomic(spark, settings, "silver", {"intro": spark.range(1)})
    assert db.columns(settings, "silver", "intro") == [("id", "bigint")]
    assert db.table_oid(settings, "silver", "intro") is not None
    assert db.table_oid(settings, "silver", "nope_missing") is None
    first = db.table_oid(settings, "silver", "intro")
    db.write_tables_atomic(spark, settings, "silver", {"intro": spark.range(1)})
    assert db.table_oid(settings, "silver", "intro") != first

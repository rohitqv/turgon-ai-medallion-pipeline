import shutil
from pathlib import Path

import pytest
from pyspark.sql import Row

from agents.profiler import masked_bronze, profile

SRC = "bronze.prof_fixture"


@pytest.fixture
def fixture_view(spark):
    rows = []
    for i in range(30):
        dup = i < 10
        rows.append(
            Row(
                ticket_id=f"TKT-{100 + i}",
                created_at=f"2024-01-{(i % 9) + 10} 10:00:00",
                resolved_at=(f"2024-01-{(i % 9) + 10} 09:00:00" if i < 3 else f"2024-02-{(i % 9) + 10} 10:00:00"),
                status="Resolved" if i % 2 else "Open",
                notes=(f"Duplicate of ticket #{3000 + i}. Closing." if dup else f"Technician replaced part number {i} on site today ok"),
                submitted_by="Lisa Chen" if i % 3 else None,
                _run_id="r1",
            )
        )
    spark.createDataFrame(rows).write.mode("overwrite").saveAsTable(SRC)
    masked_bronze(spark, ["submitted_by"], source_table=SRC)
    yield "bronze_agent"
    spark.catalog.dropTempView("bronze_agent")
    spark.sql(f"DROP TABLE IF EXISTS {SRC}")


def test_masks_pii(spark, fixture_view):
    df = spark.table("bronze_agent")
    assert not [c for c in df.columns if c.startswith("_")]
    vals = [r[0] for r in df.select("submitted_by").collect()]
    assert sum(v is None for v in vals) == 10
    assert all(len(v) == 64 and int(v, 16) >= 0 for v in vals if v is not None)


def test_column_profile_basic(spark, fixture_view):
    p = profile(spark, text_columns=["notes"])
    col = {c.name: c for c in p.columns}
    assert p.row_count == 30
    assert col["submitted_by"].null_rate == round(10 / 30, 4)
    assert col["status"].distinct == 2
    assert col["status"].top_values == [("Open", 15), ("Resolved", 15)]
    assert any(s == "9999-99-99 99:99:99" for s, _ in col["created_at"].shapes)


def test_template_mining_finds_duplicate_reference(spark, fixture_view):
    p = profile(spark, text_columns=["notes"])
    tpl = dict(p.cross_row.templates["notes"])
    assert tpl["duplicate of ticket ##. closing."] == 10
    assert ("notes", "duplicate of ticket ##. closing.", 10) in p.cross_row.reference_candidates


def test_cross_column_order_check(spark, fixture_view):
    p = profile(spark, timestamp_order_pairs=[("created_at", "resolved_at")], presence_vs_enum=[("status", "submitted_by")])
    order = p.cross_column[0]
    assert (order.numerator, order.denominator) == (3, 30)
    assert len(order.examples) == 3
    pres = {c.name: c for c in p.cross_column[1:]}
    assert sum(c.denominator for c in pres.values()) == 30


def test_key_duplicates_and_determinism(spark, fixture_view):
    assert profile(spark, key="ticket_id").cross_row.key_duplicates_after_null_tokens == 0
    assert profile(spark).cross_row.key_duplicates_after_null_tokens == 0
    a = profile(spark, key="status").model_dump_json()
    assert profile(spark, key="status").model_dump_json() == a
    assert profile(spark, key="status").cross_row.key_duplicates_after_null_tokens == 28


@pytest.mark.real_data
def test_profile_size_budget(spark, tmp_path):
    from pipeline.bronze import ingest
    from pipeline.meta import ensure_meta_tables

    raw = Path(__file__).parent.parent / "data" / "raw" / "raw_tickets.csv"
    if not raw.exists():
        pytest.skip("raw_tickets.csv absent")
    ensure_meta_tables(spark)
    spark.sql("DROP TABLE IF EXISTS bronze.tickets")
    spark.sql("DELETE FROM meta.file_manifest")
    d = tmp_path / "raw"
    d.mkdir()
    shutil.copy(raw, d / raw.name)
    ingest(spark, d, "rt")
    masked_bronze(spark, ["submitted_by"])
    p = profile(spark, timestamp_order_pairs=[("created_at", "resolved_at")], presence_vs_enum=[("status", "resolution_notes")], key="ticket_id")
    out = p.model_dump_json()
    spark.catalog.dropTempView("bronze_agent")
    spark.sql("DROP TABLE IF EXISTS bronze.tickets")
    spark.sql("DELETE FROM meta.file_manifest")
    assert len(out) < 20000, len(out)

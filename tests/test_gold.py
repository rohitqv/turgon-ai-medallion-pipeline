from datetime import datetime as dt

import pytest
from pyspark.sql import types as T

from pipeline.gold import run_dbt

SILVER_SCHEMA = T.StructType(
    [
        T.StructField("ticket_id", T.StringType()),
        T.StructField("created_at", T.TimestampType()),
        T.StructField("resolved_at", T.TimestampType()),
        T.StructField("category", T.StringType()),
        T.StructField("category_canonical", T.StringType()),
        T.StructField("priority", T.StringType()),
        T.StructField("status", T.StringType()),
        T.StructField("building", T.StringType()),
        T.StructField("description", T.StringType()),
        T.StructField("assigned_to", T.StringType()),
        T.StructField("resolution_notes", T.StringType()),
        T.StructField("cost", T.DoubleType()),
        T.StructField("sla_hours", T.DoubleType()),
        T.StructField("date_order_flag", T.StringType()),
        T.StructField("status_date_conflict", T.StringType()),
        T.StructField("duplicate_claim_tier", T.StringType()),
        T.StructField("claimed_duplicate_of", T.StringType()),
        T.StructField("incident_id", T.StringType()),
        T.StructField("notes_implied_status", T.StringType()),
        T.StructField("notes_status_conflict", T.StringType()),
        T.StructField("inferred_category", T.StringType()),
        T.StructField("urgency_signal", T.StringType()),
        T.StructField("enrichment_status", T.StringType()),
        T.StructField("_bronze_row_hash", T.StringType()),
        T.StructField("_run_id", T.StringType()),
        T.StructField("_rules_applied", T.ArrayType(T.StringType())),
    ]
)

C0 = dt(2024, 3, 1, 8, 0, 0)


def _row(tid, status, *, created=C0, hours=None, sla=8.0, flag=None, cat="Plumbing", prio="High",
         bld="HQ", vendor="ABC Mechanical", cost=100.0, incident=None, dup_of=None):
    from datetime import timedelta

    resolved = created + timedelta(hours=hours) if hours is not None else None
    return {
        "ticket_id": tid, "created_at": created, "resolved_at": resolved, "category": cat,
        "category_canonical": cat, "priority": prio, "status": status, "building": bld,
        "description": "d", "assigned_to": vendor, "cost": cost, "sla_hours": sla,
        "date_order_flag": flag, "claimed_duplicate_of": dup_of, "incident_id": incident or tid,
        "_bronze_row_hash": "h" + tid, "_run_id": "run-1", "_rules_applied": [],
    }


ROWS = [
    _row("T1", "Resolved", hours=5),                                   # met
    _row("T2", "Open", hours=5),                                       # open -> NULL
    _row("T3", "Resolved", hours=5, flag="resolved_before_created"),   # flagged -> NULL
    _row("T4", "Resolved", hours=5, sla=None),                         # no sla -> NULL
    _row("T5", "Closed", hours=10, vendor="vendor tech"),              # missed
    _row("T6", "Escalated", cat=None, bld=None, vendor=None, cost=None, prio="Low"),
    _row("T7", "Open", incident="T1", dup_of="T1", cost=50.0),         # child of T1
    _row("T8", "Resolved", hours=2, created=dt(2024, 5, 20, 9, 0, 0), cat="Security", bld="Tower B",
         vendor="CityWide Electric", prio="Critical"),
    _row("T9", "In Progress", created=dt(2024, 6, 2, 9, 0, 0), vendor="Joe (in-house)"),
    _row("T10", "Closed", hours=1, created=dt(2024, 6, 3, 9, 0, 0), prio="Medium"),
    _row("T11", "Resolved", hours=30, created=dt(2024, 6, 4, 9, 0, 0), sla=24.0),
    _row("T12", "Open", created=dt(2024, 6, 5, 9, 0, 0), vendor="overnight crew"),
]


@pytest.fixture(scope="module")
def gold(spark, settings):
    df = spark.createDataFrame([[r.get(f.name) for f in SILVER_SCHEMA] for r in ROWS], SILVER_SCHEMA)
    spark.sql("DROP TABLE IF EXISTS silver.tickets")
    spark.sql("DROP TABLE IF EXISTS silver.tickets_quarantine")
    spark.sql("DROP TABLE IF EXISTS bronze.tickets")
    df.write.format("delta").saveAsTable("silver.tickets")
    spark.createDataFrame([], SILVER_SCHEMA).write.format("delta").saveAsTable("silver.tickets_quarantine")
    spark.createDataFrame([("T1",)], "ticket_id string").write.format("delta").saveAsTable("bronze.tickets")
    seed = run_dbt(spark, settings, ["seed"])
    build = run_dbt(spark, settings, ["build"])
    return seed, build


def test_dbt_build_on_fixture_silver(spark, gold):
    seed, build = gold
    assert seed.success, seed.failures
    assert build.success, build.failures
    assert spark.table("gold.fct_tickets").count() == spark.table("silver.tickets").select("ticket_id").distinct().count()
    assert "sla_coverage_pct" in spark.table("gold.mart_sla_performance").columns
    for t in spark.catalog.listTables("gold"):
        assert "submitted_by" not in spark.table(f"gold.{t.name}").columns, t.name
    assert spark.table("gold.dim_vendor").where("vendor = 'Unassigned'").count() == 1
    inc = spark.table("gold.fct_incidents").where("incident_id = 'T1'").first()
    assert inc.ticket_count == 2 and inc.total_cost == 150.0


def test_sla_definition(spark, gold):
    assert gold[1].success, gold[1].failures
    got = {r.ticket_id: r.sla_met for r in spark.table("gold.fct_tickets").collect()}
    assert got["T1"] is True
    assert got["T2"] is None   # Open with valid dates
    assert got["T3"] is None   # date_order_flag set
    assert got["T4"] is None   # sla_hours NULL
    assert got["T5"] is False
    hours = {r.ticket_id: r.resolution_hours for r in spark.table("gold.fct_tickets").collect()}
    assert hours["T1"] == pytest.approx(5.0) and hours["T2"] is None and hours["T3"] is None

from datetime import datetime as dt

import pytest
from pyspark.sql import types as T

from pipeline.orchestration.dbt_runner import run_dbt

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
        T.StructField("cost_flag", T.StringType()),
        T.StructField("created_at_flag", T.StringType()),
        T.StructField("resolved_at_flag", T.StringType()),
        T.StructField("priority_flag", T.StringType()),
        T.StructField("status_flag", T.StringType()),
        T.StructField("sla_hours_flag", T.StringType()),
        T.StructField("resolution_presence_flag", T.StringType()),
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
         bld="HQ", vendor="ABC Mechanical", cost=100.0, incident=None, dup_of=None, **extra):
    from datetime import timedelta

    resolved = created + timedelta(hours=hours) if hours is not None else None
    return {
        "ticket_id": tid, "created_at": created, "resolved_at": resolved, "category": cat,
        "category_canonical": cat, "priority": prio, "status": status, "building": bld,
        "description": "d", "assigned_to": vendor, "cost": cost, "sla_hours": sla,
        "date_order_flag": flag, "claimed_duplicate_of": dup_of, "incident_id": incident or tid,
        "_bronze_row_hash": "h" + tid, "_run_id": "run-1", "_rules_applied": [], **extra,
    }


ROWS = [
    _row("T1", "Resolved", hours=5),                                   # met
    _row("T2", "Open", hours=5, cost_flag="negative_cost"),                                      # open -> NULL
    _row("T3", "Resolved", hours=5, flag="resolved_before_created"),   # flagged -> NULL
    _row("T4", "Resolved", hours=5, sla=None, cost=None),                        # no sla -> NULL
    _row("T5", "Closed", hours=10, vendor="vendor tech"),              # missed
    _row("T6", "Escalated", cat=None, bld=None, vendor=None, cost=None, prio="Low"),
    _row("T7", "Escalated", incident="T1", dup_of="T1", cost=50.0, created=dt(2024, 3, 2, 8, 0, 0), hours=24, urgency_signal="high"),        # child of T1
    _row("T8", "Resolved", hours=2, created=dt(2024, 5, 20, 9, 0, 0), cat="Security", bld="Tower B",
         vendor="CityWide Electric", prio="Critical"),
    _row("T9", "In Progress", created=dt(2024, 6, 2, 9, 0, 0), vendor="Joe (in-house)"),
    _row("T10", "Closed", hours=1, created=dt(2024, 6, 3, 9, 0, 0), prio="Medium"),
    _row("T11", "Resolved", hours=30, created=dt(2024, 6, 4, 9, 0, 0), sla=24.0),
    _row("T12", "Open", created=dt(2024, 6, 5, 9, 0, 0), vendor="overnight crew"),
    _row("T13", "Pending Vendor", created=dt(2024, 6, 6, 9, 0, 0), prio="Unknown"),
    _row("T14", "Unknown", created=dt(2024, 6, 7, 9, 0, 0), prio=None, created_at_flag="unparseable"),  # undated in agent marts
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


def test_flags_pass_through(spark, gold):
    assert gold[1].success, gold[1].failures
    f = {r.ticket_id: r for r in spark.table("gold.fct_tickets").collect()}
    assert f["T2"].cost_flag == "negative_cost" and f["T3"].date_order_flag == "resolved_before_created"
    assert f["T7"].urgency_signal == "high" and f["T7"].claimed_duplicate_of == "T1"
    for c in ("notes_status_conflict", "enrichment_status", "inferred_category", "duplicate_claim_tier"):
        assert c in spark.table("gold.fct_tickets").columns


def test_incident_takes_root_timing(spark, gold):
    inc = spark.table("gold.fct_incidents").where("incident_id = 'T1'").first()
    assert inc.created_at == C0 and inc.resolved_at == dt(2024, 3, 1, 13, 0, 0)  # root T1, not child T7
    assert inc.resolution_hours == pytest.approx(5.0) and inc.sla_met is True and inc.status == "Resolved"
    assert inc.ticket_count == 2 and inc.total_cost == 150.0


def test_mart_sla_performance(spark, gold):
    r = spark.table("gold.mart_sla_performance").where(
        "category = 'Plumbing' and priority = 'High' and month = '2024-03-01'").first()
    # incidents T1..T5; sla_met: T1 true, T5 false; resolution hours T1=5, T4=5, T5=10
    assert r.incidents == 5
    assert r.sla_met_pct == pytest.approx(0.5)
    assert r.sla_coverage_pct == pytest.approx(0.4)
    assert r.median_resolution_hours == pytest.approx(5.0)
    assert r.p90_resolution_hours == pytest.approx(10.0)


def test_mart_vendor_scorecard(spark, gold):
    r = spark.table("gold.mart_vendor_scorecard").where(
        "vendor = 'ABC Mechanical' and quarter = '2024-01-01'").first()
    # tickets T1,T2,T3,T4,T7; T7 escalated + claimed duplicate; costs 100,100,100,NULL,50
    assert r.tickets == 5
    assert r.escalation_rate == pytest.approx(0.2)
    assert r.claimed_duplicate_rate == pytest.approx(0.2)
    assert r.avg_cost == pytest.approx(87.5)
    assert r.sla_met_pct == pytest.approx(1.0) and r.sla_coverage_pct == pytest.approx(0.2)
    assert r.vendor_type == "external"


def test_mart_cost_by_site(spark, gold):
    r = spark.table("gold.mart_cost_by_site").where(
        "building = 'HQ' and category = 'Plumbing' and month = '2024-03-01'").first()
    # T1,T2,T3,T4,T5,T7: costs 100,100,100,NULL,100,50
    assert r.total_cost == pytest.approx(450.0)
    assert r.avg_cost == pytest.approx(90.0)
    assert r.cost_coverage_pct == pytest.approx(5 / 6)


def test_mart_site_incident_service_pressure(spark, gold):
    from pyspark.sql import functions as F
    df = spark.table("gold.mart_site_incident_service_pressure")
    tot = df.agg(F.sum("incident_count"), F.sum("reporting_ticket_count"), F.sum("missing_root_incident_count")).first()
    # 14 tickets, T7 is a confirmed child of T1 -> 13 incidents, every root present
    assert tuple(tot) == (13, 14, 0)
    undated = df.where("is_undated_cohort").collect()
    # T14's created_at is flagged: an explicit undated cohort (null month), still counted
    assert [(r.opened_month, r.incident_count) for r in undated] == [(None, 1)]
    assert df.where("opened_month is null and not is_undated_cohort").count() == 0


def test_mart_site_capital_repair_screen(spark, gold):
    from pyspark.sql import functions as F
    df = spark.table("gold.mart_site_capital_repair_screen")
    tot = df.agg(F.sum("ticket_count"), F.sum("known_ticket_cost")).first()
    # known spend excludes T2 (cost_flag) and the NULL costs of T4/T6: 100*3 + 50 + 100*7
    assert tot[0] == 14 and tot[1] == pytest.approx(1050.0)
    undated = df.where("is_undated_bucket").collect()
    assert [(r.opened_year, r.ticket_count) for r in undated] == [(None, 1)]

from datetime import datetime as dt

import pytest
from pyspark.sql import functions as F

from gold_fixture import C0, ROWS, SILVER_SCHEMA, write_fixture_silver  # noqa: F401  (test_gold_agent imports ROWS, SILVER_SCHEMA from here)
from pipeline.common.db import columns, connect, list_tables, read_table
from pipeline.orchestration.dbt_runner import run_dbt


def gold(spark, settings, name):
    return read_table(spark, settings, "gold", name, role="dbt_gold")


@pytest.fixture(scope="module")
def gold_build(spark, settings):
    write_fixture_silver(spark, settings)
    seed = run_dbt(settings, ["seed"])
    build = run_dbt(settings, ["build"])
    return seed, build


def test_dbt_build_on_fixture_silver(spark, settings, gold_build):
    seed, build = gold_build
    assert seed.success, seed.failures
    assert build.success, build.failures
    assert gold(spark, settings, "fct_tickets").count() == read_table(spark, settings, "silver", "tickets").select("ticket_id").distinct().count()
    assert "sla_coverage_pct" in gold(spark, settings, "mart_sla_performance").columns
    for t in list_tables(settings, "gold"):
        assert "submitted_by" not in gold(spark, settings, t).columns, t
    assert gold(spark, settings, "dim_vendor").where("vendor = 'Unassigned'").count() == 1
    inc = gold(spark, settings, "fct_incidents").where("incident_id = 'T1'").first()
    assert inc.ticket_count == 2 and inc.total_cost == 150.0


def test_sla_definition(spark, settings, gold_build):
    assert gold_build[1].success, gold_build[1].failures
    got = {r.ticket_id: r.sla_met for r in gold(spark, settings, "fct_tickets").collect()}
    assert got["T1"] is True
    assert got["T2"] is None   # Open with valid dates
    assert got["T3"] is None   # date_order_flag set
    assert got["T4"] is None   # sla_hours NULL
    assert got["T5"] is False
    hours = {r.ticket_id: r.resolution_hours for r in gold(spark, settings, "fct_tickets").collect()}
    assert hours["T1"] == pytest.approx(5.0) and hours["T2"] is None and hours["T3"] is None


def test_flags_pass_through(spark, settings, gold_build):
    assert gold_build[1].success, gold_build[1].failures
    f = {r.ticket_id: r for r in gold(spark, settings, "fct_tickets").collect()}
    assert f["T2"].cost_flag == "negative_cost" and f["T3"].date_order_flag == "resolved_before_created"
    assert f["T7"].urgency_signal == "high" and f["T7"].claimed_duplicate_of == "T1"
    for c in ("notes_status_conflict", "enrichment_status", "inferred_category", "duplicate_claim_tier"):
        assert c in gold(spark, settings, "fct_tickets").columns


def test_incident_takes_root_timing(spark, settings, gold_build):
    inc = gold(spark, settings, "fct_incidents").where("incident_id = 'T1'").first()
    assert inc.created_at == C0 and inc.resolved_at == dt(2024, 3, 1, 13, 0, 0)  # root T1, not child T7
    assert inc.resolution_hours == pytest.approx(5.0) and inc.sla_met is True and inc.status == "Resolved"
    assert inc.ticket_count == 2 and inc.total_cost == 150.0


def test_mart_sla_performance(spark, settings, gold_build):
    r = gold(spark, settings, "mart_sla_performance").where(
        "category = 'Plumbing' and priority = 'High' and month = timestamp '2024-03-01 00:00:00'").first()
    # incidents T1..T5; sla_met: T1 true, T5 false; resolution hours T1=5, T4=5, T5=10
    assert r.incidents == 5
    assert r.sla_met_pct == pytest.approx(0.5)
    assert r.sla_coverage_pct == pytest.approx(0.4)
    assert r.median_resolution_hours == pytest.approx(5.0)
    assert r.p90_resolution_hours == pytest.approx(10.0)


def test_mart_vendor_scorecard(spark, settings, gold_build):
    r = gold(spark, settings, "mart_vendor_scorecard").where(
        "vendor = 'ABC Mechanical' and quarter = timestamp '2024-01-01 00:00:00'").first()
    # tickets T1,T2,T3,T4,T7; T2's flagged cost and T4's missing cost are excluded
    assert r.tickets == 5
    assert r.escalation_rate == pytest.approx(0.2)
    assert r.claimed_duplicate_rate == pytest.approx(0.2)
    assert r.avg_cost == pytest.approx(250 / 3)
    assert r.sla_met_pct == pytest.approx(1.0) and r.sla_coverage_pct == pytest.approx(0.2)
    assert r.vendor_type == "external"


def test_mart_cost_by_site(spark, settings, gold_build):
    r = gold(spark, settings, "mart_cost_by_site").where(
        "building = 'HQ' and category = 'Plumbing' and month = timestamp '2024-03-01 00:00:00'").first()
    # T1,T2,T3,T4,T5,T7: usable costs 100,NULL,100,NULL,100,50
    assert r.total_cost == pytest.approx(350.0)
    assert r.avg_cost == pytest.approx(87.5)
    assert r.cost_coverage_pct == pytest.approx(4 / 6)


def test_mart_site_incident_service_pressure(spark, settings, gold_build):
    df = gold(spark, settings, "mart_site_incident_service_pressure")
    tot = df.agg(F.sum("incident_count"), F.sum("reporting_ticket_count"), F.sum("missing_root_incident_count")).first()
    # 14 tickets, T7 is a confirmed child of T1 -> 13 incidents, every root present
    assert tuple(tot) == (13, 14, 0)
    undated = df.where("is_undated_cohort").collect()
    # T14's created_at is flagged: an explicit undated cohort (null month), still counted
    assert [(r.opened_month, r.incident_count) for r in undated] == [(None, 1)]
    assert df.where("opened_month is null and not is_undated_cohort").count() == 0


def test_mart_site_capital_repair_screen(spark, settings, gold_build):
    df = gold(spark, settings, "mart_site_capital_repair_screen")
    tot = df.agg(F.sum("ticket_count"), F.sum("known_ticket_cost")).first()
    # known spend excludes T2 (cost_flag) and the NULL costs of T4/T6: 100*3 + 50 + 100*7
    assert tot[0] == 14 and tot[1] == pytest.approx(1050.0)
    undated = df.where("is_undated_bucket").collect()
    assert [(r.opened_year, r.ticket_count) for r in undated] == [(None, 1)]


def test_ratio_columns_are_fractional(spark, settings, gold_build):
    assert gold_build[1].success, gold_build[1].failures
    r = gold(spark, settings, "mart_sla_performance").where(
        (F.col("category") == "Plumbing") & (F.col("priority") == "High")
        & (F.col("month") == F.lit(dt(2024, 3, 1)))).first()
    assert 0 < r.sla_coverage_pct < 1 and 0 < r.sla_met_pct < 1
    rows = gold(spark, settings, "mart_vendor_scorecard").collect()
    vals = [v for row in rows for v in (row.sla_met_pct, row.escalation_rate, row.claimed_duplicate_rate) if v is not None]
    assert all(0 <= v <= 1 for v in vals)
    assert any(0 < v < 1 for v in vals)


def test_dbt_roles_cannot_create_on_database(settings, gold_build):
    assert gold_build[1].success, gold_build[1].failures
    conn = connect(settings)
    try:
        with conn.cursor() as cur:
            cur.execute("select has_database_privilege('dbt_gold', current_database(), 'CREATE'), "
                        "has_database_privilege('dbt_proposal', current_database(), 'CREATE')")
            assert cur.fetchone() == (False, False)
    finally:
        conn.close()


def test_gold_output_types(settings, gold_build):
    assert gold_build[1].success, gold_build[1].failures

    def typ(table, col):
        return dict(columns(settings, "gold", table))[col]

    assert typ("dim_date", "month_start") == "timestamp without time zone"
    assert typ("dim_date", "quarter_start") == "timestamp without time zone"
    for table, col in (
        ("fct_tickets", "resolution_hours"),
        ("fct_incidents", "resolution_hours"),
        ("mart_sla_performance", "median_resolution_hours"),
        ("mart_sla_performance", "p90_resolution_hours"),
        ("mart_vendor_scorecard", "median_resolution_hours"),
    ):
        assert typ(table, col) == "double precision", (table, col)


def test_service_pressure_snapshot_is_utc_timestamp(settings, gold_build):
    """snapshot_at is compared with timestamp (no tz) opened_at: it must be a UTC timestamp too,
    not a session-timezone-dependent timestamptz."""
    types = dict(columns(settings, "gold", "mart_site_incident_service_pressure"))
    assert types["snapshot_at"] == types["opened_month"].replace("date", "timestamp without time zone")


def test_invalid_inputs_are_unknown_in_facts_and_marts(spark, settings, gold_build):
    """A typed value is not necessarily usable: invalid inputs must reduce coverage."""
    from gold_fixture import _row

    cases = {
        "valid": ({}, 5.0, True, 100.0),
        "sentinel": ({"sla": 999.0, "sla_hours_flag": "sentinel"}, 5.0, None, 100.0),
        "flagged_target": ({"sla_hours_flag": "review"}, 5.0, None, 100.0),
        "negative_target": ({"sla": -1.0}, 5.0, None, 100.0),
        "infinite_target": ({"sla": float("inf")}, 5.0, None, 100.0),
        "nan_target": ({"sla": float("nan")}, 5.0, None, 100.0),
        "zero_target": ({"sla": 0.0, "hours": 0}, 0.0, True, 100.0),
        "flagged_opening": ({"created_at_flag": "unparseable"}, None, None, 100.0),
        "flagged_resolution": ({"resolved_at_flag": "review"}, None, None, 100.0),
        "flagged_workflow": ({"status_flag": "unmapped"}, None, None, 100.0),
        "missing_resolution": ({"resolution_presence_flag": "missing"}, None, None, 100.0),
        "reversed_dates": ({"hours": -5}, None, None, 100.0),
        "flagged_cost": ({"cost_flag": "review"}, 5.0, True, None),
        "negative_cost": ({"cost": -1.0}, 5.0, True, None),
        "infinite_cost": ({"cost": float("inf")}, 5.0, True, None),
        "nan_cost": ({"cost": float("nan")}, 5.0, True, None),
    }
    rows = [_row(tid, "Resolved", **{"hours": 5, **overrides})
            for tid, (overrides, *_) in cases.items()]
    write_fixture_silver(spark, settings, rows=rows)
    result = run_dbt(settings, ["build"])
    assert result.success, result.failures
    facts = {r.ticket_id: r for r in gold(spark, settings, "fct_tickets").collect()}
    incidents = {r.incident_id: r for r in gold(spark, settings, "fct_incidents").collect()}
    for tid, (_, hours, met, cost) in cases.items():
        assert (facts[tid].resolution_hours, facts[tid].sla_met, facts[tid].valid_cost) == (hours, met, cost), tid
        assert (incidents[tid].resolution_hours, incidents[tid].sla_met) == (hours, met), tid
    assert facts["negative_cost"].cost == -1  # retain the recorded amount for review
    assert facts["sentinel"].sla_hours == 999
    known_sla = sum(met is not None for _, _, met, _ in cases.values())
    known_cost = sum(cost is not None for _, _, _, cost in cases.values())
    for table in ("mart_sla_performance", "mart_vendor_scorecard"):
        mart = gold(spark, settings, table).first()
        assert mart.sla_coverage_pct == pytest.approx(known_sla / len(cases))
        assert mart.sla_met_pct == 1.0
    costs = gold(spark, settings, "mart_cost_by_site").first()
    assert costs.total_cost == known_cost * 100
    assert costs.cost_coverage_pct == pytest.approx(known_cost / len(cases))
    # A duplicate in silver must fail even if gold has already deduplicated it.
    write_fixture_silver(spark, settings, rows=[*rows, rows[0]])
    grain = run_dbt(settings, ["test", "--select", "assert_fct_grain"])
    assert not grain.success and any("assert_fct_grain" in f for f in grain.failures)

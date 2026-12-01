"""Shared silver fixture for the gold dbt tests."""
from datetime import datetime as dt

from pyspark.sql import types as T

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

FIXTURE_PII = ("assigned_to", "submitted_by")  # tagged `sensitivity: pii` in config/silver_schema.yml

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


def write_fixture_silver(spark, settings, *, rows=None) -> None:
    """Write the fixture rows as Postgres silver.tickets (+ empty quarantine)."""
    from pipeline.common.db import write_tables_atomic

    rows = ROWS if rows is None else rows
    df = spark.createDataFrame([[r.get(f.name) for f in SILVER_SCHEMA] for r in rows], SILVER_SCHEMA)
    empty = spark.createDataFrame([], SILVER_SCHEMA)
    # as build_silver does: dbt_proposal reads every column but the contract's pii ones
    granted = [c for c in df.columns if c not in FIXTURE_PII]
    write_tables_atomic(spark, settings, "silver", {"tickets": df, "tickets_quarantine": empty},
                        column_grants={"tickets": {"dbt_proposal": granted}})

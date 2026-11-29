import csv

import pytest

from pipeline.run_pipeline import main
from pipeline.trace import format_trace, trace_ticket
from test_run_pipeline import FIXTURE, _fresh


@pytest.fixture(scope="module")
def traced(tmp_path_factory, spark):
    s, sp = _fresh(tmp_path_factory.mktemp("trace"))
    assert main(s) == 0
    with open(FIXTURE / "data" / "raw" / "tickets.csv", newline="") as f:
        ordinal = {r["ticket_id"]: i for i, r in enumerate(csv.DictReader(f), start=1)}
    return dict(spark=sp, settings=s, ordinal=ordinal)


def test_trace_silver_ticket(traced):
    r = trace_ticket(traced["spark"], "TKT-4", settings=traced["settings"])
    assert r.silver_status == "silver"
    assert r.source_file.endswith("tickets.csv")
    assert r.source_row == traced["ordinal"]["TKT-4"]
    assert r.bronze_row_hash and r.bronze_run_id
    assert isinstance(r.rules_applied, list) and r.quarantine_reason is None
    assert "gold.fct_tickets" in r.gold_tables
    assert r.silver_delta_version >= 0
    text = format_trace(r)
    assert "TKT-4" in text and "gold.fct_tickets" in text


def test_trace_quarantined_ticket(traced):
    r = trace_ticket(traced["spark"], "TKT-43", settings=traced["settings"])
    assert r.silver_status == "quarantined"
    assert r.source_row == traced["ordinal"]["TKT-43"]
    assert r.quarantine_reason
    assert r.gold_tables == []
    assert "quarantine" in format_trace(r).lower()


def test_trace_unknown(traced):
    r = trace_ticket(traced["spark"], "TKT-NOPE", settings=traced["settings"])
    assert r.silver_status == "not_found"
    assert "not found" in format_trace(r).lower()

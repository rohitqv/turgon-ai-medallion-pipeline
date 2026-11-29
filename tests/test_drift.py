from pathlib import Path

import pytest

from pipeline.silver.contracts import load_contract
from pipeline.silver.drift import check_drift

CFG = Path(__file__).parent / "fixtures" / "config"
COLS = ["ticket_id", "created_at", "sla_hours", "cost", "description", "related_ticket"]


@pytest.fixture(scope="module")
def contract():
    return load_contract(CFG / "silver_schema.yml")


def _df(spark, cols, rows):
    return spark.createDataFrame(rows, ",".join(f"{c} STRING" for c in cols))


def test_drift_missing_column_blocks(spark, contract):
    cols = [c for c in COLS if c != "cost"]
    rep = check_drift(spark, _df(spark, cols, [("a",) * len(cols)]), contract, None)
    assert rep.missing == ["cost"] and rep.has_blocking_drift


def test_drift_extra_column_warns_only(spark, contract):
    cols = COLS + ["surprise", "_source_row"]
    rep = check_drift(spark, _df(spark, cols, [("a",) * len(cols)]), contract, None)
    assert rep.extra == ["surprise"] and not rep.has_blocking_drift and rep.parse_rate_drops == {}


def test_drift_alias_resolves_rename(spark, contract):
    cols = [("sla_hrs" if c == "sla_hours" else c) for c in COLS]
    rep = check_drift(spark, _df(spark, cols, [("a",) * len(cols)]), contract, None)
    assert rep.renamed == {"sla_hrs": "sla_hours"} and rep.missing == [] and not rep.has_blocking_drift


def test_optional_missing_not_blocking(spark, contract):
    cols = [c for c in COLS if c != "sla_hours"]
    assert not check_drift(spark, _df(spark, cols, [("a",) * len(cols)]), contract, None).has_blocking_drift


def test_parse_rate_drop_detected_via_alias(spark, contract):
    cols = ["ticket_id", "created", "cost", "description"]
    rows = [(str(i), "2024-01-05 10:00:00" if i < 5 else "garbage", "10" if i < 5 else "n/a", "d") for i in range(10)]
    # created: 5/10 parse (drop .5 vs .95); cost: 5/5 non-token values parse (no drop)
    rep = check_drift(spark, _df(spark, cols, rows), contract, {"created_at": 0.95, "cost": 0.95})
    assert rep.parse_rate_drops == {"created_at": 0.45}
    assert check_drift(spark, _df(spark, cols, rows), contract, None).parse_rate_drops == {}

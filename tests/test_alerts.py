import uuid

import pytest

from pipeline.orchestration.alerts import Alert, RunStats, evaluate, format_summary, load_thresholds, persist
from pipeline.common.meta import ensure_meta_tables

TH = {
    "quarantine_rate_fail": 0.05,
    "row_count_change_warn": 0.50,
    "null_rate_delta_warn": 0.10,
    "unmapped_enum_warn": 0.02,
    "parse_rate_warn": 0.95,
    "dbt_test_failure": "fail",
}


def stats(bronze=100, silver=100, quar=0, nulls=None, parse=None, unmapped=None, dbt=None):
    return RunStats(bronze, silver, quar, nulls or {}, parse or {}, unmapped or {}, dbt or [])


def checks(alerts):
    return [(a.check, a.severity) for a in alerts]


def test_quarantine_rate_over_fails():
    out = evaluate(stats(silver=94, quar=6), None, TH)
    assert checks(out) == [("quarantine_rate", "fail")]
    assert out[0].value == pytest.approx(0.06)
    assert out[0].threshold == 0.05


def test_quarantine_rate_at_threshold_ok():
    assert evaluate(stats(silver=95, quar=5), None, TH) == []


def test_zero_rows_no_quarantine_alert():
    assert evaluate(stats(bronze=0, silver=0, quar=0), None, TH) == []


def test_row_count_drop_warns():
    out = evaluate(stats(bronze=40), stats(bronze=100), TH)
    assert checks(out) == [("row_count_change", "warn")]


def test_row_count_small_drop_ok():
    assert evaluate(stats(bronze=60), stats(bronze=100), TH) == []


def test_row_count_spike_warns():
    assert checks(evaluate(stats(bronze=160), stats(bronze=100), TH)) == [
        ("row_count_change", "warn")
    ]


def test_zero_rows_raises_row_count_warn():
    out = evaluate(stats(bronze=0, silver=0), stats(bronze=100), TH)
    assert checks(out) == [("row_count_change", "warn")]


def test_previous_zero_no_ratio_alert():
    assert evaluate(stats(bronze=10), stats(bronze=0), TH) == []
    assert evaluate(stats(bronze=0, silver=0), stats(bronze=0), TH) == []


def test_no_previous_run_skips_deltas():
    out = evaluate(stats(bronze=1, nulls={"cost": 0.9}), None, TH)
    assert out == []


def test_null_rate_delta_warns_per_column():
    prev = stats(nulls={"cost": 0.0, "owner": 0.1, "gone": 0.0})
    cur = stats(nulls={"cost": 0.15, "owner": 0.2, "new": 0.9})
    out = evaluate(cur, prev, TH)
    assert checks(out) == [("null_rate_delta:cost", "warn")]
    assert out[0].value == pytest.approx(0.15)


def test_null_rate_delta_at_threshold_ok():
    prev = stats(nulls={"a": 0.0})
    assert evaluate(stats(nulls={"a": 0.10}), prev, TH) == []


def test_parse_rate_below_warns_without_previous():
    out = evaluate(stats(parse={"created_at": 0.94, "closed_at": 0.95}), None, TH)
    assert checks(out) == [("parse_rate:created_at", "warn")]


def test_unmapped_over_warns():
    out = evaluate(stats(unmapped={"priority": 0.03, "status": 0.02}), None, TH)
    assert checks(out) == [("unmapped_enum:priority", "warn")]


def test_dbt_failure_fails_once():
    out = evaluate(stats(dbt=["not_null_x", "unique_y"]), None, TH)
    assert checks(out) == [("dbt_test_failure", "fail")]
    assert out[0].value == 2 and out[0].threshold == 0
    assert "not_null_x" in out[0].message and "unique_y" in out[0].message


def test_no_dbt_failures_ok():
    assert evaluate(stats(dbt=[]), None, TH) == []


def test_sorted_fail_first_then_check():
    cur = stats(
        silver=90, quar=10, parse={"b": 0.1, "a": 0.1}, unmapped={"z": 0.5}, dbt=["t"]
    )
    out = evaluate(cur, None, TH)
    assert checks(out) == [
        ("dbt_test_failure", "fail"),
        ("quarantine_rate", "fail"),
        ("parse_rate:a", "warn"),
        ("parse_rate:b", "warn"),
        ("unmapped_enum:z", "warn"),
    ]


def test_load_thresholds_ok(tmp_path):
    p = tmp_path / "t.yml"
    p.write_text("\n".join(f"{k}: {v}" for k, v in TH.items()))
    assert load_thresholds(p) == TH


def test_load_thresholds_real_file():
    from pathlib import Path

    t = load_thresholds(Path(__file__).resolve().parents[1] / "config" / "human" / "thresholds.yml")
    assert t == TH


def test_load_thresholds_missing_keys(tmp_path):
    p = tmp_path / "t.yml"
    p.write_text("quarantine_rate_fail: 0.05\n")
    with pytest.raises(ValueError, match="parse_rate_warn") as e:
        load_thresholds(p)
    assert "dbt_test_failure" in str(e.value)


def test_format_summary_no_alerts():
    text = format_summary([], stats(bronze=10, silver=9, quar=1))
    assert text.splitlines() == [
        "── Run summary " + "─" * 33,
        "  bronze       10 rows",
        "  silver       9 rows",
        "  quarantined  1 row",
        "  alerts       none",
        "─" * 48,
    ]


def test_format_summary_with_alerts():
    alerts = [Alert("quarantine_rate", "fail", 0.06, 0.05, "too many")]
    text = format_summary(alerts, stats(bronze=1000, silver=94, quar=6), title="Silver", run_id="r1", duration=2.31)
    lines = text.splitlines()
    assert lines[0].startswith("── Silver ")
    assert lines[1:6] == [
        "  run          r1",
        "  bronze       1,000 rows",
        "  silver       94 rows",
        "  quarantined  6 rows",
        "  duration     2.3s",
    ]
    assert lines[6] == "  alerts       1 fail, 0 warn"
    assert lines[7].startswith("    FAIL  quarantine_rate") and "too many" in lines[7]
    assert "\033[" not in text


def test_format_summary_colours_severity_only_when_asked():
    alerts = [Alert("quarantine_rate", "fail", 0.06, 0.05, "too many")]
    text = format_summary(alerts, stats(bronze=1, silver=1, quar=0), color=True)
    assert "\033[31mFAIL\033[0m" in text


def test_persist_writes_rows(spark):
    ensure_meta_tables(spark)
    run_id = f"t9-{uuid.uuid4().hex[:8]}"
    alerts = [
        Alert("quarantine_rate", "fail", 0.06, 0.05, "m1"),
        Alert("parse_rate:created_at", "warn", 0.9, 0.95, "m2"),
    ]
    persist(spark, run_id, alerts)
    persist(spark, run_id, [])  # no-op
    rows = spark.table("meta.alerts").where(f"run_id = '{run_id}'").collect()
    assert {(r.check, r.severity, r.value, r.threshold, r.message) for r in rows} == {
        ("quarantine_rate", "fail", 0.06, 0.05, "m1"),
        ("parse_rate:created_at", "warn", 0.9, 0.95, "m2"),
    }

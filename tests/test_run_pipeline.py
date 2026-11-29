import dataclasses
import shutil
import sys
from pathlib import Path

import pytest

from pipeline.run_pipeline import main
from pipeline.settings import get_settings
from pipeline.spark import get_spark

FIXTURE = Path(__file__).parent / "fixtures" / "e2e"
HEADER = "ticket_id,created_at,resolved_at,category,priority,status,building,description,submitted_by,assigned_to,resolution_notes,cost,sla_hours"


def _project(tmp_path: Path):
    root = tmp_path / "proj"
    shutil.copytree(FIXTURE, root)
    base = get_settings()  # dbt_dir stays the repo dbt/
    state = tmp_path / "state"
    return dataclasses.replace(
        base, root=root, raw_dir=root / "data" / "raw", config_dir=root / "config",
        seeds_dir=root / "config" / "seeds", state_dir=state, warehouse_dir=state / "warehouse",
        agent_db=state / "agents.db",
    )


@pytest.fixture(scope="module")
def run1(tmp_path_factory, spark):
    """One full run (and an idempotent rerun) shared by the read-only tests below."""
    s = _project(tmp_path_factory.mktemp("e2e"))
    # reuse the session SparkSession (getOrCreate) but point it at this project's meta tables
    sp = get_spark(s)
    for t in ("meta.pipeline_runs", "meta.file_manifest", "meta.alerts", "meta.run_stats", "bronze.tickets"):
        sp.sql(f"DROP TABLE IF EXISTS {t}")
    code1 = main(s)

    def snap():
        out = {t: sp.table(t).count() for t in ("bronze.tickets", "silver.tickets", "silver.tickets_quarantine")}
        out.update({f"gold.{r.tableName}": sp.table(f"gold.{r.tableName}").count() for r in sp.sql("SHOW TABLES IN gold").collect()})
        return out

    first = snap()
    runs_before = sp.table("meta.pipeline_runs").count()
    code2 = main(s)
    return dict(settings=s, spark=sp, code1=code1, code2=code2, first=first, second=snap(), runs_before=runs_before)


def _stages(sp, run_id=None):
    df = sp.table("meta.pipeline_runs").orderBy("finished_at")
    return [r.asDict() for r in df.collect()]


def test_end_to_end_success(run1):
    sp = run1["spark"]
    assert run1["code1"] == 0
    first_run = _stages(sp)[:5]
    assert [r["stage"] for r in first_run] == ["bronze", "drift", "silver", "gold", "alerts"]
    assert all(r["status"] == "success" for r in first_run)
    assert len({r["run_id"] for r in first_run}) == 1
    for mart in ("fct_tickets", "fct_incidents", "mart_sla_performance", "mart_vendor_scorecard", "mart_cost_by_site"):
        assert run1["first"][f"gold.{mart}"] > 0, mart
    assert sp.table("meta.run_stats").count() >= 1


def test_rerun_idempotent(run1):
    assert run1["code2"] == 0
    assert run1["second"] == run1["first"]
    sp = run1["spark"]
    second_run = _stages(sp)[run1["runs_before"]:]
    bronze = next(r for r in second_run if r["stage"] == "bronze")
    assert bronze["rows_out"] == 0 and "ingested 0 file" in bronze["message"]
    assert next(r for r in second_run if r["stage"] == "drift")["message"] == "no new files"


def test_delta_versions_recorded(run1):
    stages = {r["stage"]: r for r in _stages(run1["spark"])[:5]}
    assert "silver.tickets" in stages["silver"]["delta_versions"]
    assert "bronze.tickets" in stages["bronze"]["delta_versions"]
    assert any(k.startswith("gold.") for k in stages["gold"]["delta_versions"])


def test_no_api_key_needed(tmp_path, monkeypatch, spark):
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setitem(sys.modules, "openai", None)
    monkeypatch.setitem(sys.modules, "langchain_openai", None)
    with pytest.raises(ImportError):
        import openai  # noqa: F401
    s = _project(tmp_path)
    sp = get_spark(s)
    for t in ("meta.pipeline_runs", "meta.file_manifest", "meta.alerts", "meta.run_stats", "bronze.tickets"):
        sp.sql(f"DROP TABLE IF EXISTS {t}")
    assert main(s) == 0


def _fresh(tmp_path):
    s = _project(tmp_path)
    sp = get_spark(s)
    for t in ("meta.pipeline_runs", "meta.file_manifest", "meta.alerts", "meta.run_stats", "bronze.tickets"):
        sp.sql(f"DROP TABLE IF EXISTS {t}")
    return s, sp


def test_header_only_file_added(tmp_path, spark):
    s, sp = _fresh(tmp_path)
    assert main(s) == 0
    (s.raw_dir / "empty_batch.csv").write_text(HEADER + "\n")
    assert main(s) == 0
    m = sp.table("meta.file_manifest").where("source_file like '%empty_batch.csv'").collect()
    assert len(m) == 1 and m[0].rows == 0


def test_blocking_drift_fails_cleanly(tmp_path, spark, caplog):
    s, sp = _fresh(tmp_path)
    assert main(s) == 0
    version = sp.sql("DESCRIBE HISTORY silver.tickets").selectExpr("max(version) v").first().v
    before = len(_stages(sp))
    (s.raw_dir / "bad.csv").write_text("ticket_id,created_at,category,description\nTKT-900,2024-06-01,Plumbing,x\n")
    caplog.clear()
    assert main(s) == 1
    assert "blocking schema drift" in caplog.text and "'status'" in caplog.text and "bad.csv" in caplog.text
    assert "Traceback" not in caplog.text
    last = [r for r in _stages(sp) if r["stage"] == "drift"][-1]
    assert last["status"] == "failed"
    assert sp.sql("DESCRIBE HISTORY silver.tickets").selectExpr("max(version) v").first().v == version
    assert [r["stage"] for r in _stages(sp)[before:]] == ["bronze", "drift"]
    # the rejected file is re-evaluated (not silently accepted) on the next run
    assert main(s) == 1


def test_contract_error_exit_1_before_spark(tmp_path, caplog):
    s = _project(tmp_path)
    (s.config_dir / "silver_schema.yml").write_text("version: 1\n")
    assert main(s) == 1
    assert "config error" in caplog.text

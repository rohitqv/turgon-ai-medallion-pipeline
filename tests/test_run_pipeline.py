import dataclasses
import re
import shutil
import sys
from pathlib import Path

import pytest

from pipeline.orchestration.run_pipeline import main
from conftest import pg_reset
from pipeline.common.db import columns, list_tables, read_table, table_oid
from pipeline.common.spark import get_spark

FIXTURE = Path(__file__).parent / "fixtures" / "e2e"
HEADER = "ticket_id,created_at,resolved_at,category,priority,status,building,description,submitted_by,assigned_to,resolution_notes,cost,sla_hours"


def _project(tmp_path: Path, settings):
    """A copy of the e2e fixture project on the session test db (`settings` pins PG_DB)."""
    root = tmp_path / "proj"
    shutil.copytree(FIXTURE, root)
    base = settings  # dbt_dir stays the repo pipeline/gold_dbt/
    state = tmp_path / "state"
    return dataclasses.replace(
        base, root=root, raw_dir=root / "data" / "raw", config_dir=root / "config" / "human",
        agent_config_dir=root / "config" / "agent", seeds_dir=root / "config" / "agent" / "seeds", state_dir=state, warehouse_dir=state / "warehouse",
    )


def _fresh(tmp_path, settings):
    s = _project(tmp_path, settings)
    sp = get_spark(s)
    for t in ("meta.pipeline_runs", "meta.file_manifest", "meta.alerts", "meta.run_stats", "bronze.tickets"):
        sp.sql(f"DROP TABLE IF EXISTS {t}")
    # Spark's session is a process-wide singleton: drop any lingering Delta silver/gold tables
    for db in ("silver", "gold"):
        if sp.catalog.databaseExists(db):
            for tbl in sp.catalog.listTables(db):
                sp.sql(f"DROP TABLE IF EXISTS {db}.{tbl.name}")
    pg_reset(s)
    return s, sp


@pytest.fixture(scope="module")
def run1(tmp_path_factory, spark, settings):
    """One full run (and an idempotent rerun) shared by the read-only tests below."""
    s, sp = _fresh(tmp_path_factory.mktemp("e2e"), settings)
    code1 = main(s)

    def snap():
        out = {"bronze.tickets": sp.table("bronze.tickets").count()}
        out.update({f"silver.{n}": read_table(sp, s, "silver", n).count() for n in ("tickets", "tickets_quarantine")})
        out.update({f"gold.{n}": read_table(sp, s, "gold", n, role="dbt_gold").count() for n in list_tables(s, "gold")})
        return out

    first = snap()
    runs_before = sp.table("meta.pipeline_runs").count()
    code2 = main(s)
    second = snap()
    # captured now: later tests' _fresh() empties the shared Postgres schemas
    silver_cols = {c for c, _ in columns(s, "silver", "tickets")}
    return dict(settings=s, spark=sp, code1=code1, code2=code2, first=first, second=second,
                runs_before=runs_before, silver_cols=silver_cols)


def _stages(sp, run_id=None):
    df = sp.table("meta.pipeline_runs").orderBy("finished_at")
    return [r.asDict() for r in df.collect()]


def test_end_to_end_success(run1):
    sp = run1["spark"]
    assert run1["code1"] == 0
    first_run = _stages(sp)[:5]
    assert [r["stage"] for r in first_run] == ["drift", "bronze", "silver", "gold", "alerts"]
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
    assert "bronze.tickets" in stages["bronze"]["delta_versions"]
    assert stages["silver"]["delta_versions"] == {}
    assert stages["gold"]["rows_out"] > 0


def test_run_writes_no_delta_silver_or_gold(tmp_path, settings, spark):
    s, sp = _fresh(tmp_path, settings)
    assert main(s) == 0
    for db in ("silver", "gold"):
        assert not sp.catalog.databaseExists(db) or sp.catalog.listTables(db) == []
    assert {"tickets", "tickets_quarantine"} <= set(list_tables(s, "silver"))
    assert list_tables(s, "gold")


def test_no_api_key_needed(tmp_path, settings, monkeypatch, spark):
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setitem(sys.modules, "openai", None)
    monkeypatch.setitem(sys.modules, "langchain_openai", None)
    with pytest.raises(ImportError):
        import openai  # noqa: F401
    s, _ = _fresh(tmp_path, settings)
    assert main(s) == 0


def test_header_only_file_added(tmp_path, settings, spark):
    s, sp = _fresh(tmp_path, settings)
    assert main(s) == 0
    (s.raw_dir / "empty_batch.csv").write_text(HEADER + "\n")
    assert main(s) == 0
    m = sp.table("meta.file_manifest").where("source_file like '%empty_batch.csv'").collect()
    assert len(m) == 1 and m[0].rows == 0


def test_blocking_drift_fails_cleanly(tmp_path, settings, spark, caplog):
    s, sp = _fresh(tmp_path, settings)
    assert main(s) == 0
    oid = table_oid(s, "silver", "tickets")
    assert oid is not None
    before = len(_stages(sp))
    good = HEADER + "\nTKT-901,2024-06-01 08:00:00,,Plumbing,High,Open,HQ,new good row,A. Lee,ABC Mechanical,,10,8\n"
    (s.raw_dir / "good.csv").write_text(good)
    (s.raw_dir / "bad.csv").write_text("ticket_id,created_at,category,description,state\nTKT-900,2024-06-01,Plumbing,x,Open\n")
    caplog.clear()
    assert main(s) == 1
    assert "blocking schema drift" in caplog.text and "'status'" in caplog.text and "bad.csv" in caplog.text
    assert "Traceback" not in caplog.text
    stages = _stages(sp)[before:]
    assert [(r["stage"], r["status"]) for r in stages] == [("drift", "failed"), ("bronze", "success")]
    assert table_oid(s, "silver", "tickets") == oid
    bronze_files = {r._source_file for r in sp.table("bronze.tickets").select("_source_file").distinct().collect()}
    assert any(f.endswith("good.csv") for f in bronze_files) and not any(f.endswith("bad.csv") for f in bronze_files)
    manifest = [r.source_file for r in sp.table("meta.file_manifest").collect()]
    assert any(f.endswith("good.csv") for f in manifest) and not any(f.endswith("bad.csv") for f in manifest)
    # rejected file is re-checked (not silently accepted) on the next run
    assert main(s) == 1
    # fixing the contract (alias) lets it ingest
    schema = s.contract_path
    schema.write_text(schema.read_text().replace("- name: status\n  type: string", "- name: status\n  aliases: [state]\n  type: string"))
    assert main(s) == 0
    assert any(r.source_file.endswith("bad.csv") for r in sp.table("meta.file_manifest").collect())


def test_unreadable_candidate_fails_cleanly(tmp_path, settings, spark, caplog):
    s, sp = _fresh(tmp_path, settings)
    (s.raw_dir / "garbage.csv").write_bytes(b"ticket_id,created_at\n\xff\xfe\x80,x\n" + HEADER.encode() + b"\xff")
    caplog.clear()
    assert main(s) == 1
    assert "garbage.csv" in caplog.text and "Traceback" not in caplog.text
    (s.raw_dir / "garbage.csv").write_bytes(b"\n\nticket_id\n")
    caplog.clear()
    assert main(s) == 1
    assert "blank" in caplog.text and "Traceback" not in caplog.text


def test_contract_error_exit_1_before_spark(tmp_path, settings, caplog):
    s = _project(tmp_path, settings)
    (s.contract_path).write_text("version: 1\n")
    assert main(s) == 1
    assert "config error" in caplog.text


# -- gold interface preflight -----------------------------------------------------------------
import yaml

from pipeline.orchestration import run_pipeline
from pipeline.silver.interface import interface_path, load_gold_interface


def drop_rule(path: Path, rule_id: str) -> None:
    data = yaml.safe_load(path.read_text())
    data["rules"] = [r for r in data["rules"] if r["id"] != rule_id]
    path.write_text(yaml.safe_dump(data, sort_keys=False))


def test_interface_violation_exit_1_before_spark(tmp_path, settings, caplog, monkeypatch):
    s = _project(tmp_path, settings)
    drop_rule(s.rules_path, "resolved_order")
    monkeypatch.setattr(run_pipeline, "get_spark", lambda *a, **k: pytest.fail("spark started"))
    assert main(s) == 1
    assert "config error: gold needs silver column 'date_order_flag'" in caplog.text


def test_silver_has_every_interface_column(run1):  # proves the static model matches the engine
    cols = run1["silver_cols"]
    assert {r.name for r in load_gold_interface(interface_path(run1["settings"]), "tickets")} <= cols


def test_project_pins_the_session_test_db(tmp_path, settings, monkeypatch):
    """_project must take the session test db from the `settings` fixture, never from the env
    (run alone, a test calling get_settings() could bootstrap against `warehouse`)."""
    monkeypatch.setenv("PG_DB", "warehouse")
    assert _project(tmp_path, settings).pg.db == settings.pg.db != "warehouse"


def test_bronze_bootstraps_without_downstream_artifacts(tmp_path, settings, spark, monkeypatch, capsys):
    s, sp = _fresh(tmp_path, settings)
    shutil.rmtree(s.config_dir)
    shutil.rmtree(s.agent_config_dir)
    s = dataclasses.replace(s, dbt_dir=tmp_path / "no_gold_project")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setattr(run_pipeline, "build_silver", lambda *a, **k: pytest.fail("silver ran"))
    monkeypatch.setattr(run_pipeline, "run_dbt", lambda *a, **k: pytest.fail("gold ran"))

    n_files = len(list(s.raw_dir.glob("*.csv")))
    assert main(s, stage="bronze") == 0
    first = capsys.readouterr().out
    count = sp.table("bronze.tickets").count()
    assert count > 0
    assert first.startswith("── Bronze ")
    assert re.search(rf"ingested\s+{n_files} files?\b", first)
    assert re.search(rf"rows added\s+{count:,}\n", first)
    assert main(s, stage="bronze") == 0
    second = capsys.readouterr().out
    assert sp.table("bronze.tickets").count() == count
    # files already in the manifest count as skipped, not as nothing at all
    assert re.search(rf"skipped\s+{n_files} files?\s+.*\(already ingested\)", second)
    assert re.search(r"ingested\s+0 files\n", second)
    assert _stages(sp)[-1]["message"] == f"ingested 0 file(s), skipped {n_files}"
    assert [r["stage"] for r in _stages(sp)] == ["drift", "bronze", "drift", "bronze"]
    assert _stages(sp)[-1]["rows_out"] == 0
    assert list_tables(s, "silver") == list_tables(s, "gold") == []
    assert sp.table("meta.run_stats").count() == 0


def test_bronze_still_enforces_existing_contract(tmp_path, settings, spark, caplog, capsys):
    s, sp = _fresh(tmp_path, settings)
    (s.rules_path).unlink()
    s.thresholds_path.unlink()
    (s.raw_dir / "bad.csv").write_text("ticket_id\nTKT-900\n")

    assert main(s, stage="bronze") == 1
    assert "blocking schema drift" in caplog.text
    assert re.search(r"blocked\s+1 file\s+bad\.csv", capsys.readouterr().out)
    files = [r.source_file for r in sp.table("meta.file_manifest").collect()]
    assert files and not any(f.endswith("bad.csv") for f in files)
    assert list_tables(s, "silver") == list_tables(s, "gold") == []


def test_silver_reuses_bronze_without_ingesting_or_building_gold(tmp_path, settings, spark, monkeypatch):
    s, sp = _fresh(tmp_path, settings)
    assert main(s, stage="bronze") == 0
    bronze_count = sp.table("bronze.tickets").count()
    manifest_count = sp.table("meta.file_manifest").count()
    # A pending raw file must not be considered by a silver-only run.
    (s.raw_dir / "later.csv").write_text("ticket_id\nTKT-900\n")
    monkeypatch.setattr(run_pipeline, "ingest", lambda *a, **k: pytest.fail("bronze ran"))
    monkeypatch.setattr(run_pipeline, "run_dbt", lambda *a, **k: pytest.fail("gold ran"))

    assert main(s, stage="silver") == 0
    assert sp.table("bronze.tickets").count() == bronze_count
    assert sp.table("meta.file_manifest").count() == manifest_count
    assert set(list_tables(s, "silver")) == {"tickets", "tickets_quarantine"}
    assert list_tables(s, "gold") == []
    assert [r["stage"] for r in _stages(sp)] == ["drift", "bronze", "silver", "alerts"]
    assert sp.table("meta.run_stats").count() == 0


def test_silver_can_run_before_gold_is_designed(tmp_path, settings, spark):
    s, sp = _fresh(tmp_path, settings)
    assert main(s, stage="bronze") == 0
    s = dataclasses.replace(s, dbt_dir=tmp_path / "no_gold_project")
    assert main(s, stage="silver") == 0
    assert "tickets" in list_tables(s, "silver")


def test_silver_requires_existing_bronze(tmp_path, settings, spark, caplog):
    s, sp = _fresh(tmp_path, settings)
    assert main(s, stage="silver") == 1
    assert "run `make bronze`" in caplog.text
    assert not sp.catalog.tableExists("bronze.tickets")
    assert list_tables(s, "silver") == []


def test_silver_rejects_schema_less_bronze_missing_required_columns(tmp_path, settings, spark, caplog):
    s, sp = _fresh(tmp_path, settings)
    sp.createDataFrame([("TKT-900",)], "ticket_id STRING").write.format("delta").saveAsTable("bronze.tickets")
    assert main(s, stage="silver") == 1
    assert "required columns missing from bronze" in caplog.text
    assert list_tables(s, "silver") == []


@pytest.mark.parametrize("artifact", ["config/agent/silver_schema.yml", "config/agent/silver_rules.yml", "config/human/thresholds.yml"])
def test_silver_missing_artifacts_fails_before_spark(tmp_path, settings, monkeypatch, caplog, artifact):
    s = _project(tmp_path, settings)
    (s.root / artifact).unlink()
    monkeypatch.setattr(run_pipeline, "get_spark", lambda *a, **k: pytest.fail("spark started"))
    assert main(s, stage="silver") == 1
    assert artifact in caplog.text


def test_silver_honours_declared_gold_interface(tmp_path, settings, monkeypatch, caplog):
    s = _project(tmp_path, settings)
    drop_rule(s.rules_path, "resolved_order")
    monkeypatch.setattr(run_pipeline, "get_spark", lambda *a, **k: pytest.fail("spark started"))
    assert main(s, stage="silver") == 1
    assert "gold needs silver column 'date_order_flag'" in caplog.text


def test_cli_selects_stage(monkeypatch):
    stages = []
    monkeypatch.setattr(run_pipeline, "main", lambda *, stage: stages.append(stage) or 0)
    assert run_pipeline.cli([]) == 0
    assert run_pipeline.cli(["--stage", "bronze"]) == 0
    assert run_pipeline.cli(["--stage", "silver"]) == 0
    assert stages == ["all", "bronze", "silver"]
    with pytest.raises(SystemExit) as exc:
        run_pipeline.cli(["--stage", "invalid"])
    assert exc.value.code == 2

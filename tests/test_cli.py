"""Agent CLI and cost report. No Spark and no network: agent entry points are monkeypatched."""
import dataclasses
from pathlib import Path

import pytest

from agents.silver import classify as C
from agents.cli import run as cli, report
from agents.core import state_db

MSG = "OPENAI_API_KEY not set — agents need it; the pipeline (make run) does not."


@pytest.fixture
def st(tmp_path, agent_settings):
    s = dataclasses.replace(agent_settings, root=tmp_path, config_dir=tmp_path / "config", agent_config_dir=tmp_path / "config",
                            seeds_dir=tmp_path / "config" / "seeds")
    s.config_dir.mkdir()
    return s


@pytest.fixture
def keyed(monkeypatch, st):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.setattr(cli, "_spec", lambda name, settings, args: name)
    monkeypatch.setattr(cli, "_llm", lambda conn: object())
    monkeypatch.setattr(cli, "LazySpark", lambda *a, **k: object())
    return st


def fake_agents(monkeypatch, st, status_for):
    """Patch run_agent to create a proposal with status_for[name]; returns the call log."""
    calls = []

    def run_agent(spec, settings, **kw):
        conn = state_db.connect(settings)
        pid = state_db.create_proposal(conn, spec, "proposal")
        state_db.set_proposal(conn, pid, status=status_for.get(spec, "approved"))
        calls.append(spec)
        return pid
    monkeypatch.setattr(cli, "run_agent", run_agent)
    return calls


def labels(st):
    (st.config_dir / "labels.yml").write_text(
        "categories: [{name: A, definition: a}]\nurgency: [low]\nnotes_status: [other]\n")


def test_cli_missing_key_message(monkeypatch, capsys, st):
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    boom = lambda *a, **k: pytest.fail("constructed before the key check")
    monkeypatch.setattr(cli, "LazySpark", boom)
    monkeypatch.setattr(cli, "_llm", boom)
    monkeypatch.setattr(cli, "run_agent", boom)
    assert cli.main(["run"], settings=st) == 2
    err = capsys.readouterr().err
    assert err.strip() == MSG and "Traceback" not in err


def test_drift_mode_requires_file(keyed, capsys):
    assert cli.main(["run", "--name", "schema", "--mode", "drift"], settings=keyed) == 2
    assert "--drift-file" in capsys.readouterr().err


def test_schema_drift_builds_report_from_candidate(keyed, monkeypatch, tmp_path):
    cand = tmp_path / "c.csv"
    cand.write_text("a,b\n1,2\n")
    seen = {}
    monkeypatch.setattr(cli, "_spec", lambda name, settings, args: seen.update(args=args) or name)
    fake_agents(monkeypatch, keyed, {})
    monkeypatch.setattr(cli, "_drift_for", lambda settings, path: ("REPORT", path))
    assert cli.main(["run", "--name", "schema", "--mode", "drift", "--drift-file", str(cand)], settings=keyed) == 0
    assert seen["args"].mode == "drift"


def test_sequence_stops_at_first_awaiting(keyed, monkeypatch, capsys):
    calls = fake_agents(monkeypatch, keyed, {"schema": "proposed"})
    assert cli.main(["run"], settings=keyed) == 0
    assert calls == ["schema"]
    out = capsys.readouterr().out
    pid = state_db.list_proposals(state_db.connect(keyed))[0]["id"]
    assert f"Proposal {pid} awaiting review: make review" in out


def test_sequence_resumes_skipping_approved(keyed, monkeypatch, capsys):
    conn = state_db.connect(keyed)
    pid = state_db.create_proposal(conn, "schema", "proposal")
    state_db.set_proposal(conn, pid, status="approved")
    calls = fake_agents(monkeypatch, keyed, {"dq": "needs_human"})
    assert cli.main(["run"], settings=keyed) == 0
    assert calls == ["dq"]  # schema skipped, stopped at dq
    assert "skip" in capsys.readouterr().out


def test_sequence_latest_proposal_decides(keyed, monkeypatch):
    conn = state_db.connect(keyed)
    old = state_db.create_proposal(conn, "schema", "proposal")
    state_db.set_proposal(conn, old, status="approved")
    new = state_db.create_proposal(conn, "schema", "proposal")
    state_db.set_proposal(conn, new, status="rejected")
    calls = fake_agents(monkeypatch, keyed, {"schema": "proposed"})
    cli.main(["run"], settings=keyed)
    assert calls == ["schema"]


def test_sequence_labels_missing_runs_taxonomy_and_stops(keyed, monkeypatch, capsys):
    calls = fake_agents(monkeypatch, keyed, {})
    ran = []

    def tax(spark, llm, conn, settings):
        ran.append("taxonomy")
        pid = state_db.create_proposal(conn, "classify", "classify-taxonomy")
        state_db.set_proposal(conn, pid, status="needs_human")
        return pid
    monkeypatch.setattr(C, "propose_taxonomy", tax)
    monkeypatch.setattr(C, "classify", lambda *a, **k: pytest.fail("classify with no labels"))
    assert cli.main(["run"], settings=keyed) == 0
    assert calls == ["schema", "dq"] and ran == ["taxonomy"]
    assert "awaiting review: make review" in capsys.readouterr().out


def test_sequence_stops_when_items_queued(keyed, monkeypatch, capsys):
    labels(keyed)
    calls = fake_agents(monkeypatch, keyed, {})
    tasks = []

    def classify(task, spark, llm, conn, settings, **kw):
        tasks.append(task)
        return C.ClassifyReport(n_queued=2 if task == "description" else 0)
    monkeypatch.setattr(C, "classify", classify)
    assert cli.main(["run"], settings=keyed) == 0
    assert tasks == ["category", "description"] and calls == ["schema", "dq"]
    assert "make approve-classify" in capsys.readouterr().out


def test_sequence_runs_to_gold(keyed, monkeypatch):
    labels(keyed)
    calls = fake_agents(monkeypatch, keyed, {})
    tasks = []
    monkeypatch.setattr(C, "classify", lambda task, *a, **k: tasks.append(task) or C.ClassifyReport())
    assert cli.main(["run"], settings=keyed) == 0
    assert tasks == ["category", "description", "notes"] and calls == ["schema", "dq", "gold"]


def test_run_single_classify_task(keyed, monkeypatch):
    got = []
    monkeypatch.setattr(C, "classify", lambda task, *a, **k: got.append(task) or C.ClassifyReport())
    assert cli.main(["run", "--name", "classify", "--task", "notes"], settings=keyed) == 0
    assert got == ["notes"]
    assert cli.main(["run", "--name", "classify"], settings=keyed) == 2


def test_cli_reports_unreachable_state_store(keyed, capsys):
    bad = dataclasses.replace(keyed, pg=dataclasses.replace(
        keyed.pg, passwords={**keyed.pg.passwords, "agent": "wrong"}))
    assert cli.main(["run", "--name", "dq"], settings=bad) == 1
    err = capsys.readouterr().err
    assert "make db-init" in err and "Traceback" not in err


def test_agent_failure_no_traceback(keyed, monkeypatch, capsys):
    def boom(spec, settings, **kw):
        raise RuntimeError("kaput")
    monkeypatch.setattr(cli, "run_agent", boom)
    assert cli.main(["run", "--name", "dq"], settings=keyed) == 1
    err = capsys.readouterr().err
    assert "RuntimeError" in err and "kaput" not in err


def seed_calls(conn):
    rows = [("schema", "p1", 100, 50, 0.01, 200, "ok"), ("schema", "p1", 10, 5, 0.02, 400, "ok"),
            ("dq", "p2", 7, 3, 0.5, 100, "ok"), ("dq", "p2", 0, 0, 0.0, 0, "cache_hit")]
    for a, p, i, o, c, l, s in rows:
        state_db.log_call(conn, agent=a, proposal_id=p, model="m", input_tokens=i, output_tokens=o,
                          cost_usd=c, latency_ms=l, status=s)


def test_report_aggregates(agent_settings, capsys):
    conn = state_db.connect(agent_settings)
    seed_calls(conn)
    for agent, status in (("schema", "approved"), ("schema", "rejected"), ("dq", "needs_human")):
        state_db.set_proposal(conn, state_db.create_proposal(conn, agent, "proposal"), status=status)
    C._record_queued(conn, [{"task": "notes", "key": "k", "proposed": "{}", "confidence": 0.5}])
    C._store(conn, "category", "x", {"label": "A"}, 0.95, "auto")
    C._store(conn, "category", "y", {"label": "A"}, 0.5, "human")
    data = report.collect(agent_settings)
    s, d = data["agents"]["schema"], data["agents"]["dq"]
    assert (s["calls"], s["input_tokens"], s["output_tokens"]) == (2, 110, 55)
    assert s["cost_usd"] == pytest.approx(0.03) and s["avg_latency_ms"] == pytest.approx(300)
    assert (s["approved"], s["rejected"], s["needs_human"]) == (1, 1, 0)
    assert d["calls"] == 2 and d["avg_latency_ms"] == pytest.approx(100)  # cache hits excluded
    assert d["needs_human"] == 1
    assert data["classification"]["category"] == {"auto": 1, "human": 1, "queued": 0}
    assert data["classification"]["notes"]["queued"] == 1
    assert report.main([], settings=agent_settings) == 0
    out = capsys.readouterr().out
    assert "schema" in out and "0.0300" in out and "classification" in out.lower()


def test_report_empty_schema_creates_nothing(agent_settings):
    data = report.collect(agent_settings)
    assert data["agents"]["gold"]["calls"] == 0 and data["classification"]["notes"]["queued"] == 0
    from pipeline.common.db import connect
    c = connect(agent_settings)
    with c, c.cursor() as cur:
        cur.execute("select count(*) from pg_tables where schemaname = 'agent'")
        assert cur.fetchone()[0] == 0
    c.close()


def test_report_unreachable_store(agent_settings, capsys):
    bad = dataclasses.replace(agent_settings, pg=dataclasses.replace(
        agent_settings.pg, passwords={**agent_settings.pg.passwords, "agent": "wrong"}))
    assert report.main([], settings=bad) == 2
    err = capsys.readouterr().err
    assert state_db.UNAVAILABLE in err and "Traceback" not in err


SECRET = "SECRET-ROW-CONTENT-123"


@pytest.mark.parametrize("make_exc", [
    lambda: __import__("agents.core.llm", fromlist=["x"]).CostCapExceeded(f"cost 9 >= cap 1 {SECRET}"),
    lambda: __import__("agents.core.llm", fromlist=["x"]).LLMCallFailed(f"bad {SECRET}", last_error=SECRET),
    lambda: __import__("pipeline.silver.contracts", fromlist=["x"]).ContractError(f"bad row {SECRET}"),
    lambda: __import__("agents.core.llm", fromlist=["x"]).MissingApiKey(f"nokey {SECRET}"),
    lambda: ValueError(f"validation echoes {SECRET}"),
])
def test_errors_never_echo_exception_text(keyed, monkeypatch, capsys, make_exc):
    def boom(spec, settings, **kw):
        raise make_exc()
    monkeypatch.setattr(cli, "run_agent", boom)
    assert cli.main(["run", "--name", "dq"], settings=keyed) == 1
    out, err = capsys.readouterr()
    assert SECRET not in out + err and "Traceback" not in err
    assert "error:" in err or "OPENAI" in err


def test_gold_hint_printed_not_enforced(keyed, monkeypatch, capsys):
    labels(keyed)
    calls = fake_agents(monkeypatch, keyed, {})
    monkeypatch.setattr(C, "classify", lambda task, *a, **k: C.ClassifyReport())
    cli.main(["run"], settings=keyed)
    assert "make silver" in capsys.readouterr().out and calls[-1] == "gold"


def test_taxonomy_task_skips_when_pending(keyed, monkeypatch, capsys):
    conn = state_db.connect(keyed)
    pid = state_db.create_proposal(conn, "classify", "classify-taxonomy")
    state_db.set_proposal(conn, pid, status="needs_human")
    monkeypatch.setattr(C, "propose_taxonomy", lambda *a: pytest.fail("second taxonomy"))
    assert cli.main(["run", "--name", "classify", "--task", "taxonomy"], settings=keyed) == 0
    assert f"Proposal {pid} awaiting review" in capsys.readouterr().out


def test_rejected_queue_item_requeued_on_resume(keyed, monkeypatch, capsys):
    """Intended: a latest classify proposal left needs_human re-runs the task and may re-queue the item."""
    labels(keyed)
    fake_agents(monkeypatch, keyed, {})
    conn = state_db.connect(keyed)
    pid = state_db.create_proposal(conn, "classify", "classify-category")
    state_db.set_proposal(conn, pid, status="needs_human")
    runs = []

    def classify(task, *a, **k):
        runs.append(task)
        return C.ClassifyReport(n_queued=1)
    monkeypatch.setattr(C, "classify", classify)
    cli.main(["run"], settings=keyed)
    assert runs == ["category"] and "make approve-classify" in capsys.readouterr().out


def test_cost_cap_reads_env(monkeypatch):
    from agents.core import graph, llm
    monkeypatch.setenv("AGENT_COST_CAP_USD", "2.5")
    assert llm.cost_cap() == 2.5
    assert not hasattr(graph, "_cap")


def test_run_without_agent_schema_prints_unavailable(keyed, capsys):
    from test_state_unavailable import drop_agent_schema
    drop_agent_schema(keyed)
    assert cli.main(["run", "--name", "dq"], settings=keyed) != 0
    err = capsys.readouterr().err
    assert state_db.UNAVAILABLE in err and "Traceback" not in err

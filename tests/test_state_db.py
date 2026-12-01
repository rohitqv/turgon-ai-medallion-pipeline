import re

import pytest

from agents.core import state_db as db


def test_state_db_proposal_lifecycle(agent_settings):
    conn = db.connect(agent_settings)
    pid = db.create_proposal(conn, "classifier", "category_map")
    assert re.fullmatch(r"classifier-\d{8}-[0-9a-f]{4}", pid)
    assert [p["id"] for p in db.list_proposals(conn, "proposed")] == [pid]
    db.set_proposal(conn, pid, status="approved", approved_by="me", reason="ok",
                    decided_at="2026-01-01T00:00:00+00:00")
    assert db.list_proposals(conn, "proposed") == []
    assert db.list_proposals(conn, None)[0]["approved_by"] == "me"
    with pytest.raises(Exception):
        db.set_proposal(conn, pid, status="bogus")


def test_cache_and_run_cost(agent_settings):
    conn = db.connect(agent_settings)
    assert db.cache_get(conn, "k") is None
    db.cache_put(conn, "k", {"a": 1})
    assert db.cache_get(conn, "k") == {"a": 1}
    db.log_call(conn, agent="x", proposal_id="p1", cost_usd=0.25, status="ok")
    db.log_call(conn, agent="x", proposal_id="p1", cost_usd=0.5, status="ok")
    db.log_call(conn, agent="x", proposal_id="p2", cost_usd=9.0, status="ok")
    assert db.run_cost(conn, "p1") == 0.75
    assert db.run_cost(conn, "none") == 0.0


def test_concurrent_log_call_from_threads(agent_settings):
    from concurrent.futures import ThreadPoolExecutor

    conn = db.connect(agent_settings)

    def work(i):
        for j in range(25):
            db.log_call(conn, agent="x", proposal_id="p", cost_usd=0.01, status="ok")
            db.run_cost(conn, "p")

    with ThreadPoolExecutor(4) as ex:
        list(ex.map(work, range(4)))
    assert db._x(conn, "SELECT COUNT(*) AS n FROM llm_calls").fetchone()["n"] == 100
    assert db.run_cost(conn, "p") == pytest.approx(1.0)


_ENRICH = ("INSERT INTO enrichment(key, task, payload_json, confidence, approved_by) VALUES (%s,%s,%s,%s,%s) "
           "ON CONFLICT (task, key) DO UPDATE SET payload_json=excluded.payload_json, "
           "confidence=excluded.confidence, approved_by=excluded.approved_by")


def test_enrichment_same_key_different_tasks(agent_settings):
    conn = db.connect(agent_settings)
    for task in ("description", "notes"):
        db._x(conn, _ENRICH, ("h", task, "{}", 0.9, "auto"))
    db._x(conn, _ENRICH, ("h", "notes", '{"n": 2}', 0.8, "human"))  # upsert, not a duplicate
    rows = db._x(conn, "SELECT task, payload_json FROM enrichment ORDER BY task").fetchall()
    assert rows == [{"task": "description", "payload_json": "{}"}, {"task": "notes", "payload_json": '{"n": 2}'}]


def test_create_proposal_retries_on_id_collision(agent_settings, monkeypatch):
    conn = db.connect(agent_settings)
    tokens = iter(["abcd", "abcd", "ef01"])
    monkeypatch.setattr(db.secrets, "token_hex", lambda n: next(tokens))
    assert db.create_proposal(conn, "x", "k").endswith("-abcd")
    assert db.create_proposal(conn, "x", "k").endswith("-ef01")


def test_scratch_connection_is_private_to_the_session(agent_settings):
    conn = db.connect(agent_settings, scratch=True)
    db.cache_put(conn, "k", {"a": 1})
    assert db.cache_get(conn, "k") == {"a": 1}
    assert db.cache_get(db.connect(agent_settings), "k") is None

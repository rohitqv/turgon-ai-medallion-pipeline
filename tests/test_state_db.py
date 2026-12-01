import re

import pytest

from agents.core import state_db as db


def test_state_db_proposal_lifecycle(tmp_path):
    conn = db.connect(tmp_path / "a.db")
    # rollback journal, not WAL: WAL shared memory is not shared across the Docker Desktop bind mount
    assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "delete"
    assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    pid = db.create_proposal(conn, "classifier", "category_map")
    assert re.fullmatch(r"classifier-\d{8}-[0-9a-f]{4}", pid)
    assert [p["id"] for p in db.list_proposals(conn, "proposed")] == [pid]
    db.set_proposal(conn, pid, status="approved", approved_by="me", reason="ok",
                    decided_at="2026-01-01T00:00:00+00:00")
    assert db.list_proposals(conn, "proposed") == []
    assert db.list_proposals(conn, None)[0]["approved_by"] == "me"
    with pytest.raises(Exception):
        db.set_proposal(conn, pid, status="bogus")


def test_cache_and_run_cost(tmp_path):
    conn = db.connect(tmp_path / "a.db")
    assert db.cache_get(conn, "k") is None
    db.cache_put(conn, "k", {"a": 1})
    assert db.cache_get(conn, "k") == {"a": 1}
    db.log_call(conn, agent="x", proposal_id="p1", cost_usd=0.25, status="ok")
    db.log_call(conn, agent="x", proposal_id="p1", cost_usd=0.5, status="ok")
    db.log_call(conn, agent="x", proposal_id="p2", cost_usd=9.0, status="ok")
    assert db.run_cost(conn, "p1") == 0.75
    assert db.run_cost(conn, "none") == 0.0


def test_concurrent_log_call_from_threads(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    conn = db.connect(tmp_path / "a.db")

    def work(i):
        for j in range(25):
            db.log_call(conn, agent="x", proposal_id="p", cost_usd=0.01, status="ok")
            db.run_cost(conn, "p")

    with ThreadPoolExecutor(4) as ex:
        list(ex.map(work, range(4)))
    assert conn.execute("SELECT COUNT(*) FROM llm_calls").fetchone()[0] == 100
    assert db.run_cost(conn, "p") == pytest.approx(1.0)


_ENRICH = "INSERT OR REPLACE INTO enrichment(key, task, payload_json, confidence, approved_by) VALUES (?,?,?,?,?)"


def test_enrichment_same_key_different_tasks(tmp_path):
    conn = db.connect(tmp_path / "a.db")
    conn.execute(_ENRICH, ("h", "description", '{"d": 1}', 0.9, "auto"))
    conn.execute(_ENRICH, ("h", "notes", '{"n": 1}', 0.9, "auto"))
    assert sorted(r[0] for r in conn.execute("SELECT task FROM enrichment")) == ["description", "notes"]


def test_enrichment_pk_migrated(tmp_path):
    import sqlite3
    path = tmp_path / "old.db"
    old = sqlite3.connect(path)
    old.execute("CREATE TABLE enrichment(key TEXT PRIMARY KEY, task TEXT, payload_json TEXT, "
                "confidence REAL, approved_by TEXT)")
    old.execute("INSERT INTO enrichment VALUES ('h', 'description', '{}', 0.9, 'auto')")
    old.commit()
    old.close()
    conn = db.connect(path)
    conn.execute(_ENRICH, ("h", "notes", "{}", 0.9, "auto"))
    assert conn.execute("SELECT count(*) FROM enrichment").fetchone()[0] == 2
    db.connect(path)  # idempotent on an already-migrated db

"""One-off migration of agent state from the old SQLite file into the Postgres `agent` schema."""
import hashlib
import json
import sqlite3
from pathlib import Path

import pytest

from agents.cli import migrate_state
from agents.cli.migrate_state import ABANDON_REASON, MigrationRefused, migrate
from agents.core import state_db

OLD_SCHEMA = """
CREATE TABLE IF NOT EXISTS llm_cache(
  key TEXT PRIMARY KEY, response_json TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS llm_calls(
  id INTEGER PRIMARY KEY AUTOINCREMENT, agent TEXT, proposal_id TEXT, model TEXT,
  prompt_hash TEXT, input_json TEXT, output_json TEXT, input_tokens INTEGER,
  output_tokens INTEGER, cost_usd REAL, latency_ms INTEGER, status TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS proposals(
  id TEXT PRIMARY KEY, agent TEXT NOT NULL, kind TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('proposed','needs_human','approved','rejected')),
  artifact_path TEXT, summary_path TEXT, risk_flags_json TEXT, approved_by TEXT,
  decided_at TEXT, reason TEXT, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS category_map(
  raw_value TEXT PRIMARY KEY, canonical TEXT, confidence REAL, approved_by TEXT, task TEXT);
CREATE TABLE IF NOT EXISTS enrichment(
  key TEXT NOT NULL, task TEXT NOT NULL, payload_json TEXT, confidence REAL, approved_by TEXT,
  PRIMARY KEY(task, key));
"""
OLD_QUEUED_DDL = ("CREATE TABLE IF NOT EXISTS classify_queued(task TEXT, key TEXT, proposed TEXT, "
               "confidence REAL, PRIMARY KEY(task, key))")

CACHED = {"answer": [1, 2], "ok": True}
TABLES = migrate_state.TABLES


def _make_source(path: Path, *, extra_pending: bool = False) -> Path:
    db = sqlite3.connect(path)
    db.executescript(OLD_SCHEMA)
    db.execute(OLD_QUEUED_DDL)
    db.executemany("INSERT INTO llm_cache VALUES (?,?,?)",
                   [("k1", json.dumps(CACHED), "2026-01-01T00:00:00+00:00"),
                    ("k2", json.dumps({"x": 1}), "2026-01-02T00:00:00+00:00")])
    db.executemany(
        "INSERT INTO llm_calls(id, agent, proposal_id, model, prompt_hash, input_json, output_json,"
        " input_tokens, output_tokens, cost_usd, latency_ms, status, created_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        [(i, "classify", "p1", "m", "h", "{}", "{}", 10, 5, 0.25, 100, "ok", "2026-01-01T00:00:00+00:00")
         for i in (5, 6, 9)])
    db.execute("INSERT INTO proposals VALUES ('p1','classify','map','approved','a.csv','s.md','[]',"
               "'alice','2026-01-03T00:00:00+00:00','fine','2026-01-01T00:00:00+00:00')")
    db.execute("INSERT INTO proposals VALUES ('p2','schema','contract','rejected',NULL,NULL,NULL,"
               "'bob','2026-01-04T00:00:00+00:00','no','2026-01-02T00:00:00+00:00')")
    if extra_pending:
        db.execute("INSERT INTO proposals(id, agent, kind, status, created_at) "
                   "VALUES ('p3','dq','rules','proposed','2026-01-05T00:00:00+00:00')")
    db.execute("INSERT INTO category_map VALUES ('Tee','T-Shirt',0.9,'alice','category')")
    db.executemany("INSERT INTO enrichment VALUES (?,?,?,?,?)",
                   [("h1", "description", "{\"d\": 1}", 0.8, "alice"),
                    ("h1", "notes", "{\"n\": 1}", 0.7, "alice")])
    db.execute("INSERT INTO classify_queued VALUES ('category','Tee','T-Shirt',0.9)")
    db.commit()
    db.close()
    return path


@pytest.fixture
def src(tmp_path):
    return _make_source(tmp_path / "agents.db")


@pytest.fixture
def conn(agent_settings):
    c = state_db.connect(agent_settings)
    yield c
    c.close()


def _src_rows(path: Path, sql: str) -> list[dict]:
    db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in db.execute(sql).fetchall()]
    finally:
        db.close()


def _counts(conn) -> dict:
    return {t: conn.execute(f"SELECT count(*) AS n FROM {t}").fetchone()["n"]
            for t in TABLES}


def test_migrate_copies_all_rows(src, agent_settings, conn):
    counts = migrate(src, agent_settings)
    assert counts == {"llm_cache": 2, "llm_calls": 3, "proposals": 2, "category_map": 1,
                      "enrichment": 2, "classify_queued": 1}
    assert state_db.cache_get(conn, "k1") == CACHED
    assert state_db.run_cost(conn, "p1") == 0.75
    assert state_db.list_proposals(conn) == _src_rows(src, "SELECT * FROM proposals ORDER BY created_at, id")


def test_llm_calls_sequence_advanced(src, agent_settings, conn):
    migrate(src, agent_settings)
    state_db.log_call(conn, agent="classify")
    assert conn.execute("SELECT max(id) AS m FROM llm_calls").fetchone()["m"] == 10


def test_refuses_pending_without_flag(tmp_path, agent_settings, conn):
    src = _make_source(tmp_path / "p.db", extra_pending=True)
    with pytest.raises(MigrationRefused, match="p3"):
        migrate(src, agent_settings)
    assert _counts(conn)["llm_cache"] == 0


def test_abandon_pending_marks_rejected(tmp_path, agent_settings, conn):
    src = _make_source(tmp_path / "p.db", extra_pending=True)
    migrate(src, agent_settings, abandon_pending=True)
    p3 = next(p for p in state_db.list_proposals(conn) if p["id"] == "p3")
    assert p3["status"] == "rejected"
    assert p3["approved_by"] == "migration"
    assert p3["reason"] == ABANDON_REASON
    assert p3["decided_at"]


def test_refuses_when_target_has_rows(src, agent_settings, conn):
    state_db.cache_put(conn, "existing", {"a": 1})
    with pytest.raises(MigrationRefused):
        migrate(src, agent_settings)


def test_refuses_missing_file(tmp_path, agent_settings):
    with pytest.raises(MigrationRefused):
        migrate(tmp_path / "nope.db", agent_settings)


def test_mismatch_rolls_back(src, agent_settings, conn, monkeypatch):
    real = migrate_state._count
    seen = {"enrichment": 0}

    def count(c, table):
        n = real(c, table)
        if table == "enrichment":
            seen[table] += 1
            if seen[table] > 1:  # first call is the emptiness pre-check; lie only after the copy
                return n + 1
        return n

    monkeypatch.setattr(migrate_state, "_count", count)
    with pytest.raises(MigrationRefused, match="mismatch"):
        migrate(src, agent_settings)
    assert all(n == 0 for n in _counts(conn).values())


def test_source_file_untouched(src, agent_settings):
    before = hashlib.sha256(src.read_bytes()).hexdigest()
    migrate(src, agent_settings)
    assert hashlib.sha256(src.read_bytes()).hexdigest() == before


def test_main_exit_codes(src, agent_settings, capsys):
    assert migrate_state.main(["--sqlite", str(src)], settings=agent_settings) == 0
    assert "llm_cache" in capsys.readouterr().out
    assert migrate_state.main(["--sqlite", str(src)], settings=agent_settings) == 1

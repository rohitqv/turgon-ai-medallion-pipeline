"""SQLite agent state: LLM cache, call log, proposals, approved maps."""
from __future__ import annotations

import json
import secrets
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path

_SCHEMA = """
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

_CALL_FIELDS = ("agent", "proposal_id", "model", "prompt_hash", "input_json", "output_json",
                "input_tokens", "output_tokens", "cost_usd", "latency_ms", "status")
_PROPOSAL_FIELDS = ("status", "artifact_path", "summary_path", "risk_flags_json",
                    "approved_by", "decided_at", "reason")


# One module-level lock serialises all access through shared connections (the
# connection is opened with check_same_thread=False so thread pools can share it).
_LOCK = threading.RLock()


class _Result:
    def __init__(self, rows, rowcount):
        self._rows, self.rowcount = rows, rowcount

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return self._rows


def _x(conn, sql, params=()):
    """Run one statement under the lock and materialise its rows inside it."""
    with _LOCK:
        cur = conn.execute(sql, params)
        return _Result(cur.fetchall(), cur.rowcount)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def connect(path: Path) -> sqlite3.Connection:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, isolation_level=None, check_same_thread=False)  # autocommit: each write is its own short txn
    conn.row_factory = sqlite3.Row
    # Rollback journal, not WAL: the DB lives on a Docker Desktop bind mount shared by host and VM, where
    # WAL's shared-memory index is not shared and concurrent access corrupted the file.
    _x(conn, "PRAGMA journal_mode=DELETE")
    _x(conn, "PRAGMA foreign_keys=ON")
    with _LOCK:
        conn.executescript(_SCHEMA)
        _migrate_enrichment_pk(conn)
    return conn


def _migrate_enrichment_pk(conn: sqlite3.Connection) -> None:
    """Older dbs keyed `enrichment` on `key` alone, so storing a notes row could replace a description
    row with the same hash. Rebuild such a table with the composite (task, key) primary key."""
    cols = sorted((r for r in conn.execute("PRAGMA table_info(enrichment)").fetchall() if r["pk"]),
                  key=lambda r: r["pk"])
    if [r["name"] for r in cols] == ["task", "key"]:
        return
    conn.executescript("""
BEGIN;
ALTER TABLE enrichment RENAME TO enrichment_old;
CREATE TABLE enrichment(
  key TEXT NOT NULL, task TEXT NOT NULL, payload_json TEXT, confidence REAL, approved_by TEXT,
  PRIMARY KEY(task, key));
INSERT INTO enrichment SELECT key, task, payload_json, confidence, approved_by FROM enrichment_old
  WHERE task IS NOT NULL;
DROP TABLE enrichment_old;
COMMIT;
""")


def cache_get(conn: sqlite3.Connection, key: str) -> dict | None:
    row = _x(conn, "SELECT response_json FROM llm_cache WHERE key=?", (key,)).fetchone()
    return json.loads(row["response_json"]) if row else None


def cache_put(conn: sqlite3.Connection, key: str, response: dict) -> None:
    _x(conn, "INSERT OR REPLACE INTO llm_cache(key, response_json, created_at) VALUES (?,?,?)",
                 (key, json.dumps(response), _now()))


def log_call(conn: sqlite3.Connection, **fields) -> None:
    unknown = set(fields) - set(_CALL_FIELDS)
    if unknown:
        raise ValueError(f"unknown llm_calls fields: {sorted(unknown)}")
    cols = list(fields) + ["created_at"]
    vals = list(fields.values()) + [_now()]
    _x(conn, f"INSERT INTO llm_calls({','.join(cols)}) VALUES ({','.join('?' * len(cols))})", vals)


def create_proposal(conn: sqlite3.Connection, agent: str, kind: str) -> str:
    day = datetime.now(timezone.utc).strftime("%Y%m%d")
    while True:
        pid = f"{agent}-{day}-{secrets.token_hex(2)}"
        try:
            _x(conn, "INSERT INTO proposals(id, agent, kind, status, created_at) "
                         "VALUES (?,?,?,'proposed',?)", (pid, agent, kind, _now()))
            return pid
        except sqlite3.IntegrityError:
            continue


def set_proposal(conn: sqlite3.Connection, proposal_id: str, **fields) -> None:
    unknown = set(fields) - set(_PROPOSAL_FIELDS)
    if unknown:
        raise ValueError(f"unknown proposal fields: {sorted(unknown)}")
    if not fields:
        return
    sets = ", ".join(f"{k}=?" for k in fields)
    cur = _x(conn, f"UPDATE proposals SET {sets} WHERE id=?", [*fields.values(), proposal_id])
    if cur.rowcount == 0:
        raise KeyError(proposal_id)


def list_proposals(conn: sqlite3.Connection, status: str | None = None) -> list[dict]:
    if status is None:
        rows = _x(conn, "SELECT * FROM proposals ORDER BY created_at, id").fetchall()
    else:
        rows = _x(conn, "SELECT * FROM proposals WHERE status=? ORDER BY created_at, id",
                            (status,)).fetchall()
    return [dict(r) for r in rows]


def run_cost(conn: sqlite3.Connection, proposal_id: str) -> float:
    row = _x(conn, "SELECT COALESCE(SUM(cost_usd),0) AS c FROM llm_calls WHERE proposal_id=?",
                       (proposal_id,)).fetchone()
    return float(row["c"])

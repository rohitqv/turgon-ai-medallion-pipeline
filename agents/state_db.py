"""SQLite agent state: LLM cache, call log, proposals, approved maps."""
from __future__ import annotations

import json
import secrets
import sqlite3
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
  key TEXT PRIMARY KEY, task TEXT, payload_json TEXT, confidence REAL, approved_by TEXT);
"""

_CALL_FIELDS = ("agent", "proposal_id", "model", "prompt_hash", "input_json", "output_json",
                "input_tokens", "output_tokens", "cost_usd", "latency_ms", "status")
_PROPOSAL_FIELDS = ("status", "artifact_path", "summary_path", "risk_flags_json",
                    "approved_by", "decided_at", "reason")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def connect(path: Path) -> sqlite3.Connection:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, isolation_level=None)  # autocommit: each write is its own short txn
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.executescript(_SCHEMA)
    return conn


def cache_get(conn: sqlite3.Connection, key: str) -> dict | None:
    row = conn.execute("SELECT response_json FROM llm_cache WHERE key=?", (key,)).fetchone()
    return json.loads(row["response_json"]) if row else None


def cache_put(conn: sqlite3.Connection, key: str, response: dict) -> None:
    conn.execute("INSERT OR REPLACE INTO llm_cache(key, response_json, created_at) VALUES (?,?,?)",
                 (key, json.dumps(response), _now()))


def log_call(conn: sqlite3.Connection, **fields) -> None:
    unknown = set(fields) - set(_CALL_FIELDS)
    if unknown:
        raise ValueError(f"unknown llm_calls fields: {sorted(unknown)}")
    cols = list(fields) + ["created_at"]
    vals = list(fields.values()) + [_now()]
    conn.execute(f"INSERT INTO llm_calls({','.join(cols)}) VALUES ({','.join('?' * len(cols))})", vals)


def create_proposal(conn: sqlite3.Connection, agent: str, kind: str) -> str:
    day = datetime.now(timezone.utc).strftime("%Y%m%d")
    while True:
        pid = f"{agent}-{day}-{secrets.token_hex(2)}"
        try:
            conn.execute("INSERT INTO proposals(id, agent, kind, status, created_at) "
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
    cur = conn.execute(f"UPDATE proposals SET {sets} WHERE id=?", [*fields.values(), proposal_id])
    if cur.rowcount == 0:
        raise KeyError(proposal_id)


def list_proposals(conn: sqlite3.Connection, status: str | None = None) -> list[dict]:
    if status is None:
        rows = conn.execute("SELECT * FROM proposals ORDER BY created_at, id").fetchall()
    else:
        rows = conn.execute("SELECT * FROM proposals WHERE status=? ORDER BY created_at, id",
                            (status,)).fetchall()
    return [dict(r) for r in rows]


def run_cost(conn: sqlite3.Connection, proposal_id: str) -> float:
    row = conn.execute("SELECT COALESCE(SUM(cost_usd),0) AS c FROM llm_calls WHERE proposal_id=?",
                       (proposal_id,)).fetchone()
    return float(row["c"])

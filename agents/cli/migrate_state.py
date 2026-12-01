"""One-off copy of agent state from the old SQLite file into the Postgres `agent` schema.

`python -m agents.cli.migrate_state [--sqlite PATH] [--abandon-pending]`. The SQLite file is opened
read-only and left untouched as a backup. LangGraph checkpoints are not copied, so proposals still
pending would lose their paused graph: the command refuses unless `--abandon-pending` is given.
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

from agents.core import state_db
from agents.silver.classify import _QUEUED_DDL
from pipeline.common.settings import Settings, get_settings

TABLES = ("llm_cache", "llm_calls", "proposals", "category_map", "enrichment", "classify_queued")
PENDING = ("proposed", "needs_human")
ABANDON_REASON = "superseded: agent state moved to Postgres"


class MigrationRefused(Exception):
    pass


def _count(conn, table: str) -> int:
    return conn.execute(f"SELECT count(*) AS n FROM {table}").fetchone()["n"]


def _copy(src: sqlite3.Connection, conn, table: str, override=None) -> int:
    cur = src.execute(f"SELECT * FROM {table}")
    cols = [d[0] for d in cur.description]
    sql = f"INSERT INTO {table}({','.join(cols)}) VALUES ({','.join(['%s'] * len(cols))})"
    n = 0
    for row in cur:
        rec = dict(zip(cols, row))
        if override:
            rec = override(rec)
        conn.execute(sql, [rec[c] for c in cols])
        n += 1
    return n


def migrate(sqlite_path: Path, settings: Settings, *, abandon_pending: bool = False) -> dict[str, int]:
    sqlite_path = Path(sqlite_path)
    if not sqlite_path.is_file():
        raise MigrationRefused(f"source SQLite file not found: {sqlite_path}")
    src = sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True)
    try:
        present = {r[0] for r in src.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        conn = state_db.connect(settings)
        try:
            conn.execute(_QUEUED_DDL)
            full = [t for t in TABLES if _count(conn, t)]
            if full:
                raise MigrationRefused(f"target tables already have rows: {', '.join(full)}")
            pending = []
            if "proposals" in present:
                marks = ",".join("?" * len(PENDING))
                pending = [r[0] for r in src.execute(
                    f"SELECT id FROM proposals WHERE status IN ({marks}) ORDER BY id", PENDING)]
            if pending and not abandon_pending:
                raise MigrationRefused(
                    "pending proposals would lose their paused graph; approve or reject them first "
                    f"or pass --abandon-pending: {', '.join(pending)}")

            def abandon(rec: dict) -> dict:
                if rec["status"] in PENDING:
                    rec.update(status="rejected", approved_by="migration", reason=ABANDON_REASON,
                               decided_at=datetime.now(timezone.utc).isoformat())
                return rec

            counts = {}
            with conn.transaction():
                for table in TABLES:
                    if table not in present:
                        counts[table] = 0
                        continue
                    counts[table] = _copy(src, conn, table, abandon if table == "proposals" else None)
                conn.execute("SELECT setval(pg_get_serial_sequence('llm_calls','id'), "
                             "(SELECT coalesce(max(id), 1) FROM llm_calls))")
                for table in TABLES:
                    if _count(conn, table) != counts[table]:
                        raise MigrationRefused(f"row count mismatch for {table}")
            return counts
        finally:
            conn.close()
    finally:
        src.close()


def main(argv: list[str] | None = None, settings: Settings | None = None) -> int:
    settings = settings or get_settings()
    ap = argparse.ArgumentParser(prog="migrate_state", description=__doc__.splitlines()[0])
    ap.add_argument("--sqlite", type=Path, default=settings.state_dir / "agents.db")
    ap.add_argument("--abandon-pending", action="store_true")
    args = ap.parse_args(argv)
    try:
        counts = migrate(args.sqlite, settings, abandon_pending=args.abandon_pending)
    except MigrationRefused as e:
        print(f"refused: {e}")
        return 1
    except state_db.StateStoreUnavailable:
        print(state_db.UNAVAILABLE)
        return 2
    for table, n in counts.items():
        print(f"{table} {n}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

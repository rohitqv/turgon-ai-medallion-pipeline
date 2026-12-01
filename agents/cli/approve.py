"""Approval CLI: `python -m agents.cli.approve list|approve|reject`."""
from __future__ import annotations

import argparse
import os
import sys

from agents.core import state_db
from agents.core.graph import resume
from agents.core.registry import AGENT_SPECS, register  # noqa: F401  (re-exported)
from pipeline.common.settings import Settings, get_settings

# Agent modules (T16 schema, T17 DQ, T19 gold) call registry.register() on import.


def _load_registrations() -> None:
    """Import agent modules so they register themselves (missing ones are skipped)."""
    import importlib
    extra = [m for m in os.environ.get("AGENT_MODULES", "").split(",") if m]
    for mod in ("agents.silver.schema", "agents.silver.dq", "agents.gold.design", *extra):
        try:
            importlib.import_module(mod)
        except ModuleNotFoundError as e:
            if e.name != mod:
                raise


def main(argv: list[str] | None = None, settings: Settings | None = None) -> int:
    p = argparse.ArgumentParser(prog="agents.cli.approve")
    sub = p.add_subparsers(dest="cmd", required=True)
    ls = sub.add_parser("list")
    ls.add_argument("--status", choices=["proposed", "needs_human", "approved", "rejected"])
    ap = sub.add_parser("approve")
    ap.add_argument("id")
    ap.add_argument("--by", default=os.environ.get("APPROVER"))
    rj = sub.add_parser("reject")
    rj.add_argument("id")
    rj.add_argument("--reason", required=True)
    rj.add_argument("--by", default=os.environ.get("APPROVER"))
    args = p.parse_args(argv)
    if args.cmd == "reject" and not args.reason.strip():
        p.error("--reason must not be empty")

    settings = settings or get_settings()
    try:
        conn = state_db.connect(settings)
    except state_db.StateStoreUnavailable:
        print(state_db.UNAVAILABLE, file=sys.stderr)
        return 2
    if args.cmd == "list":
        for r in state_db.list_proposals(conn, args.status):
            print(f"{r['id']}\t{r['agent']}\t{r['status']}\t{r['summary_path'] or '-'}")
        return 0

    if not args.by:
        print("error: approver unknown; pass --by or set APPROVER", file=sys.stderr)
        return 2
    row = next((r for r in state_db.list_proposals(conn) if r["id"] == args.id), None)
    if row is None:
        print(f"error: no such proposal {args.id}", file=sys.stderr)
        return 1
    _load_registrations()
    if row["agent"] not in AGENT_SPECS:
        print(f"error: agent {row['agent']!r} is not registered", file=sys.stderr)
        return 1
    spec = AGENT_SPECS[row["agent"]](settings)
    decision = {"action": args.cmd, "by": args.by, "reason": getattr(args, "reason", None)}
    try:
        resume(spec, args.id, decision, settings)
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    print(f"{args.id}: {'approved' if args.cmd == 'approve' else 'rejected'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

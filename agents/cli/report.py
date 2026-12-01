"""Plain-text cost and acceptance report: `python -m agents.cli.report [--db PATH]`.

Read-only: the SQLite file is opened with mode=ro and never created. A missing file or a missing
table reads as zeros. Average latency excludes cache hits (they cost no API round trip).
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
from pathlib import Path

AGENTS = ("schema", "dq", "classify", "gold")
TASKS = ("category", "description", "notes")
STATUSES = ("approved", "rejected", "needs_human", "proposed")


def _tables(conn) -> set[str]:
    return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def _empty_agent() -> dict:
    return {"calls": 0, "cached": 0, "input_tokens": 0, "output_tokens": 0, "cost_usd": 0.0,
            "avg_latency_ms": 0.0, **{s: 0 for s in STATUSES}}


def collect(db: Path) -> dict:
    agents = {a: _empty_agent() for a in AGENTS}
    cls = {t: {"auto": 0, "human": 0, "queued": 0} for t in TASKS}
    db = Path(db)
    if not db.exists():
        return {"agents": agents, "classification": cls}
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        have = _tables(conn)
        if "llm_calls" in have:
            for a, n, i, o, c, cached, lat in conn.execute(
                    "SELECT agent, COUNT(*), COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0), "
                    "COALESCE(SUM(cost_usd),0), SUM(status='cache_hit'), "
                    "AVG(CASE WHEN status!='cache_hit' THEN latency_ms END) FROM llm_calls GROUP BY agent"):
                agents.setdefault(a, _empty_agent()).update(
                    calls=n, input_tokens=i, output_tokens=o, cost_usd=c, cached=cached or 0,
                    avg_latency_ms=lat or 0.0)
        if "proposals" in have:
            for a, s, n in conn.execute("SELECT agent, status, COUNT(*) FROM proposals GROUP BY agent, status"):
                agents.setdefault(a, _empty_agent())[s] = n
        for table, task_expr in (("category_map", "COALESCE(task,'category')"), ("enrichment", "task")):
            if table in have:
                for t, by, n in conn.execute(
                        f"SELECT {task_expr}, approved_by, COUNT(*) FROM {table} GROUP BY 1, 2"):
                    if t in cls:
                        cls[t]["auto" if by == "auto" else "human"] += n
        if "classify_queued" in have:
            for t, n in conn.execute("SELECT task, COUNT(*) FROM classify_queued GROUP BY task"):
                if t in cls:
                    cls[t]["queued"] = n
    finally:
        conn.close()
    return {"agents": agents, "classification": cls}


def render(data: dict) -> str:
    head = ["agent", "calls", "cached", "in_tok", "out_tok", "usd", "avg_ms",
            "approved", "rejected", "needs_human", "proposed"]
    rows = [head]
    totals = _empty_agent()
    for a, v in data["agents"].items():
        rows.append([a, v["calls"], v["cached"], v["input_tokens"], v["output_tokens"], f"{v['cost_usd']:.4f}",
                     f"{v['avg_latency_ms']:.0f}", *[v[s] for s in STATUSES]])
        for k in ("calls", "cached", "input_tokens", "output_tokens", "cost_usd", *STATUSES):
            totals[k] += v[k]
    rows.append(["total", totals["calls"], totals["cached"], totals["input_tokens"], totals["output_tokens"],
                 f"{totals['cost_usd']:.4f}", "-", *[totals[s] for s in STATUSES]])
    rows += [[], ["classification", "auto", "human", "queued"]]
    for t, v in data["classification"].items():
        rows.append([t, v["auto"], v["human"], v["queued"]])
    widths = [max((len(str(r[i])) for r in rows if i < len(r)), default=0) for i in range(len(head))]
    return "\n".join("  ".join(str(c).ljust(widths[i]) for i, c in enumerate(r)).rstrip() for r in rows)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="agents.cli.report")
    ap.add_argument("--db", default=None, help="agent state db (default: state/agents.db)")
    args = ap.parse_args(argv)
    if args.db is None:
        from pipeline.common.settings import get_settings
        args.db = get_settings().agent_db
    print(render(collect(Path(args.db))))
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Plain-text cost and acceptance report: `python -m agents.cli.report`.

Read-only: one read-only Postgres transaction as role `agent`; it never creates tables. A missing
table reads as zeros. Average latency excludes cache hits (they cost no API round trip).
"""
from __future__ import annotations

import argparse
import sys

import psycopg
from psycopg.rows import dict_row

from agents.core import state_db
from pipeline.common.settings import Settings, get_settings

AGENTS = ("schema", "dq", "classify", "gold")
TASKS = ("category", "description", "notes")
STATUSES = ("approved", "rejected", "needs_human", "proposed")


def _empty_agent() -> dict:
    return {"calls": 0, "cached": 0, "input_tokens": 0, "output_tokens": 0, "cost_usd": 0.0,
            "avg_latency_ms": 0.0, **{s: 0 for s in STATUSES}}


def _has(conn, table: str) -> bool:
    return conn.execute("SELECT to_regclass(%s) IS NOT NULL AS present",
                        (f"agent.{table}",)).fetchone()["present"]


def collect(settings: Settings) -> dict:
    agents = {a: _empty_agent() for a in AGENTS}
    cls = {t: {"auto": 0, "human": 0, "queued": 0} for t in TASKS}
    try:
        conn = psycopg.connect(**state_db.conninfo(settings), row_factory=dict_row)
    except psycopg.OperationalError as e:
        raise state_db.StateStoreUnavailable(state_db.UNAVAILABLE) from e
    try:
        conn.read_only = True
        if not conn.execute(
                "SELECT CASE WHEN to_regnamespace('agent') IS NULL THEN false "
                "ELSE has_schema_privilege('agent', 'USAGE') END AS ok").fetchone()["ok"]:
            raise state_db.StateStoreUnavailable(state_db.UNAVAILABLE)
        if _has(conn, "llm_calls"):
            for r in conn.execute(
                    "SELECT agent, COUNT(*) AS n, COALESCE(SUM(input_tokens),0) AS i, "
                    "COALESCE(SUM(output_tokens),0) AS o, COALESCE(SUM(cost_usd),0) AS c, "
                    "COUNT(*) FILTER (WHERE status = 'cache_hit') AS cached, "
                    "AVG(CASE WHEN status != 'cache_hit' THEN latency_ms END) AS lat "
                    "FROM llm_calls GROUP BY agent"):
                agents.setdefault(r["agent"], _empty_agent()).update(
                    calls=int(r["n"]), input_tokens=int(r["i"]), output_tokens=int(r["o"]),
                    cost_usd=float(r["c"]), cached=int(r["cached"] or 0),
                    avg_latency_ms=float(r["lat"] or 0.0))
        if _has(conn, "proposals"):
            for r in conn.execute("SELECT agent, status, COUNT(*) AS n FROM proposals GROUP BY agent, status"):
                agents.setdefault(r["agent"], _empty_agent())[r["status"]] = int(r["n"])
        for table, task_expr in (("category_map", "COALESCE(task,'category')"), ("enrichment", "task")):
            if _has(conn, table):
                for r in conn.execute(
                        f"SELECT {task_expr} AS t, approved_by, COUNT(*) AS n FROM {table} GROUP BY 1, 2"):
                    if r["t"] in cls:
                        cls[r["t"]]["auto" if r["approved_by"] == "auto" else "human"] += int(r["n"])
        if _has(conn, "classify_queued"):
            for r in conn.execute("SELECT task, COUNT(*) AS n FROM classify_queued GROUP BY task"):
                if r["task"] in cls:
                    cls[r["task"]]["queued"] = int(r["n"])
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


def main(argv: list[str] | None = None, settings: Settings | None = None) -> int:
    argparse.ArgumentParser(prog="agents.cli.report").parse_args(argv)
    if settings is None:
        settings = get_settings()
    try:
        print(render(collect(settings)))
    except state_db.StateStoreUnavailable:
        print(state_db.UNAVAILABLE, file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())

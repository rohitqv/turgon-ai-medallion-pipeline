"""Show logged LLM calls: `python -m agents.cli.llm_call [--id N | --proposal ID] [--limit N]`.

With `--id`, prints that call's metadata, every input message and the output (JSON pretty-printed).
Without it, lists calls (newest first), optionally only one proposal's. Read-only: one read-only
Postgres transaction as role `agent`.
"""
from __future__ import annotations

import argparse
import json
import sys
import unicodedata

import psycopg
from psycopg.rows import dict_row

from agents.core import state_db
from pipeline.common.settings import Settings, get_settings

LIST_COLS = ("id", "created_at", "agent", "proposal_id", "model", "status",
             "input_tokens", "output_tokens", "cost_usd", "latency_ms")


def _safe(text: str) -> str:
    """Show control and format characters (ESC, BEL, bidi overrides...) as visible escapes so stored
    ticket text or model output can't drive the terminal. Newlines and tabs are kept."""
    return "".join(
        ch if ch in "\n\t" or unicodedata.category(ch) not in ("Cc", "Cf")
        else (f"\\x{ord(ch):02x}" if ord(ch) < 0x100 else f"\\u{ord(ch):04x}")
        for ch in text)


def _connect(settings: Settings):
    try:
        conn = psycopg.connect(**state_db.conninfo(settings), row_factory=dict_row)
    except psycopg.OperationalError as e:
        raise state_db.StateStoreUnavailable(state_db.UNAVAILABLE) from e
    conn.read_only = True
    if conn.execute("SELECT to_regclass('agent.llm_calls') IS NULL AS missing").fetchone()["missing"]:
        conn.close()
        raise state_db.StateStoreUnavailable(state_db.UNAVAILABLE)
    return conn


def list_calls(conn, proposal: str | None, limit: int) -> list[dict]:
    where, params = ("WHERE proposal_id = %s", [proposal]) if proposal else ("", [])
    # a proposal's calls read best oldest first; the global list newest first
    order = "id" if proposal else "id DESC"
    return conn.execute(f"SELECT {', '.join(LIST_COLS)} FROM llm_calls {where} "
                        f"ORDER BY {order} LIMIT %s", [*params, limit]).fetchall()


def get_call(conn, call_id: int) -> dict | None:
    return conn.execute("SELECT * FROM llm_calls WHERE id = %s", (call_id,)).fetchone()


def render_list(rows: list[dict]) -> str:
    if not rows:
        return "no LLM calls found"
    table = [list(LIST_COLS)] + [
        [("" if r[c] is None else f"{r[c]:.4f}" if c == "cost_usd" else _safe(str(r[c]))) for c in LIST_COLS]
        for r in rows]
    widths = [max(len(row[i]) for row in table) for i in range(len(LIST_COLS))]
    return "\n".join("  ".join(v.ljust(widths[i]) for i, v in enumerate(row)).rstrip() for row in table)


def _pretty(text: str | None) -> str:
    if text is None:
        return "(none)"
    try:
        return json.dumps(json.loads(text), indent=2, ensure_ascii=False)
    except ValueError:  # failed calls store the error as plain text
        return text


def render_call(r: dict) -> str:
    cost = "" if r["cost_usd"] is None else f"{r['cost_usd']:.4f}"
    out = [f"call {r['id']}  agent={r['agent']}  proposal={r['proposal_id']}  model={r['model']}  "
           f"status={r['status']}",
           f"tokens in={r['input_tokens']} out={r['output_tokens']}  usd={cost}  "
           f"latency_ms={r['latency_ms']}  at={r['created_at']}  prompt_hash={r['prompt_hash']}"]
    try:
        messages = json.loads(r["input_json"] or "[]")
    except ValueError:
        messages = [{"type": "raw", "content": r["input_json"]}]
    for i, m in enumerate(messages, 1):
        content = m.get("content")
        if not isinstance(content, str):
            content = json.dumps(content, indent=2, ensure_ascii=False)
        out += ["", f"=== input message {i}/{len(messages)} ({m.get('type')})", content]
    out += ["", "=== output", _pretty(r["output_json"])]
    return _safe("\n".join(out))


def main(argv: list[str] | None = None, settings: Settings | None = None) -> int:
    p = argparse.ArgumentParser(prog="agents.cli.llm_call")
    p.add_argument("--id", type=int, help="show this call's full input and output")
    p.add_argument("--proposal", help="list only this proposal's calls")
    p.add_argument("--limit", type=int, default=50, help="max calls to list (default 50)")
    args = p.parse_args(argv)
    if settings is None:
        settings = get_settings()
    try:
        conn = _connect(settings)
    except state_db.StateStoreUnavailable:
        print(state_db.UNAVAILABLE, file=sys.stderr)
        return 2
    try:
        if args.id is not None:
            row = get_call(conn, args.id)
            if row is None:
                print(f"no LLM call with id {args.id}", file=sys.stderr)
                return 1
            print(render_call(row))
        else:
            print(render_list(list_calls(conn, args.proposal, args.limit)))
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())

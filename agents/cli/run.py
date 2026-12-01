"""Agent CLI: `python -m agents.cli.run run [--name schema|dq|classify|gold] [--task ...] [--mode ...]`.

Approval is never automatic here: the CLI only proposes. With no `--name` it runs the sequence
schema -> dq -> classify -> gold and stops right after the first step that leaves something awaiting
a human, so a re-run resumes where it left off.

"Already approved" (resume rule): the LATEST proposal of that agent (proposals table, ordered by
created_at) has status `approved`. Such agents are skipped. A later proposed/needs_human/rejected
proposal makes the agent run again. Classification is resumed per task (kind `classify-<task>`).
Intended: an item a human rejected in a queue stores nothing, so on resume it is asked again and may be
re-queued (the reviewer sees it again rather than it being silently dropped).
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from agents.silver import classify as classify_agent
from agents.core import state_db
from agents.core.graph import run_agent
from agents.core.llm import cost_cap
from agents.core.registry import AGENT_SPECS
from pipeline.common.settings import Settings, get_settings
from pipeline.common.spark import LazySpark

MISSING_KEY = "OPENAI_API_KEY not set — agents need it; the pipeline (make run) does not."
SEQUENCE = ("schema", "dq", "classify", "gold")
TASKS = ("category", "description", "notes")
CONTRACT_FILE = "silver_schema.yml"
AWAITING = ("proposed", "needs_human")


class Stop(Exception):
    """The sequence must stop here (something awaits a human)."""


def _llm(conn):
    from agents.core.llm import LLM
    return LLM("cheap", conn, cost_cap_usd=cost_cap())


def _drift_for(settings: Settings, path: Path):
    """DriftReport of the candidate file's header against the current contract (as the pipeline does)."""
    from pyspark.sql.types import StringType, StructField, StructType
    from pipeline.bronze.ingest import _header
    from pipeline.silver.contracts import load_contract
    from pipeline.silver.drift import check_drift
    spark = LazySpark(settings, "agents_cli")
    cols = _header(Path(path))
    df = spark.createDataFrame([], StructType([StructField(c, StringType()) for c in cols]))
    return check_drift(spark, df, load_contract(settings.config_dir / CONTRACT_FILE), None)


def _spec(name: str, settings: Settings, args):
    from agents.cli.approve import _load_registrations
    _load_registrations()
    if name == "schema" and getattr(args, "mode", "initial") == "drift":
        from agents.silver.schema import schema_spec
        cand = Path(args.drift_file)
        return schema_spec(settings, "drift", _drift_for(settings, cand), cand)
    return AGENT_SPECS[name](settings)


def _latest(conn, agent: str, kind: str | None = None) -> dict | None:
    rows = [p for p in state_db.list_proposals(conn) if p["agent"] == agent and (kind is None or p["kind"] == kind)]
    return rows[-1] if rows else None


def _await_msg(pid: str) -> str:
    return f"Proposal {pid} awaiting review: make review"


def _run_graph_agent(name, settings, conn, args) -> None:
    pid = run_agent(_spec(name, settings, args), settings)
    status = next(p["status"] for p in state_db.list_proposals(conn) if p["id"] == pid)
    if status in AWAITING:
        print(_await_msg(pid))
        raise Stop


def _run_classify_task(task, settings, conn, args) -> None:
    spark, llm = LazySpark(settings, "agents_cli"), _llm(conn)
    if task == "taxonomy":
        last = _latest(conn, "classify", "classify-taxonomy")
        if last and last["status"] in AWAITING:  # do not pay for a second taxonomy while one waits
            print(_await_msg(last["id"]))
            raise Stop
        pid = classify_agent.propose_taxonomy(spark, llm, conn, settings)
        print(_await_msg(pid))
        print(f"  approve it with: python -m agents.silver.classify approve-taxonomy {pid}"
              " (make approve-taxonomy id=<id>)")
        raise Stop
    rep = classify_agent.classify(task, spark, llm, conn, settings)
    print(f"classify {task}: {rep}")
    if rep.n_omitted or rep.n_rejected_label:
        print(f"classify {task}: {rep.n_omitted + rep.n_rejected_label} item(s) unanswered; "
              "the next `make agents` asks for them again")
    if rep.n_queued:
        q = classify_agent.queue_path(settings, task)
        print(f"{rep.n_queued} item(s) queued for human review: fill the decision column in {q}, "
              f"then: make approve-classify file={q}")
        raise Stop


def _run_classify_sequence(settings, conn, args) -> None:
    try:
        classify_agent.load_labels(settings)
    except classify_agent.LabelsMissing:
        last = _latest(conn, "classify", "classify-taxonomy")
        if last and last["status"] in AWAITING:  # do not pay for a second taxonomy while one waits
            print(_await_msg(last["id"]))
            raise Stop
        _run_classify_task("taxonomy", settings, conn, args)
        return
    for task in TASKS:
        last = _latest(conn, "classify", f"classify-{task}")
        if last and last["status"] == "approved":
            print(f"skip classify {task}: latest proposal {last['id']} already approved")
            continue
        _run_classify_task(task, settings, conn, args)


def _sequence(settings, conn, args) -> None:
    for name in SEQUENCE:
        if name == "classify":
            _run_classify_sequence(settings, conn, args)
            continue
        last = _latest(conn, name)
        if last and last["status"] == "approved":
            print(f"skip {name}: latest proposal {last['id']} already approved")
            continue
        if name == "gold":
            print("dq rules approved — run `make silver` to rebuild silver before reviewing gold.")
        _run_graph_agent(name, settings, conn, args)
    print("all agents have approved proposals")


def _safe_error(e: Exception) -> str:
    """Fixed, data-free text: exception messages can embed prompts, rows or LLM output."""
    from agents.core.llm import CostCapExceeded, LLMCallFailed, MissingApiKey
    from pipeline.silver.contracts import ContractError
    hint = "see `make agent-report` / llm_calls for details"
    if isinstance(e, MissingApiKey):
        return MISSING_KEY
    if isinstance(e, state_db.StateStoreUnavailable):
        return state_db.UNAVAILABLE
    if isinstance(e, CostCapExceeded):
        return f"error: CostCapExceeded: run cost reached the cap of {cost_cap():.2f} USD (AGENT_COST_CAP_USD)"
    if isinstance(e, LLMCallFailed):
        return f"error: LLMCallFailed: {hint}"
    if isinstance(e, ContractError):
        return "error: ContractError: check config/silver_schema.yml"
    return f"error: {type(e).__name__}: {hint}"


def main(argv: list[str] | None = None, settings: Settings | None = None) -> int:
    ap = argparse.ArgumentParser(prog="agents.cli.run")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--name", choices=list(SEQUENCE))
    r.add_argument("--task", choices=[*TASKS, "taxonomy"])
    r.add_argument("--mode", choices=["initial", "drift"], default="initial")
    r.add_argument("--drift-file")
    args = ap.parse_args(argv)

    def fail(msg: str, code: int = 2) -> int:
        print(f"error: {msg}", file=sys.stderr)
        return code

    if args.mode == "drift" and args.name != "schema":
        return fail("--mode drift applies to --name schema only")
    if args.mode == "drift" and not args.drift_file:
        return fail("--mode drift requires --drift-file PATH (the candidate CSV)")
    if args.drift_file and args.mode != "drift":
        return fail("--drift-file is only used with --mode drift")
    if args.name == "classify" and not args.task:
        return fail("--name classify requires --task category|description|notes|taxonomy")
    if args.task and args.name != "classify":
        return fail("--task applies to --name classify only")
    if not os.environ.get("OPENAI_API_KEY"):  # before any Spark or LLM construction
        print(MISSING_KEY, file=sys.stderr)
        return 2

    settings = settings or get_settings()
    try:
        conn = state_db.connect(settings)
        if args.name is None:
            _sequence(settings, conn, args)
        elif args.name == "classify":
            _run_classify_task(args.task, settings, conn, args)
        else:
            _run_graph_agent(args.name, settings, conn, args)
    except Stop:
        return 0
    except Exception as e:  # the proposal is already recorded as needs_human by the graph
        print(_safe_error(e), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

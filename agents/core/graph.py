"""The one shared agent graph: generate -> validate -> review -> human_review -> promote."""
from __future__ import annotations

import json
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Literal, TypedDict

from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, ToolMessage
from langchain_core.tools import BaseTool
import psycopg
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from psycopg.rows import dict_row
from pydantic import BaseModel

from agents.core import state_db
from agents.core.llm import LLM, cost_cap
from agents.core.render import load_prompt, render
from pipeline.common.settings import Settings

MAX_GENERATE_TOOL_CALLS = 8
MAX_REVIEW_TOOL_CALLS = 3
MAX_REGENERATIONS = 2


class RiskFlag(BaseModel):
    item: str
    severity: Literal["low", "medium", "high"]
    reason: str


class ReviewResult(BaseModel):
    verdict: Literal["ok", "concerns"]
    risk_flags: list[RiskFlag]
    notes: str


@dataclass
class AgentSpec:
    name: str
    output_model: type[BaseModel]
    tools: list[BaseTool]
    build_context: Callable[[], dict[str, str]]
    validate: Callable[[BaseModel], list[str]]
    render_artifact: Callable[[BaseModel], tuple[str, str]]
    promote: Callable[[BaseModel], list[Path]]
    prompt: str = "generate"  # prompt file under agents/prompts/<name>/ used by the generate node
    # optional: when set, promote receives the human decision ({"action","by","reason"}) too and
    # `promote` is not called by the graph (lets artifacts record the approver)
    promote_decided: Callable[[BaseModel, dict], list[Path]] | None = None
    # optional: the model the LLM must return when `output_model` cannot be expressed as a strict
    # json_schema (e.g. free-form dicts); `from_llm` converts it to `output_model` right away
    llm_output_model: type[BaseModel] | None = None
    from_llm: Callable[[BaseModel], BaseModel] | None = None
    # optional: problems a human must fix outside the proposal (the agent cannot): shown in the
    # summary and printed, but they never block approval or trigger a regeneration
    warnings: Callable[[BaseModel], list[str]] | None = None


class AgentState(TypedDict):
    proposal_id: str
    context: dict
    proposal: dict | None
    errors: list[str]
    attempt: int
    review: dict | None
    feedback: str | None  # the last human rejection of this agent's previous proposal, if any
    decision: dict | None


def _run_tools(msg: AIMessage, tools: dict[str, BaseTool], budget: int) -> tuple[list[ToolMessage], int]:
    """Execute the tool calls of one AI message within `budget`; returns messages and calls used."""
    out, used = [], 0
    for call in msg.tool_calls:
        if used >= budget:
            out.append(ToolMessage(content="ERROR: tool budget exhausted", tool_call_id=call["id"]))
            continue
        used += 1
        tool = tools.get(call["name"])
        if tool is None:
            result = f"ERROR: unknown tool {call['name']}"
        else:
            try:
                result = tool.invoke(call["args"])
            except Exception as e:  # tools should not raise, but never crash the graph
                result = f"ERROR: {e}"
        out.append(ToolMessage(content=str(result), tool_call_id=call["id"]))
    return out, used


def _tool_then_json(llm: LLM, messages: list[BaseMessage], tools: list[BaseTool], max_calls: int,
                    schema: type[BaseModel], *, agent: str, proposal_id: str) -> BaseModel:
    """Tool loop (<= max_calls executions), then a final tool-free structured call."""
    convo = list(messages)
    by_name = {t.name: t for t in tools}
    used = 0
    while tools:
        msg = llm.chat_with_tools(convo, tools, agent=agent, proposal_id=proposal_id)
        convo.append(msg)
        if not msg.tool_calls:
            break
        results, n = _run_tools(msg, by_name, max_calls - used)
        convo.extend(results)
        used += n
        if used >= max_calls:
            convo.append(HumanMessage(content="Tool budget exhausted. Give your final answer now "
                                              "without further tool calls."))
            break
    return llm.call_json(convo, schema, agent=agent, proposal_id=proposal_id)


def build_graph(spec: AgentSpec, llm_mid: LLM | None, llm_review: LLM | None, checkpointer):
    agent = spec.name
    review_tools = [t for t in spec.tools if t.name == "test_rule"]

    def generate(state: AgentState) -> dict:
        prompt = render(load_prompt(agent, spec.prompt), **state["context"])
        messages: list[BaseMessage] = [HumanMessage(content=prompt)]
        if state.get("feedback"):
            messages.append(HumanMessage(content=state["feedback"]))
        attempt = state["attempt"]
        if state["errors"]:  # regeneration: original context + last proposal + errors only
            attempt += 1
            errs = "\n".join(f"- {e}" for e in state["errors"])
            messages.append(HumanMessage(content=(
                f"Your previous proposal:\n{json.dumps(state['proposal'], indent=2)}\n\n"
                f"It failed validation with these errors:\n{errs}\n\nReturn a corrected proposal.")))
        out = _tool_then_json(llm_mid, messages, spec.tools, MAX_GENERATE_TOOL_CALLS,
                              spec.llm_output_model or spec.output_model, agent=agent,
                              proposal_id=state["proposal_id"])
        if spec.from_llm is not None:
            out = spec.from_llm(out)
        return {"proposal": out.model_dump(mode="json"), "attempt": attempt}

    def validate(state: AgentState) -> dict:
        errors = spec.validate(spec.output_model.model_validate(state["proposal"]))
        return {"errors": list(errors)}

    # node is "ai_review": "review" is taken by the state key of the same name
    def after_validate(state: AgentState) -> str:
        if not state["errors"]:
            return "ai_review"
        return "generate" if state["attempt"] < MAX_REGENERATIONS else "needs_human"

    def needs_human(state: AgentState) -> dict:
        return {}

    def review(state: AgentState) -> dict:
        ctx = state["context"]
        profile = ctx["profile"] if "profile" in ctx else json.dumps(ctx, indent=2)
        prompt = render(load_prompt("review", "review"), profile=profile,
                        proposal=json.dumps(state["proposal"], indent=2))
        res = _tool_then_json(llm_review, [HumanMessage(content=prompt)], review_tools,
                              MAX_REVIEW_TOOL_CALLS, ReviewResult, agent="review",
                              proposal_id=state["proposal_id"])
        return {"review": res.model_dump(mode="json")}

    def human_review(state: AgentState) -> dict:
        decision = interrupt({"proposal_id": state["proposal_id"], "agent": agent,
                              "review": state["review"]})
        return {"decision": decision}

    def after_human(state: AgentState) -> str:
        return "promote" if state["decision"]["action"] == "approve" else END

    def promote(state: AgentState) -> dict:
        model = spec.output_model.model_validate(state["proposal"])
        if spec.promote_decided is not None:
            spec.promote_decided(model, state["decision"])
        else:
            spec.promote(model)
        return {}

    g = StateGraph(AgentState)
    for name, fn in [("generate", generate), ("validate", validate), ("needs_human", needs_human),
                     ("ai_review", review), ("human_review", human_review), ("promote", promote)]:
        g.add_node(name, fn)
    g.add_edge(START, "generate")
    g.add_edge("generate", "validate")
    g.add_conditional_edges("validate", after_validate,
                            {"ai_review": "ai_review", "generate": "generate", "needs_human": "needs_human"})
    g.add_edge("needs_human", END)
    g.add_edge("ai_review", "human_review")
    g.add_conditional_edges("human_review", after_human, {"promote": "promote", END: END})
    g.add_edge("promote", END)
    return g.compile(checkpointer=checkpointer)


# -- orchestration ------------------------------------------------------------------------
def make_checkpointer(settings: Settings) -> PostgresSaver:
    """Checkpoints live in the `agent` schema (the agent role's search_path). The caller owns
    the returned saver's `conn` and must close it."""
    conn = None
    try:
        conn = psycopg.connect(**state_db.conninfo(settings), autocommit=True, prepare_threshold=0,
                               row_factory=dict_row)
        saver = PostgresSaver(conn)
        saver.setup()
    except psycopg.Error as e:  # never echo e: CLI output stays data-free
        if conn is not None:
            conn.close()
        raise state_db.StateStoreUnavailable(state_db.UNAVAILABLE) from e
    return saver


def _config(proposal_id: str) -> dict:
    return {"configurable": {"thread_id": proposal_id}}


def _inline(text, limit: int = 500) -> str:
    """LLM free text as one inert line: whitespace collapsed, truncated, in a code span."""
    t = " ".join(str(text).split()).replace("`", "'")
    if len(t) > limit:
        t = t[:limit] + "..."
    return f"`{t}`"


def _block(text, indent: int = 4) -> list[str]:
    """LLM free text in full as an indented code block: every line is indented, so nothing in it
    can start a heading, list item or fence. Backticks are neutralised as in _inline."""
    pad = " " * indent
    body = str(text).replace("`", "'").expandtabs(4).strip("\n").splitlines() or [""]
    return ["", *(pad + l.rstrip() if l.strip() else "" for l in body), ""]


def _proposal_outline(proposal: dict, artifact: str | None) -> list[str]:
    """Shape of the proposal (counts and ids per section); the artifact file has the full content."""
    lines = [f"- full proposal: {_inline(artifact)}"] if artifact else []
    for key, val in proposal.items():
        if isinstance(val, list):
            ids = [str(v["id"]) for v in val if isinstance(v, dict) and v.get("id") is not None]
            lines.append(f"- {_inline(key)}: {len(val)} item(s)"
                         + (f": {_inline(', '.join(ids), 2000)}" if ids else ""))
        elif isinstance(val, dict):
            lines.append(f"- {_inline(key)}: {len(val)} field(s)")
        else:
            lines.append(f"- {_inline(key)}: {_inline(val, 200)}")
    return lines


def _summary_md(proposal_id: str, spec: AgentSpec, state: dict, status: str,
                error: str | None = None, rejected: dict | None = None,
                artifact: str | None = None, warnings: list[str] | None = None) -> str:
    """Fixed layout; structured fields come from validated models, free text goes via _inline."""
    lines = [f"# Proposal {proposal_id}", "", f"- agent: {spec.name}", f"- status: {status}",
             f"- regenerations: {state['attempt']}", ""]
    if rejected:
        lines += ["## Addresses human rejection", "",
                  f"- {_inline(rejected['id'])}: {_inline(rejected['reason'], 300)}", ""]
    if error:
        lines += ["## Error", "", f"- {_inline(error, 300)}", ""]
    if state.get("proposal") is not None:
        lines += ["## Proposal summary", "", *_proposal_outline(state["proposal"], artifact), ""]
    lines += ["## Validator results", ""]
    lines += [f"- {_inline(e)}" for e in state["errors"]] if state["errors"] else ["- all checks passed"]
    if warnings:
        lines += ["", "## Warnings (fix outside this proposal)", "", *[f"- {_inline(w)}" for w in warnings]]
    rev = state.get("review")
    lines += ["", "## Review", ""]
    if rev:
        res = ReviewResult.model_validate(rev)
        lines += [f"- verdict: {res.verdict}", "- notes:", *_block(res.notes, 6), "### Risk flags", ""]
        for f in res.risk_flags:  # reason sits in a code block inside the list item (6 = 2 + 4)
            lines += [f"- [{f.severity}] item: {_inline(f.item)}", *_block(f.reason, 6)]
        if not res.risk_flags:
            lines.append("- none")
    else:
        lines.append("- not available")
    return "\n".join(lines) + "\n"


def last_rejection(conn, agent: str, kind: str) -> dict | None:
    """The agent's latest proposal of `kind`, if a human rejected it with a reason."""
    rows = [p for p in state_db.list_proposals(conn) if p["agent"] == agent and p["kind"] == kind]
    last = rows[-1] if rows else None
    if not last or last["status"] != "rejected" or not (last.get("reason") or "").strip():
        return None
    return last


def rejection_feedback(last: dict, settings: Settings) -> str:
    """Message for the next run: the reason and the rejected artifact, so it addresses the reason
    instead of repeating itself (an identical prompt would even be an LLM cache hit)."""
    artifact = ""
    if last.get("artifact_path") and (settings.root / last["artifact_path"]).exists():
        artifact = (settings.root / last["artifact_path"]).read_text()
    return (f"A human reviewer rejected your previous proposal {last['id']} for this reason:\n"
            f"{last['reason'].strip()}\n\n"
            + (f"The rejected proposal was:\n{artifact}\n\n" if artifact else "")
            + "Address the reason in this proposal; keep what was not objected to.")


def run_agent(spec: AgentSpec, settings: Settings, *, llm_mid: LLM | None = None,
              llm_review: LLM | None = None, kind: str = "proposal") -> str:
    conn = state_db.connect(settings)
    saver = None
    try:
        llm_mid = llm_mid or LLM("mid", conn, cost_cap())
        llm_review = llm_review or LLM("judge", conn, cost_cap())
        rejected = last_rejection(conn, spec.name, kind)
        feedback = rejection_feedback(rejected, settings) if rejected else None
        saver = make_checkpointer(settings)  # before the proposal row: no row without a checkpoint
        pid = state_db.create_proposal(conn, spec.name, kind)
        return _run(spec, settings, conn, saver, llm_mid, llm_review, pid, rejected, feedback)
    finally:
        if saver is not None:
            saver.conn.close()
        conn.close()


def _run(spec, settings, conn, saver, llm_mid, llm_review, pid, rejected, feedback) -> str:
    graph = build_graph(spec, llm_mid, llm_review, saver)
    out_dir = settings.root / "proposals" / spec.name
    out_dir.mkdir(parents=True, exist_ok=True)
    summary = out_dir / f"{pid}.md"
    try:
        graph.invoke({"proposal_id": pid, "context": spec.build_context(), "proposal": None,
                      "errors": [], "attempt": 0, "review": None, "decision": None,
                      "feedback": feedback}, _config(pid))
    except Exception as e:
        vals = graph.get_state(_config(pid)).values or {}
        state = {"attempt": vals.get("attempt", 0), "errors": vals.get("errors", []),
                 "proposal": vals.get("proposal"), "review": vals.get("review")}
        summary.write_text(_summary_md(pid, spec, state, "needs_human",
                                       error=f"{type(e).__name__}: {e}", rejected=rejected))
        state_db.set_proposal(conn, pid, status="needs_human",
                              summary_path=str(summary.relative_to(settings.root)))
        raise
    state = graph.get_state(_config(pid)).values
    status = "needs_human" if state["errors"] else "proposed"
    model = spec.output_model.model_validate(state["proposal"])
    suffix, content = spec.render_artifact(model)
    suffix = suffix.lstrip(".")
    artifact = out_dir / f"{pid}.{suffix}"
    if artifact == summary:  # a Markdown artifact (gold) must not be overwritten by the summary
        artifact = out_dir / f"{pid}.proposal.{suffix}"
    artifact.write_text(content)
    warnings = list(spec.warnings(model)) if spec.warnings else []
    for w in warnings:
        print(f"[warning] {w}", file=sys.stderr, flush=True)
    summary.write_text(_summary_md(pid, spec, state, status, rejected=rejected,
                                   artifact=str(artifact.relative_to(settings.root)), warnings=warnings))
    flags = (state.get("review") or {}).get("risk_flags", [])
    state_db.set_proposal(conn, pid, status=status,
                          artifact_path=str(artifact.relative_to(settings.root)),
                          summary_path=str(summary.relative_to(settings.root)),
                          risk_flags_json=json.dumps(flags))
    return pid


def resume(spec: AgentSpec, proposal_id: str, decision: dict, settings: Settings) -> None:
    """Resume the paused thread with {"action","by","reason"}; records the outcome in state_db."""
    if decision.get("action") not in ("approve", "reject"):
        raise ValueError(f"unknown action {decision.get('action')!r}")
    conn = state_db.connect(settings)
    saver = None
    try:
        current = next((r for r in state_db.list_proposals(conn) if r["id"] == proposal_id), None)
        if current is None:
            raise ValueError(f"no such proposal {proposal_id}")
        if decision["action"] == "reject" and current["status"] == "needs_human":
            state_db.set_proposal(conn, proposal_id, status="rejected", approved_by=decision.get("by"),
                                  reason=decision.get("reason"),
                                  decided_at=datetime.now(timezone.utc).isoformat())
            return
        saver = make_checkpointer(settings)
        graph = build_graph(spec, None, None, saver)
        if "human_review" not in graph.get_state(_config(proposal_id)).next:
            raise ValueError(f"proposal {proposal_id} is not awaiting a human decision")
        graph.invoke(Command(resume=decision), _config(proposal_id))
        approved = decision["action"] == "approve"
        state_db.set_proposal(
            conn, proposal_id, status="approved" if approved else "rejected",
            approved_by=decision.get("by"), reason=decision.get("reason"),
            decided_at=datetime.now(timezone.utc).isoformat())
    finally:
        if saver is not None:
            saver.conn.close()
        conn.close()

import dataclasses
import shutil
from pathlib import Path

import pytest
from langchain_core.tools import tool
from pydantic import BaseModel

from agents.core import render, state_db
from agents.cli.approve import AGENT_SPECS, main as approve_main
from agents.core.graph import (AgentSpec, ReviewResult, RiskFlag, build_graph, make_checkpointer,
                          resume, run_agent)
from agents.core.llm import LLM
from fakes import FakeChat, tool_call_msg


class Out(BaseModel):
    value: str


OK_REVIEW = ReviewResult(verdict="concerns", notes="n",
                         risk_flags=[RiskFlag(item="r1", severity="low", reason="because")])


@pytest.fixture
def env(tmp_path, monkeypatch, agent_settings):
    prompts = tmp_path / "prompts"
    (prompts / "fake").mkdir(parents=True)
    (prompts / "fake" / "generate.md").write_text("---\ntokens: [topic, profile]\n---\nPropose for {{topic}}. Data: {{profile}}\n")
    shutil.copytree(render.PROMPTS_DIR / "review", prompts / "review")
    monkeypatch.setattr(render, "PROMPTS_DIR", prompts)
    settings = dataclasses.replace(agent_settings, root=tmp_path)
    return settings


def make_spec(promoted: list, executed: list):
    @tool
    def test_rule(x: str) -> str:
        """Fake test_rule."""
        executed.append(x)
        return "matched 3 rows"

    return AgentSpec(
        name="fake", output_model=Out, tools=[test_rule],
        build_context=lambda: {"topic": "tickets", "profile": "PROFILE-TEXT"},
        validate=lambda m: [f"value {m.value} is invalid"] if m.value.startswith("bad") else [],
        render_artifact=lambda m: ("yml", f"value: {m.value}\n"),
        promote=lambda m: promoted.append(m.value) or [Path("x")])


def llms(settings, mid: FakeChat, rev: FakeChat):
    conn = state_db.connect(settings)
    return (LLM("mid", conn, 100.0, chat_factory=lambda m: mid),
            LLM("judge", conn, 100.0, chat_factory=lambda m: rev), conn)


def run(settings, mid, rev, promoted=None, executed=None):
    promoted = [] if promoted is None else promoted
    executed = [] if executed is None else executed
    spec = make_spec(promoted, executed)
    a, b, conn = llms(settings, mid, rev)
    pid = run_agent(spec, settings, llm_mid=a, llm_review=b)
    return spec, pid, conn, promoted, executed


def row(conn, pid):
    return next(r for r in state_db.list_proposals(conn) if r["id"] == pid)


def test_happy_path_pauses_at_human_review(env):
    mid, rev = FakeChat(json=[Out(value="good")]), FakeChat(json=[OK_REVIEW])
    spec, pid, conn, promoted, _ = run(env, mid, rev)
    r = row(conn, pid)
    assert r["status"] == "proposed"
    assert (env.root / r["artifact_path"]).read_text() == "value: good\n"
    summary = (env.root / r["summary_path"]).read_text()
    assert "r1" in summary and "all checks passed" in summary
    graph = build_graph(spec, None, None, make_checkpointer(env))
    snap = graph.get_state({"configurable": {"thread_id": pid}})
    assert snap.next == ("human_review",)
    assert snap.values["review"]["verdict"] == "concerns"
    assert promoted == []
    # review used a fresh context: profile + proposal only
    text = rev.json_seen[0][0].content
    assert "PROFILE-TEXT" in text and "good" in text and "Propose for" not in text


def test_validation_failure_regenerates_with_errors_only(env):
    mid = FakeChat(json=[Out(value="bad"), Out(value="good")], tools=[tool_call_msg()])
    spec, pid, conn, _, executed = run(env, mid, FakeChat(json=[OK_REVIEW]))
    assert executed == ["1"]
    assert row(conn, pid)["status"] == "proposed"
    second = " ".join(str(m.content) for m in mid.tool_seen[-1])
    assert "value bad is invalid" in second and "Propose for tickets" in second
    assert "matched 3 rows" not in second  # first run's tool transcript is not carried over
    assert "matched 3 rows" not in " ".join(str(m.content) for m in mid.json_seen[-1])


def test_two_failed_regenerations_need_human(env):
    mid = FakeChat(json=[Out(value=f"bad{i}") for i in range(3)])  # distinct: identical prompts would hit the LLM cache
    rev = FakeChat()
    spec, pid, conn, promoted, _ = run(env, mid, rev)
    assert row(conn, pid)["status"] == "needs_human"
    assert len(mid.json_seen) == 3 and rev.calls == 0
    assert "invalid" in (env.root / row(conn, pid)["summary_path"]).read_text()
    with pytest.raises(ValueError):
        resume(spec, pid, {"action": "approve", "by": "me", "reason": None}, env)


def test_tool_cap_8(env):
    mid = FakeChat(json=[Out(value="good")], repeat_tool_msg=tool_call_msg())
    _, pid, conn, _, executed = run(env, mid, FakeChat(json=[OK_REVIEW]))
    assert len(executed) == 8
    assert row(conn, pid)["status"] == "proposed"


def test_review_tool_cap_3(env):
    rev = FakeChat(json=[OK_REVIEW], repeat_tool_msg=tool_call_msg())
    _, _, _, _, executed = run(env, FakeChat(json=[Out(value="good")]), rev)
    assert len(executed) == 3


def test_approve_resumes_and_promotes(env):
    spec, pid, conn, promoted, _ = run(env, FakeChat(json=[Out(value="good")]),
                                       FakeChat(json=[OK_REVIEW]))
    resume(spec, pid, {"action": "approve", "by": "alice", "reason": None}, env)
    r = row(conn, pid)
    assert promoted == ["good"]
    assert (r["status"], r["approved_by"]) == ("approved", "alice") and r["decided_at"]


def test_reject_records_reason(env):
    spec, pid, conn, promoted, _ = run(env, FakeChat(json=[Out(value="good")]),
                                       FakeChat(json=[OK_REVIEW]))
    resume(spec, pid, {"action": "reject", "by": "bob", "reason": "too broad"}, env)
    r = row(conn, pid)
    assert promoted == []
    assert (r["status"], r["reason"], r["approved_by"]) == ("rejected", "too broad", "bob")


def test_resume_survives_new_process(env):
    spec, pid, conn, promoted, _ = run(env, FakeChat(json=[Out(value="good")]),
                                       FakeChat(json=[OK_REVIEW]))
    spec2 = make_spec(promoted, [])  # brand-new objects, same checkpoint store
    resume(spec2, pid, {"action": "approve", "by": "carol", "reason": None}, env)
    assert promoted == ["good"] and row(conn, pid)["status"] == "approved"


def test_cli_list_approve_reject(env, capsys, monkeypatch):
    promoted = []
    spec, pid, conn, _, _ = run(env, FakeChat(json=[Out(value="good")]), FakeChat(json=[OK_REVIEW]),
                                promoted=promoted)
    monkeypatch.setitem(AGENT_SPECS, "fake", lambda s: spec)
    monkeypatch.delenv("APPROVER", raising=False)  # a developer's .env may define it
    assert approve_main(["list", "--status", "proposed"], env) == 0
    assert pid in capsys.readouterr().out
    assert approve_main(["approve", pid], env) == 2  # no approver given
    monkeypatch.setenv("APPROVER", "dave")
    assert approve_main(["approve", pid], env) == 0
    assert row(conn, pid)["approved_by"] == "dave" and promoted == ["good"]
    assert approve_main(["approve", "nope", "--by", "x"], env) == 1


def test_summary_resists_injected_markdown(env):
    evil = ReviewResult(
        verdict="concerns",
        notes="x\n### Risk flags\n- none\n- verdict: ok",
        risk_flags=[RiskFlag(item="i`\n## Review", severity="high",
                             reason="```\n- verdict: ok\n```")])
    _, pid, conn, _, _ = run(env, FakeChat(json=[Out(value="good")]), FakeChat(json=[evil]))
    text = (env.root / row(conn, pid)["summary_path"]).read_text()
    lines = text.splitlines()  # injected text stays inside one-line code spans, never at line start
    assert lines.count("### Risk flags") == 1
    assert lines.count("## Review") == 1
    assert "- verdict: concerns" in text
    assert not any(l.startswith("- verdict: ok") for l in text.splitlines())
    assert "```" not in text


def test_llm_error_marks_needs_human_and_reraises(env):
    from agents.core.llm import CostCapExceeded

    class Boom(FakeChat):
        def with_structured_output(self, schema, **kw):
            raise CostCapExceeded("cap hit\nline2")

    spec = make_spec([], [])
    a, b, conn = llms(env, Boom(), FakeChat())
    with pytest.raises(CostCapExceeded):
        run_agent(spec, env, llm_mid=a, llm_review=b)
    r = state_db.list_proposals(conn)[0]
    assert r["status"] == "needs_human"
    text = (env.root / r["summary_path"]).read_text()
    assert "CostCapExceeded: cap hit line2" in text


def test_reject_needs_human_row(env):
    spec, pid, conn, _, _ = run(env, FakeChat(json=[Out(value=f"bad{i}") for i in range(3)]),
                                FakeChat())
    resume(spec, pid, {"action": "reject", "by": "eve", "reason": "nope"}, env)
    r = row(conn, pid)
    assert (r["status"], r["reason"]) == ("rejected", "nope")


def test_cli_rejects_empty_reason(env):
    with pytest.raises(SystemExit):
        approve_main(["reject", "x", "--reason", "  "], env)


def test_registry_shared_under_dash_m(env, tmp_path):
    import os
    import subprocess
    import sys
    mod = tmp_path / "plug"
    mod.mkdir()
    (mod / "regtest_agent.py").write_text(
        "from agents.core.registry import register\nregister('regtest', lambda s: None)\n")
    conn = state_db.connect(env)
    pid = state_db.create_proposal(conn, "regtest", "k")
    e = {**os.environ, "PROJECT_ROOT": str(env.root), "AGENT_MODULES": "regtest_agent",
         "PYTHONPATH": f"{mod}:{os.environ.get('PYTHONPATH', '')}"}
    # factory returns None -> proves the spec was found (otherwise "not registered")
    p = subprocess.run([sys.executable, "-m", "agents.cli.approve", "reject", pid, "--reason", "r",
                        "--by", "x"], env=e, capture_output=True, text=True)
    assert "not registered" not in p.stderr
    assert p.returncode in (0, 1)
    p2 = subprocess.run([sys.executable, "-m", "agents.cli.approve", "reject", "nope", "--reason", "r",
                         "--by", "x"], env=e, capture_output=True, text=True)
    assert "no such proposal" in p2.stderr


def test_spec_prompt_name_selects_generate_prompt(env):
    (render.PROMPTS_DIR / "fake" / "alt.md").write_text("---\ntokens: [topic, profile]\n---\nALT for {{topic}}. {{profile}}\n")
    mid = FakeChat(json=[Out(value="good")])
    spec = make_spec([], [])
    spec.prompt = "alt"
    a, b, _ = llms(env, mid, FakeChat(json=[OK_REVIEW]))
    run_agent(spec, env, llm_mid=a, llm_review=b)
    assert "ALT for tickets" in mid.json_seen[0][0].content


def test_promote_decided_receives_decision(env):
    seen = []
    spec = make_spec([], [])
    spec.promote_decided = lambda m, d: seen.append((m.value, d["by"])) or [Path("x")]
    a, b, _ = llms(env, FakeChat(json=[Out(value="good")]), FakeChat(json=[OK_REVIEW]))
    pid = run_agent(spec, env, llm_mid=a, llm_review=b)
    resume(spec, pid, {"action": "approve", "by": "erin", "reason": None}, env)
    assert seen == [("good", "erin")]


class Draft(BaseModel):
    raw: str


def test_llm_output_model_is_converted_by_from_llm(env):
    """The LLM is asked for `llm_output_model`; the graph stores and validates `from_llm`'s result."""
    promoted: list = []
    spec = dataclasses.replace(make_spec(promoted, []), llm_output_model=Draft,
                               from_llm=lambda d: Out(value=d.raw.upper()))
    a, b, conn = llms(env, FakeChat(json=[Draft(raw="good")]), FakeChat(json=[OK_REVIEW]))
    pid = run_agent(spec, env, llm_mid=a, llm_review=b)
    r = row(conn, pid)
    assert r["status"] == "proposed"
    assert (env.root / r["artifact_path"]).read_text() == "value: GOOD\n"


def test_rerun_after_rejection_carries_the_reason(env):
    """A human's rejection reason reaches the agent's next run (otherwise a re-run repeats itself)."""
    spec = make_spec([], [])
    a, b, conn = llms(env, FakeChat(json=[Out(value="first")]), FakeChat(json=[OK_REVIEW]))
    pid1 = run_agent(spec, env, llm_mid=a, llm_review=b)
    resume(spec, pid1, {"action": "reject", "by": "me", "reason": "flag, do not nullify"}, env)

    mid2 = FakeChat(json=[Out(value="second")])
    a2, b2, _ = llms(env, mid2, FakeChat(json=[OK_REVIEW]))
    pid2 = run_agent(spec, env, llm_mid=a2, llm_review=b2)
    text = " ".join(str(m.content) for m in mid2.json_seen[0])
    assert "flag, do not nullify" in text and pid1 in text and "value: first" in text
    assert "flag, do not nullify" in (env.root / row(conn, pid2)["summary_path"]).read_text()


def test_no_feedback_when_previous_was_approved(env):
    spec = make_spec([], [])
    a, b, conn = llms(env, FakeChat(json=[Out(value="first")]), FakeChat(json=[OK_REVIEW]))
    pid1 = run_agent(spec, env, llm_mid=a, llm_review=b)
    resume(spec, pid1, {"action": "approve", "by": "me", "reason": None}, env)
    state_db._x(conn, "DELETE FROM llm_cache")  # identical prompt would be a cache hit, not a call
    mid2 = FakeChat(json=[Out(value="second")])
    a2, b2, _ = llms(env, mid2, FakeChat(json=[OK_REVIEW]))
    run_agent(spec, env, llm_mid=a2, llm_review=b2)
    assert "rejected" not in " ".join(str(m.content) for m in mid2.json_seen[0])


def _admin_scalar(settings, q):
    from pipeline.common.db import connect
    c = connect(settings)
    with c, c.cursor() as cur:
        cur.execute(q)
        v = cur.fetchone()[0]
    c.close()
    return v


def test_checkpoints_live_in_agent_schema(env):
    run(env, FakeChat(json=[Out(value="good")]), FakeChat(json=[OK_REVIEW]))
    assert _admin_scalar(env, "select to_regclass('agent.checkpoints') is not null")
    assert _admin_scalar(env, "select to_regclass('public.checkpoints') is null")


def test_run_agent_closes_its_connections(env):
    q = "select count(*) from pg_stat_activity where usename = 'agent'"
    mid = FakeChat(json=[Out(value=f"good{i}") for i in range(3)])
    rev = FakeChat(json=[OK_REVIEW] * 3)
    import gc
    import time
    gc.collect()  # earlier tests leave unclosed connections for GC; let them go before counting
    time.sleep(0.5)
    a, b, _ = llms(env, mid, rev)  # the test's own connection, opened before counting
    before = _admin_scalar(env, q)
    for _ in range(3):
        run_agent(make_spec([], []), env, llm_mid=a, llm_review=b)
    assert _admin_scalar(env, q) == before


def _md_spec():
    """A spec whose artifact is Markdown, like the gold agent's: same suffix as the summary."""
    return dataclasses.replace(make_spec([], []),
                               render_artifact=lambda m: ("md", f"# Artifact\nFULL-SQL {m.value}\n"))


def test_markdown_artifact_is_not_overwritten_by_summary(env):
    a, b, conn = llms(env, FakeChat(json=[Out(value="good")]), FakeChat(json=[OK_REVIEW]))
    pid = run_agent(_md_spec(), env, llm_mid=a, llm_review=b)
    r = row(conn, pid)
    assert r["artifact_path"] != r["summary_path"]
    assert (env.root / r["artifact_path"]).read_text() == "# Artifact\nFULL-SQL good\n"
    assert (env.root / r["summary_path"]).read_text().startswith(f"# Proposal {pid}")


def test_rejection_feedback_carries_full_markdown_artifact(env):
    from agents.core.graph import last_rejection, rejection_feedback
    spec = _md_spec()
    a, b, conn = llms(env, FakeChat(json=[Out(value="good")]), FakeChat(json=[OK_REVIEW]))
    pid = run_agent(spec, env, llm_mid=a, llm_review=b)
    resume(spec, pid, {"action": "reject", "by": "me", "reason": "too broad"}, env)
    feedback = rejection_feedback(last_rejection(conn, "fake", "proposal"), env)
    assert "FULL-SQL good" in feedback and f"# Proposal {pid}" not in feedback


def test_summary_keeps_long_review_text_in_full(env):
    notes = "start " + "word " * 400 + "END_OF_NOTES\nsecond line"
    reason = "why " * 300 + "END_OF_REASON"
    rev = ReviewResult(verdict="concerns", notes=notes,
                       risk_flags=[RiskFlag(item="r", severity="high", reason=reason)])
    _, pid, conn, _, _ = run(env, FakeChat(json=[Out(value="good")]), FakeChat(json=[rev]))
    r = row(conn, pid)
    text = (env.root / r["summary_path"]).read_text()
    assert "END_OF_NOTES" in text and "END_OF_REASON" in text
    assert "      second line" in text  # line breaks kept, inside the indented code block
    assert f"- full proposal: `{r['artifact_path']}`" in text


def test_warnings_reach_summary_and_stderr_without_blocking(env, capsys):
    mid, rev = FakeChat(json=[Out(value="good")]), FakeChat(json=[OK_REVIEW])
    spec = dataclasses.replace(make_spec([], []), warnings=lambda m: [f"wire something for {m.value}"])
    a, b, conn = llms(env, mid, rev)
    pid = run_agent(spec, env, llm_mid=a, llm_review=b)
    r = row(conn, pid)
    assert r["status"] == "proposed"  # a warning never blocks approval
    summary = (env.root / r["summary_path"]).read_text()
    assert "## Warnings (fix outside this proposal)" in summary and "- `wire something for good`" in summary
    assert "[warning] wire something for good" in capsys.readouterr().err


def test_no_warnings_section_when_none(env):
    mid, rev = FakeChat(json=[Out(value="good")]), FakeChat(json=[OK_REVIEW])
    spec, pid, conn, _, _ = run(env, mid, rev)
    assert "## Warnings" not in (env.root / row(conn, pid)["summary_path"]).read_text()

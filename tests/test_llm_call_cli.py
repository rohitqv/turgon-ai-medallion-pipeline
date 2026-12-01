"""`agents.cli.llm_call`: list logged LLM calls and show one call's full input and output."""
import dataclasses
import json

from agents.cli import llm_call
from agents.core import state_db


def _seed(conn) -> None:
    state_db.log_call(conn, agent="dq", proposal_id="p1", model="m1", prompt_hash="h",
                      input_json=json.dumps([{"type": "human", "content": "PROMPT-ONE"},
                                             {"type": "tool", "content": "TOOL-RESULT"}]),
                      output_json=json.dumps({"rules": [{"id": "r1"}]}),
                      input_tokens=10, output_tokens=5, cost_usd=0.0123, latency_ms=50, status="ok")
    state_db.log_call(conn, agent="review", proposal_id="p2", model="m2", prompt_hash="h2",
                      input_json=json.dumps([{"type": "human", "content": "PROMPT-TWO"}]),
                      output_json="rate limited", input_tokens=0, output_tokens=0, cost_usd=0.0,
                      latency_ms=5, status="failed")


def _ids(conn) -> list[int]:
    return [r["id"] for r in conn.execute("SELECT id FROM llm_calls ORDER BY id").fetchall()]


def test_list_and_show(agent_settings, capsys):
    conn = state_db.connect(agent_settings)
    _seed(conn)
    first, second = _ids(conn)

    assert llm_call.main([], settings=agent_settings) == 0
    out = capsys.readouterr().out
    assert out.index("review") < out.index("dq")  # newest first
    assert "0.0123" in out and "PROMPT" not in out

    assert llm_call.main(["--proposal", "p1"], settings=agent_settings) == 0
    out = capsys.readouterr().out
    assert "dq" in out and "review" not in out

    assert llm_call.main(["--id", str(first)], settings=agent_settings) == 0
    out = capsys.readouterr().out
    assert "=== input message 1/2 (human)\nPROMPT-ONE" in out
    assert "=== input message 2/2 (tool)\nTOOL-RESULT" in out
    assert '"id": "r1"' in out  # output JSON pretty-printed

    assert llm_call.main(["--id", str(second)], settings=agent_settings) == 0
    out = capsys.readouterr().out
    assert "status=failed" in out and "=== output\nrate limited" in out
    conn.close()


def test_missing_id_and_empty_list(agent_settings, capsys):
    state_db.connect(agent_settings).close()  # creates the empty tables
    assert llm_call.main([], settings=agent_settings) == 0
    assert "no LLM calls found" in capsys.readouterr().out
    assert llm_call.main(["--id", "999"], settings=agent_settings) == 1
    assert "no LLM call with id 999" in capsys.readouterr().err


def test_unavailable_store(agent_settings, capsys):
    # empty schema: no llm_calls table, and the CLI must not create one
    assert llm_call.main([], settings=agent_settings) == 2
    bad = dataclasses.replace(agent_settings, pg=dataclasses.replace(
        agent_settings.pg, passwords={**agent_settings.pg.passwords, "agent": "wrong"}))
    assert llm_call.main([], settings=bad) == 2
    err = capsys.readouterr().err
    assert state_db.UNAVAILABLE in err and "Traceback" not in err


def test_control_characters_are_escaped_not_sent_to_the_terminal(agent_settings, capsys):
    # Prompts carry raw ticket text and model output; an embedded escape sequence must not
    # reach the terminal (it could recolour, hide or retitle what the reviewer sees).
    conn = state_db.connect(agent_settings)
    evil = "before\x1b[2J\x1b]0;pwned\x07‮after\ttab\nline2"
    state_db.log_call(conn, agent="dq\x1b[31m", proposal_id="p1", model="m", prompt_hash="h",
                      input_json=json.dumps([{"type": "human", "content": evil}]),
                      output_json="err \x1b[1mbold", input_tokens=1, output_tokens=1,
                      cost_usd=0.0, latency_ms=1, status="failed")
    call_id = _ids(conn)[0]
    assert llm_call.main(["--id", str(call_id)], settings=agent_settings) == 0
    shown = capsys.readouterr().out
    assert llm_call.main([], settings=agent_settings) == 0
    listed = capsys.readouterr().out
    for out in (shown, listed):
        assert "\x1b" not in out and "\x07" not in out and "‮" not in out
    assert "before\\x1b[2J\\x1b]0;pwned\\x07\\u202eafter\ttab\nline2" in shown  # \t and \n kept
    assert "err \\x1b[1mbold" in shown and "dq\\x1b[31m" in listed
    conn.close()

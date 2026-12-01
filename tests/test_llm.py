import pytest
from langchain_core.messages import AIMessage, HumanMessage
from pydantic import BaseModel

from agents.core import state_db as db
from agents.core.llm import LLM, CostCapExceeded, LLMCallFailed, MissingApiKey, load_llm_config


class Out(BaseModel):
    label: str


class FakeChat:
    """Duck-typed chat model; `script` items: BaseModel | 'bad' | Exception."""

    def __init__(self, script, tokens=(1000, 500)):
        self.script, self.calls, self.seen, self.tokens = list(script), 0, [], tokens

    def with_structured_output(self, schema, **kw):
        assert kw == {"method": "json_schema", "strict": True, "include_raw": True}
        return self

    def bind_tools(self, tools):
        return self

    def invoke(self, messages):
        self.calls += 1
        self.seen.append(list(messages))
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        raw = AIMessage(content="{broken", usage_metadata={
            "input_tokens": self.tokens[0], "output_tokens": self.tokens[1],
            "total_tokens": sum(self.tokens)})
        if item == "bad":
            return {"raw": raw, "parsed": None, "parsing_error": ValueError("bad json")}
        return {"raw": raw, "parsed": item, "parsing_error": None}


@pytest.fixture
def conn(agent_settings):
    return db.connect(agent_settings)


def make(conn, chat, cap=10.0, tier="cheap"):
    return LLM(tier, conn, cap, chat_factory=lambda model: chat)


CFG = load_llm_config()
PRICE = CFG["prices_per_million"][CFG["tiers"]["cheap"]]
ONE_M_INPUT_COST = PRICE["input"]  # USD for a call with 1M input tokens
CAP_BELOW_ONE_CALL = ONE_M_INPUT_COST / 2
MSG = [HumanMessage(content="classify")]


def test_call_json_success_logs_tokens_and_cost(conn):
    chat = FakeChat([Out(label="a")])
    res = make(conn, chat).call_json(MSG, Out, agent="t", proposal_id="p")
    assert res == Out(label="a")
    row = conn.execute("SELECT * FROM llm_calls").fetchone()
    assert (row["status"], row["input_tokens"], row["output_tokens"]) == ("ok", 1000, 500)
    assert row["cost_usd"] == pytest.approx(1000 / 1e6 * PRICE["input"] + 500 / 1e6 * PRICE["output"])


def test_call_json_cache_hit_makes_no_call(conn):
    chat = FakeChat([Out(label="a")])
    llm = make(conn, chat)
    llm.call_json(MSG, Out, agent="t", proposal_id="p")
    assert llm.call_json(MSG, Out, agent="t", proposal_id="p") == Out(label="a")
    assert chat.calls == 1
    row = conn.execute("SELECT * FROM llm_calls ORDER BY id DESC").fetchone()
    assert (row["status"], row["input_tokens"], row["output_tokens"], row["cost_usd"]) == (
        "cache_hit", 0, 0, 0.0)


def test_retry_once_on_malformed_succeeds_with_error_appended(conn):
    chat = FakeChat(["bad", Out(label="z")])
    assert make(conn, chat).call_json(MSG, Out, agent="t", proposal_id=None).label == "z"
    assert chat.calls == 2
    follow = chat.seen[1]
    assert len(follow) == 3 and "{broken" in follow[1].content and "bad json" in follow[2].content


def test_call_json_retries_once_on_malformed_then_fails(conn):
    chat = FakeChat(["bad", "bad"])
    with pytest.raises(LLMCallFailed) as ei:
        make(conn, chat).call_json(MSG, Out, agent="t", proposal_id="p")
    assert chat.calls == 2 and "bad json" in str(ei.value.last_error)
    assert conn.execute("SELECT status FROM llm_calls").fetchone()["status"] == "failed"


def test_timeout_then_success(conn):
    chat = FakeChat([TimeoutError(), Out(label="a")])
    assert make(conn, chat).call_json(MSG, Out, agent="t", proposal_id="p").label == "a"
    assert chat.calls == 2


def test_timeout_retry_does_not_chain_with_parse_retry(conn):
    chat = FakeChat([TimeoutError(), "bad", Out(label="never")])
    with pytest.raises(LLMCallFailed):
        make(conn, chat).call_json(MSG, Out, agent="t", proposal_id="p")
    assert chat.calls == 2


def test_cost_cap_blocks_call(conn):
    db.log_call(conn, agent="t", proposal_id="p", cost_usd=1.0, status="ok")
    chat = FakeChat([Out(label="a")])
    with pytest.raises(CostCapExceeded):
        make(conn, chat, cap=1.0).call_json(MSG, Out, agent="t", proposal_id="p")
    assert chat.calls == 0


def test_cost_cap_running_total_without_proposal(conn):
    chat = FakeChat([Out(label="a"), Out(label="b")], tokens=(1_000_000, 0))
    llm = make(conn, chat, cap=CAP_BELOW_ONE_CALL)  # one 1M-token call costs more than the cap
    llm.call_json([HumanMessage(content="1")], Out, agent="t", proposal_id=None)
    with pytest.raises(CostCapExceeded):
        llm.call_json([HumanMessage(content="2")], Out, agent="t", proposal_id=None)
    assert chat.calls == 1


def test_unknown_model_price_is_zero(conn, tmp_path):
    cfg = tmp_path / "llm.yml"
    cfg.write_text("tiers: {cheap: x, mid: y, judge: z}\nprices_per_million: {}\n")
    chat = FakeChat([Out(label="a")])
    llm = LLM("cheap", conn, 1.0, chat_factory=lambda m: chat, config_path=cfg)
    llm.call_json(MSG, Out, agent="t", proposal_id="p")
    assert conn.execute("SELECT cost_usd FROM llm_calls").fetchone()["cost_usd"] == 0.0


def test_chat_with_tools_logs_and_retries_timeout(conn):
    class ToolChat(FakeChat):
        def invoke(self, messages):
            self.calls += 1
            item = self.script.pop(0)
            if isinstance(item, Exception):
                raise item
            return item

    msg = AIMessage(content="", tool_calls=[{"name": "t", "args": {}, "id": "1"}],
                    usage_metadata={"input_tokens": 10, "output_tokens": 5, "total_tokens": 15})
    chat = ToolChat([TimeoutError(), msg])
    out = make(conn, chat).chat_with_tools(MSG, [], agent="t", proposal_id="p")
    assert out is msg and chat.calls == 2
    assert conn.execute("SELECT input_tokens FROM llm_calls").fetchone()["input_tokens"] == 10


def test_missing_api_key(conn, monkeypatch):
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    with pytest.raises(MissingApiKey, match="OPENAI_API_KEY not set"):
        LLM("cheap", conn, 1.0)


def test_judge_tier_differs(tmp_path):
    cfg = tmp_path / "llm.yml"
    cfg.write_text("tiers: {cheap: a, mid: b, judge: b}\nprices_per_million: {}\n")
    with pytest.raises(AssertionError):
        load_llm_config(cfg)
    tiers = CFG["tiers"]
    assert tiers["judge"] not in (tiers["cheap"], tiers["mid"])


class RateLimited(Exception):
    pass


def test_call_json_non_retryable_error_logged_and_wrapped(conn):
    chat = FakeChat(["bad", RateLimited("429")])
    with pytest.raises(LLMCallFailed) as ei:
        make(conn, chat).call_json(MSG, Out, agent="t", proposal_id="p")
    assert isinstance(ei.value.last_error, RateLimited) and chat.calls == 2
    row = conn.execute("SELECT * FROM llm_calls").fetchone()
    assert row["status"] == "failed" and row["input_tokens"] == 1000  # attempt 1 tokens kept
    assert db.run_cost(conn, "p") > 0


def test_call_json_non_retryable_first_error_no_retry(conn):
    chat = FakeChat([RateLimited("429"), Out(label="a")])
    with pytest.raises(LLMCallFailed):
        make(conn, chat).call_json(MSG, Out, agent="t", proposal_id="p")
    assert chat.calls == 1
    assert conn.execute("SELECT status FROM llm_calls").fetchone()["status"] == "failed"


class ToolChat(FakeChat):
    def invoke(self, messages):
        self.calls += 1
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_chat_with_tools_non_retryable_error(conn):
    chat = ToolChat([RateLimited("429")])
    with pytest.raises(LLMCallFailed) as ei:
        make(conn, chat).chat_with_tools(MSG, [], agent="t", proposal_id="p")
    assert isinstance(ei.value.last_error, RateLimited) and chat.calls == 1
    assert conn.execute("SELECT status FROM llm_calls").fetchone()["status"] == "failed"


def test_chat_with_tools_two_timeouts_fail(conn):
    chat = ToolChat([TimeoutError(), TimeoutError()])
    with pytest.raises(LLMCallFailed):
        make(conn, chat).chat_with_tools(MSG, [], agent="t", proposal_id="p")
    assert chat.calls == 2
    assert conn.execute("SELECT status FROM llm_calls").fetchone()["status"] == "failed"


def test_parse_failure_then_timeout_is_two_invocations(conn):
    chat = FakeChat(["bad", TimeoutError(), Out(label="never")])
    with pytest.raises(LLMCallFailed):
        make(conn, chat).call_json(MSG, Out, agent="t", proposal_id="p")
    assert chat.calls == 2


def test_cap_includes_in_flight_cost_of_first_attempt(conn):
    chat = FakeChat(["bad", Out(label="a")], tokens=(1_000_000, 0))  # attempt 1 costs ONE_M_INPUT_COST
    with pytest.raises(CostCapExceeded):
        make(conn, chat, cap=CAP_BELOW_ONE_CALL).call_json(MSG, Out, agent="t", proposal_id="p")
    assert chat.calls == 1
    row = conn.execute("SELECT * FROM llm_calls").fetchone()
    assert row["status"] == "cost_cap" and row["cost_usd"] == pytest.approx(ONE_M_INPUT_COST)
    assert db.run_cost(conn, "p") == pytest.approx(ONE_M_INPUT_COST)


def test_cache_key_differs_by_model_and_message(conn, tmp_path):
    chat = FakeChat([Out(label="a"), Out(label="b"), Out(label="c")])
    llm = make(conn, chat)
    llm.call_json(MSG, Out, agent="t", proposal_id=None)
    llm.call_json([HumanMessage(content="other")], Out, agent="t", proposal_id=None)
    assert chat.calls == 2  # different message -> miss
    llm_mid = make(conn, chat, tier="mid")
    llm_mid.call_json(MSG, Out, agent="t", proposal_id=None)
    assert chat.calls == 3  # different model -> miss


def test_request_timeout_comes_from_config(conn, monkeypatch, tmp_path):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    cfg = tmp_path / "llm.yml"
    cfg.write_text("tiers: {cheap: a, mid: b, judge: c}\ntimeout_seconds: 123\n")
    assert LLM("mid", conn, 1.0, config_path=cfg).chat.request_timeout == 123


def test_default_request_timeout_fits_long_generate_calls(conn, monkeypatch):
    # dq/gold generate calls have taken ~60s; the old 60s limit made them time out.
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    assert LLM("mid", conn, 1.0).chat.request_timeout == 180


def test_progress_lines_on_stderr_without_prompt_text(conn, capsys):
    llm = make(conn, FakeChat([TimeoutError(), Out(label="a")]))
    llm.call_json(MSG, Out, agent="dq", proposal_id="p")
    llm.call_json(MSG, Out, agent="dq", proposal_id="p")  # cache hit
    cap = capsys.readouterr()
    lines = cap.err.splitlines()
    assert lines[0] == f"[llm] dq call 1 ({llm.model}): waiting for model..."
    assert "timed out, retrying (2/2)" in lines[1]
    assert lines[2].startswith(f"[llm] dq call 1 ({llm.model}): ok in ")
    assert lines[3].startswith(f"[llm] dq call 2 ({llm.model}): cache_hit in ")
    assert cap.out == "" and "classify" not in cap.err

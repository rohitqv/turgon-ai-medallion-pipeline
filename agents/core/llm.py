"""Budgeted, cached, logged LLM client (OpenAI via langchain-openai)."""
from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
import time
from pathlib import Path
from typing import Callable, Literal, TypeVar

import httpx
import openai
import yaml
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage
from pydantic import BaseModel, ValidationError

from agents.core import state_db
from agents.core.render import prompt_hash

log = logging.getLogger(__name__)
T = TypeVar("T", bound=BaseModel)

DEFAULT_CONFIG = Path(__file__).resolve().parents[2] / "config" / "human" / "llm.yml"
DEFAULT_TIMEOUT_SECONDS = 180  # per HTTP request; used when llm.yml has no timeout_seconds


def _progress(msg: str) -> None:
    """One progress line on stderr per model call, so a long run never looks frozen.
    Metadata only (agent, model, timing, cost): never prompt or response text."""
    print(f"[llm] {msg}", file=sys.stderr, flush=True)


def cost_cap() -> float:
    """Per-run LLM budget in USD (`AGENT_COST_CAP_USD`, default 1.0)."""
    return float(os.environ.get("AGENT_COST_CAP_USD", "1.0"))
TIMEOUT_ERRORS = (openai.APITimeoutError, httpx.TimeoutException, TimeoutError)
MAX_ATTEMPTS = 2


class MissingApiKey(Exception):
    pass


class CostCapExceeded(Exception):
    pass


class LLMCallFailed(Exception):
    def __init__(self, message: str, last_error: BaseException | str | None = None):
        super().__init__(message)
        self.last_error = last_error


def load_llm_config(path: Path | None = None) -> dict:
    cfg = yaml.safe_load(Path(path or DEFAULT_CONFIG).read_text())
    tiers = cfg["tiers"]
    assert tiers["judge"] != tiers["mid"], "judge tier must differ from mid"
    assert tiers["judge"] != tiers["cheap"], "judge tier must differ from cheap"
    return cfg


def _messages_text(messages: list[BaseMessage]) -> str:
    return "\n".join(f"{m.type}:{m.content}" for m in messages)


def _usage(raw) -> tuple[int, int]:
    u = getattr(raw, "usage_metadata", None) or {}
    return int(u.get("input_tokens", 0) or 0), int(u.get("output_tokens", 0) or 0)


class LLM:
    """Budgeted LLM client.

    Cost cap: with a `proposal_id` the cap applies to that proposal's logged spend
    (`run_cost`); with `proposal_id=None` it applies to this LLM instance's running total.
    Cache key = sha256(rendered messages + model id + schema class name), so a different
    model, prompt or schema name misses the cache.
    """
    def __init__(self, tier: Literal["cheap", "mid", "judge"], conn, cost_cap_usd: float,
                 chat_factory: Callable[[str], BaseChatModel] | None = None,
                 config_path: Path | None = None):
        cfg = load_llm_config(config_path)
        self.tier = tier
        self.model = cfg["tiers"][tier]
        self.prices = cfg.get("prices_per_million", {})
        self.conn = conn
        self.cost_cap_usd = cost_cap_usd
        self._spent = 0.0  # running total used when no proposal_id is given
        self._calls = 0  # numbers the progress lines
        self._label: str | None = None  # progress label of the call in flight
        if chat_factory is None:
            if not os.environ.get("OPENAI_API_KEY"):
                raise MissingApiKey("OPENAI_API_KEY not set")
            from langchain_openai import ChatOpenAI
            timeout = float(cfg.get("timeout_seconds", DEFAULT_TIMEOUT_SECONDS))
            chat_factory = lambda model: ChatOpenAI(model=model, timeout=timeout)  # noqa: E731
        self.chat = chat_factory(self.model)

    @property
    def spent(self) -> float:
        """Running USD total of this instance's calls (what the cap checks when no proposal_id is given)."""
        return self._spent

    # -- helpers -------------------------------------------------------
    def _cost(self, in_tok: int, out_tok: int) -> float:
        p = self.prices.get(self.model)
        if p is None:
            log.warning("no price configured for model %s; cost recorded as 0", self.model)
            return 0.0
        return in_tok / 1e6 * p["input"] + out_tok / 1e6 * p["output"]

    def _check_cap(self, proposal_id: str | None, pending: float = 0.0) -> None:
        """`pending` = cost of earlier attempts of this call not yet logged."""
        base = state_db.run_cost(self.conn, proposal_id) if proposal_id else self._spent
        spent = base + pending
        if spent >= self.cost_cap_usd:
            raise CostCapExceeded(f"cost {spent:.4f} USD >= cap {self.cost_cap_usd:.4f} USD")

    def _start(self, agent: str) -> str:
        """Announce a call; returns its label for the matching end line."""
        self._calls += 1
        label = f"{agent} call {self._calls} ({self.model})"
        _progress(f"{label}: waiting for model...")
        return label

    def _log(self, *, agent, proposal_id, phash, messages, output, in_tok, out_tok, cost,
             started, status) -> None:
        if self._label is not None:
            _progress(f"{self._label}: {status} in {time.monotonic() - started:.1f}s, "
                      f"${cost:.4f}")
        self._spent += cost
        state_db.log_call(
            self.conn, agent=agent, proposal_id=proposal_id, model=self.model, prompt_hash=phash,
            input_json=json.dumps([{"type": m.type, "content": m.content} for m in messages]),
            output_json=output, input_tokens=in_tok, output_tokens=out_tok, cost_usd=cost,
            latency_ms=int((time.monotonic() - started) * 1000), status=status)

    # -- structured JSON -----------------------------------------------
    def call_json(self, messages: list[BaseMessage], schema: type[T], *, agent: str,
                  proposal_id: str | None) -> T:
        text = _messages_text(messages)
        phash = prompt_hash(text)
        key = hashlib.sha256(f"{text}\n{self.model}\n{schema.__name__}".encode()).hexdigest()
        started = time.monotonic()

        cached = state_db.cache_get(self.conn, key)
        if cached is not None:
            try:
                result = schema.model_validate(cached)
            except ValidationError:
                result = None  # stale cache entry for a changed schema: fall through to a call
            if result is not None:
                self._calls += 1
                self._label = f"{agent} call {self._calls} ({self.model})"
                self._log(agent=agent, proposal_id=proposal_id, phash=phash, messages=messages,
                          output=json.dumps(cached), in_tok=0, out_tok=0, cost=0.0,
                          started=started, status="cache_hit")
                return result

        runnable = self.chat.with_structured_output(
            schema, method="json_schema", strict=True, include_raw=True)
        self._label = self._start(agent)
        convo = list(messages)
        in_tok = out_tok = 0
        last_error: BaseException | str | None = None
        kind: str | None = None  # kind of the first failure; a retry is only for that kind
        for attempt in range(MAX_ATTEMPTS):
            try:
                self._check_cap(proposal_id, self._cost(in_tok, out_tok))
            except CostCapExceeded:
                self._finish_failed(agent, proposal_id, phash, messages, in_tok, out_tok,
                                    started, "cost_cap")
                raise
            try:
                out = runnable.invoke(convo)
            except TIMEOUT_ERRORS as e:
                last_error, kind = e, "timeout"
                if attempt + 1 < MAX_ATTEMPTS:
                    _progress(f"{self._label}: timed out, retrying ({attempt + 2}/{MAX_ATTEMPTS})...")
                continue
            except Exception as e:  # non-retryable API failure (rate limit, auth, ...)
                self._finish_failed(agent, proposal_id, phash, messages, in_tok, out_tok,
                                    started, "failed", str(e))
                raise LLMCallFailed(f"LLM call failed: {e}", e) from e
            raw = out.get("raw")
            i, o = _usage(raw)
            in_tok, out_tok = in_tok + i, out_tok + o
            parsed, err = out.get("parsed"), out.get("parsing_error")
            if parsed is not None and err is None:
                data = parsed.model_dump(mode="json") if isinstance(parsed, BaseModel) else parsed
                result = schema.model_validate(data)
                state_db.cache_put(self.conn, key, result.model_dump(mode="json"))
                self._log(agent=agent, proposal_id=proposal_id, phash=phash, messages=messages,
                          output=json.dumps(result.model_dump(mode="json")), in_tok=in_tok,
                          out_tok=out_tok, cost=self._cost(in_tok, out_tok), started=started,
                          status="ok")
                return result
            last_error, kind = err or ValueError("no parsed output"), "parse"
            broken = getattr(raw, "content", "") if raw is not None else ""
            convo = [*messages, AIMessage(content=str(broken)),
                     HumanMessage(content=f"Your previous output was invalid: {last_error}. "
                                          "Return corrected JSON matching the schema.")]
            if attempt == 0 and kind == "parse":
                _progress(f"{self._label}: invalid JSON, asking the model to fix it...")
                continue
            break
        self._finish_failed(agent, proposal_id, phash, messages, in_tok, out_tok, started,
                            "failed", str(last_error))
        raise LLMCallFailed(f"LLM call failed after {MAX_ATTEMPTS} attempts: {last_error}",
                            last_error)

    def _finish_failed(self, agent, proposal_id, phash, messages, in_tok, out_tok, started,
                       status, output: str | None = None) -> None:
        if status == "cost_cap" and not (in_tok or out_tok):
            return  # nothing was spent in this call; nothing to log
        self._log(agent=agent, proposal_id=proposal_id, phash=phash, messages=messages,
                  output=output, in_tok=in_tok, out_tok=out_tok,
                  cost=self._cost(in_tok, out_tok), started=started, status=status)

    # -- tool calling --------------------------------------------------
    def chat_with_tools(self, messages: list[BaseMessage], tools: list, *, agent: str,
                        proposal_id: str | None) -> AIMessage:
        phash = prompt_hash(_messages_text(messages))
        bound = self.chat.bind_tools(tools)
        started = time.monotonic()
        self._label = self._start(agent)
        last_error: BaseException | None = None
        for attempt in range(MAX_ATTEMPTS):
            self._check_cap(proposal_id)
            try:
                msg = bound.invoke(messages)
            except TIMEOUT_ERRORS as e:
                last_error = e
                if attempt + 1 < MAX_ATTEMPTS:
                    _progress(f"{self._label}: timed out, retrying ({attempt + 2}/{MAX_ATTEMPTS})...")
                continue
            except Exception as e:  # non-retryable API failure
                self._log(agent=agent, proposal_id=proposal_id, phash=phash, messages=messages,
                          output=str(e), in_tok=0, out_tok=0, cost=0.0, started=started,
                          status="failed")
                raise LLMCallFailed(f"LLM call failed: {e}", e) from e
            i, o = _usage(msg)
            self._log(agent=agent, proposal_id=proposal_id, phash=phash, messages=messages,
                      output=json.dumps({"content": msg.content, "tool_calls": msg.tool_calls},
                                        default=str),
                      in_tok=i, out_tok=o, cost=self._cost(i, o), started=started, status="ok")
            return msg
        self._log(agent=agent, proposal_id=proposal_id, phash=phash, messages=messages,
                  output=str(last_error), in_tok=0, out_tok=0, cost=0.0, started=started,
                  status="failed")
        raise LLMCallFailed(f"LLM call timed out {MAX_ATTEMPTS} times", last_error)

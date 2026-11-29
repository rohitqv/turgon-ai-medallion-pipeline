"""Scripted fake chat model for graph tests (no network)."""
from __future__ import annotations

from langchain_core.messages import AIMessage
from pydantic import BaseModel


def tool_call_msg(name: str = "test_rule", args: dict | None = None, call_id: str = "c1") -> AIMessage:
    return AIMessage(content="", tool_calls=[{"name": name, "args": args or {"x": "1"}, "id": call_id}])


class FakeChat:
    """`json` = structured outputs in order; `tools` = AIMessages for tool-mode calls.

    When `tools` runs out, tool-mode calls return a plain AIMessage (no tool calls), or repeat
    `repeat_tool_msg` forever if given.
    """

    def __init__(self, json: list[BaseModel] | None = None, tools: list[AIMessage] | None = None,
                 repeat_tool_msg: AIMessage | None = None):
        self.json, self.tools, self.repeat = list(json or []), list(tools or []), repeat_tool_msg
        self.json_seen: list[list] = []
        self.tool_seen: list[list] = []

    def with_structured_output(self, schema, **kw):
        chat = self

        class _S:
            def invoke(self, messages):
                chat.json_seen.append(list(messages))
                return {"raw": AIMessage(content="{}"), "parsed": chat.json.pop(0),
                        "parsing_error": None}
        return _S()

    def bind_tools(self, tools):
        chat = self

        class _T:
            def invoke(self, messages):
                chat.tool_seen.append(list(messages))
                if chat.tools:
                    return chat.tools.pop(0)
                return chat.repeat or AIMessage(content="done")
        return _T()

    @property
    def calls(self) -> int:
        return len(self.json_seen) + len(self.tool_seen)

"""Agent spec registry. Kept separate from agents.cli.approve so `python -m agents.cli.approve`
(run as __main__) and agent modules share one dict."""
from __future__ import annotations

from typing import Callable

from agents.core.graph import AgentSpec
from pipeline.common.settings import Settings

AGENT_SPECS: dict[str, Callable[[Settings], AgentSpec]] = {}


def register(name: str, factory: Callable[[Settings], AgentSpec]) -> None:
    AGENT_SPECS[name] = factory

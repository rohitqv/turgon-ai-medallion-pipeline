"""Errors shared by the evidence layer (SQL guard, masked-view access, dry runs, agent tools)."""
from __future__ import annotations


class ToolGuardError(Exception):
    """A tool call violated a code-enforced guardrail."""

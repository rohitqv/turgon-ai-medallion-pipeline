from __future__ import annotations

from typing import Literal

from pydantic import BaseModel


class Rule(BaseModel):
    id: str
    type: str
    columns: list[str] = []
    params: dict = {}
    action: Literal["fix", "nullify", "flag", "quarantine"]
    flag: str | None = None
    observed: int = 0
    why: str
    proposed_by: str
    approved_by: str | None = None

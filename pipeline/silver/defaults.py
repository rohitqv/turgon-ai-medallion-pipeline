"""Default rules per semantic type; an explicit rule on the same (type, column) replaces them."""

from __future__ import annotations

from typing import Callable

from pipeline.silver.contracts import ColumnSpec, Rule, SemanticType


def _rule(spec: ColumnSpec, rtype: str, action: str, params: dict | None = None, *, by_params: bool = False) -> Rule:
    kind = spec.semantic_type
    return Rule(
        id=f"default.{kind}.{spec.name}.{rtype}",
        type=rtype,
        columns=[] if by_params else [spec.name],
        params=params or {},
        action=action,
        why=f"engine default for {kind} column {spec.name}",
        proposed_by="engine_default",
    )


def _null_tokens(s: ColumnSpec) -> Rule:
    return _rule(s, "null_tokens", "nullify")


def _sanitize(s: ColumnSpec) -> Rule:
    return _rule(s, "text_sanitize", "fix")


def _sanitize_formula(s: ColumnSpec) -> Rule:
    return _rule(s, "text_sanitize", "fix", {"escape_formula": True})


def _key(s: ColumnSpec) -> Rule:
    return _rule(s, "key", "quarantine", {"column": s.name}, by_params=True)


DEFAULT_RULES_BY_SEMANTIC_TYPE: dict[SemanticType, list[Callable[[ColumnSpec], Rule]]] = {
    "timestamp": [
        _null_tokens,
        _sanitize,
        lambda s: _rule(s, "parse_timestamp", "nullify", {"formats": list(s.formats)}),
    ],
    "money": [_null_tokens, lambda s: _rule(s, "parse_money", "nullify")],
    "enum": [_null_tokens, _sanitize],
    "identifier": [_null_tokens, _key],
    "free_text": [_sanitize_formula],
    "duration_hours": [_null_tokens, lambda s: _rule(s, "parse_number", "nullify")],
    "person_name": [],
    "org_name": [],
    "location": [],
}


def rule_targets(rule: Rule) -> list[str]:
    """Columns a rule is 'about' for default-replacement purposes."""
    if rule.columns:
        return list(rule.columns)
    col = rule.params.get("column")
    return [col] if isinstance(col, str) else []

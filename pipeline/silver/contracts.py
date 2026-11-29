"""Schema contract + rule set models, YAML (de)serialization and pre-flight validation.

Everything here is pure (no Spark): a bad config fails before any DataFrame is built.
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, ValidationError

SemanticType = Literal[
    "identifier", "timestamp", "money", "duration_hours", "enum",
    "free_text", "person_name", "org_name", "location",
]

# Rule types that compute columns and cannot sensibly quarantine/nullify rows.
_FLAG_OR_FIX_ONLY = {"corroborate", "candidate_duplicates"}

# Params naming an input column (str) or several (list[str]). output_column/flag_column are produced, not read.
_REF_PARAMS = {
    "column", "key", "before", "after", "if_column", "then_column", "source_column",
    "reference_column", "key_column", "time_column", "columns", "keys", "order_by",
    "completeness_columns",
}


class ContractError(Exception):
    """Config is invalid; the message names the offending rule id / column."""


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ColumnSpec(_Strict):
    name: str
    aliases: list[str] = []
    type: Literal["string", "timestamp", "double", "int"]
    semantic_type: SemanticType
    formats: list[str] = []
    sensitivity: Literal["pii", "may_contain_pii", "financial", "none"] = "none"
    required: bool = True
    description: str = ""


class IncidentSpec(_Strict):
    reference_column: str
    tier_column: str
    confirmed_value: str = "confirmed"
    output_column: str = "incident_id"


class EnrichmentSpec(_Strict):
    seed: str
    source_column: str
    key_kind: Literal["normalized_hash", "template_hash"]
    seed_key: str
    columns: list[str]


class SchemaContract(_Strict):
    version: int
    source: str
    key: str
    columns: list[ColumnSpec]
    incidents: IncidentSpec | None = None
    enrichments: list[EnrichmentSpec] = []


class Rule(_Strict):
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


class RuleSet(_Strict):
    rules: list[Rule]


# --------------------------------------------------------------------------- io


def _read_yaml(path) -> dict:
    try:
        data = yaml.safe_load(Path(path).read_text())
    except (OSError, yaml.YAMLError) as e:
        raise ContractError(f"cannot read {path}: {e}") from e
    if not isinstance(data, dict):
        raise ContractError(f"{path}: expected a mapping at top level")
    return data


def load_contract(path) -> SchemaContract:
    data = _read_yaml(path)
    try:
        contract = SchemaContract.model_validate(data)
    except ValidationError as e:
        raise ContractError(f"{path}: invalid schema contract: {e}") from e
    seen: set[str] = set()
    for col in contract.columns:
        for n in [col.name, *col.aliases]:
            if n in seen:
                raise ContractError(f"duplicate column name/alias {n!r} (column {col.name!r})")
            seen.add(n)
    if contract.key not in {c.name for c in contract.columns}:
        raise ContractError(f"key {contract.key!r} is not a contract column")
    return contract


def _dump(model: BaseModel, path) -> None:
    data = model.model_dump(mode="json", exclude_none=True)
    Path(path).write_text(yaml.safe_dump(data, sort_keys=False, default_flow_style=False, allow_unicode=True))


def save_contract(contract: SchemaContract, path) -> None:
    _dump(contract, path)


def save_rules(ruleset: RuleSet, path) -> None:
    _dump(ruleset, path)


# --------------------------------------------------------------------------- rule validation


def _referenced(params: dict) -> list[str]:
    refs: list[str] = []
    for k, v in params.items():
        if k in _REF_PARAMS:
            refs += [v] if isinstance(v, str) else [x for x in v if isinstance(x, str)] if isinstance(v, list) else []
        elif k == "signals" and isinstance(v, list):
            refs += [s["column"] for s in v if isinstance(s, dict) and isinstance(s.get("column"), str)]
    return [r for r in refs if not r.startswith("_")]


def load_rules(path, contract: SchemaContract) -> RuleSet:
    from pipeline.silver.rule_types import RULE_TYPES  # local: rule_types imports Rule from this module

    data = _read_yaml(path)
    raw = data.get("rules")
    if not isinstance(raw, list):
        raise ContractError(f"{path}: expected a top-level `rules` list")
    unknown_top = set(data) - {"rules"}
    if unknown_top:
        raise ContractError(f"{path}: unknown top-level keys {sorted(unknown_top)}")

    known = {c.name for c in contract.columns}
    produced: set[str] = set()
    ids: set[str] = set()
    rules: list[Rule] = []
    for i, item in enumerate(raw):
        rid = item.get("id", f"#{i}") if isinstance(item, dict) else f"#{i}"
        try:
            rule = Rule.model_validate(item)
        except ValidationError as e:
            raise ContractError(f"rule {rid}: invalid rule: {e}") from e
        if rule.id in ids:
            raise ContractError(f"rule {rule.id}: duplicate rule id")
        ids.add(rule.id)
        rtype = RULE_TYPES.get(rule.type)
        if rtype is None:
            raise ContractError(f"rule {rule.id}: unknown rule type {rule.type!r}")
        try:
            rtype.params_model.model_validate(rule.params)
        except ValidationError as e:
            raise ContractError(f"rule {rule.id}: bad params for {rule.type}: {e}") from e
        if rule.type in _FLAG_OR_FIX_ONLY and rule.action not in ("flag", "fix"):
            raise ContractError(f"rule {rule.id}: type {rule.type} only supports action flag or fix, got {rule.action}")

        refs = list(rule.columns) + _referenced(rule.params)
        for col in refs:
            if col not in known and col not in produced:
                where = "not a contract column" if col not in _all_outputs(raw) else "used before the rule producing it"
                raise ContractError(f"rule {rule.id}: column {col!r} is {where}")
        for key in ("output_column", "flag_column"):
            if isinstance(rule.params.get(key), str):
                produced.add(rule.params[key])
        produced.update(f"{c}_flag" for c in refs)
        rules.append(rule)

    available = known | produced
    checks = []
    if contract.incidents:
        checks += [("incidents.reference_column", contract.incidents.reference_column),
                   ("incidents.tier_column", contract.incidents.tier_column)]
    checks += [(f"enrichments[{i}].source_column", e.source_column) for i, e in enumerate(contract.enrichments)]
    for label, col in checks:
        if col not in available:
            raise ContractError(f"{label}: column {col!r} is neither a contract column nor rule-produced")
    return RuleSet(rules=rules)


def _all_outputs(raw: list) -> set[str]:
    out: set[str] = set()
    for item in raw:
        p = item.get("params") if isinstance(item, dict) else None
        if isinstance(p, dict):
            out.update(p[k] for k in ("output_column", "flag_column") if isinstance(p.get(k), str))
    return out

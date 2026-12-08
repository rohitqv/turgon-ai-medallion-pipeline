"""Schema contract + rule set models, YAML (de)serialization and pre-flight validation.

Everything here is pure (no Spark): a bad config fails before any DataFrame is built.
"""

from __future__ import annotations

import re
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


# Per-column rule types: (min, max) number of rule.columns. Others take columns from params.
_COLUMN_COUNTS = {
    **{t: (1, None) for t in ("null_tokens", "text_sanitize", "parse_timestamp", "parse_money", "parse_number", "range", "pattern")},
    "enum_map": (1, 1),
}


def _flag_targets(rule: "Rule") -> list[str]:
    """Columns whose `<col>_flag` this rule type actually writes (mirrors rule_types*.py)."""
    p = rule.params
    if rule.type in _COLUMN_COUNTS:
        return list(rule.columns)
    if rule.type == "test_record":
        base = rule.columns[0] if rule.columns else (p.get("columns") or [None])[0]
        return [base] if base else []
    if rule.type == "key":
        return [p["column"]]
    if rule.type == "dedup":
        return [p["key"]]
    if rule.type == "reference_extract":
        return [p["source_column"]]
    return []  # field_order / conditional_presence / corroborate / candidate_duplicates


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


WIRING_KEYS = ("enrichments", "incidents")


def _merge_wiring(data: dict, path, wiring_path) -> dict:
    """Take `enrichments`/`incidents` from the wiring file when it exists. The contract file may then
    not carry them itself; without a wiring file, wiring inline in the contract is still accepted."""
    if wiring_path is None or not Path(wiring_path).exists():
        return data
    wiring = _read_yaml(wiring_path)
    unknown = set(wiring) - set(WIRING_KEYS)
    if unknown:
        raise ContractError(f"{wiring_path}: unknown top-level keys {sorted(unknown)}; allowed: {list(WIRING_KEYS)}")
    inline = [k for k in WIRING_KEYS if data.get(k)]
    if inline:
        raise ContractError(f"{path}: {inline} must not be set here; wiring belongs in {wiring_path}")
    return {**{k: v for k, v in data.items() if k not in WIRING_KEYS}, **wiring}


def load_wiring(wiring_path) -> tuple[list[EnrichmentSpec], IncidentSpec | None]:
    """The (enrichments, incidents) declared in the wiring file."""
    data = _merge_wiring({}, wiring_path, wiring_path)
    try:
        enrichments = [EnrichmentSpec.model_validate(e) for e in data.get("enrichments") or []]
        incidents = IncidentSpec.model_validate(data["incidents"]) if data.get("incidents") else None
    except ValidationError as e:
        raise ContractError(f"{wiring_path}: invalid wiring: {e}") from e
    return enrichments, incidents


def load_contract(path, wiring_path=None) -> SchemaContract:
    """The schema contract at `path`, with the human-owned wiring of `wiring_path` merged in."""
    data = _merge_wiring(_read_yaml(path), path, wiring_path)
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
    _check_output_names(contract)
    return contract


def _enrichment_outputs(contract: SchemaContract) -> set[str]:
    return {c for e in contract.enrichments for c in e.columns}


def _check_output_names(contract: SchemaContract) -> None:
    names = {c.name for c in contract.columns}
    for c in sorted(_enrichment_outputs(contract) & names):
        raise ContractError(f"enrichment output column {c!r} collides with a contract column")
    if contract.incidents:
        out = contract.incidents.output_column
        if out in names or out in _enrichment_outputs(contract):
            raise ContractError(f"incidents.output_column {out!r} collides with a contract/enrichment column")


def _dump(model: BaseModel, path) -> None:
    data = model.model_dump(mode="json", exclude_none=True)
    Path(path).write_text(yaml.safe_dump(data, sort_keys=False, default_flow_style=False, allow_unicode=True))


def save_contract(contract: SchemaContract, path, *, include_wiring: bool = True) -> None:
    """Write the contract; with include_wiring=False the human-owned wiring is left out (it lives
    in its own file)."""
    if include_wiring:
        _dump(contract, path)
        return
    data = contract.model_dump(mode="json", exclude_none=True, exclude=set(WIRING_KEYS))
    Path(path).write_text(yaml.safe_dump(data, sort_keys=False, default_flow_style=False, allow_unicode=True))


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


def validate_rule(
    rule: Rule,
    contract: SchemaContract | None,
    available_columns: set[str],
    later_outputs: set[str] = frozenset(),
) -> None:
    """Validate one rule in isolation: known type, params, action, column counts, column references.

    `available_columns` is what the rule may read (load_rules passes contract + enrichment +
    earlier rule outputs; agent tools pass the live view's columns). `later_outputs` only sharpens
    the error for a column that a later rule produces. `contract` is reserved for contract-level
    checks and may be None. Raises ContractError naming the rule id.
    """
    from pipeline.silver.rule_types import RULE_TYPES  # local: rule_types imports Rule from this module

    rtype = RULE_TYPES.get(rule.type)
    if rtype is None:
        raise ContractError(f"rule {rule.id}: unknown rule type {rule.type!r}")
    try:
        rtype.params_model.model_validate(rule.params)
    except ValidationError as e:
        raise ContractError(f"rule {rule.id}: bad params for {rule.type}: {e}") from e
    if rule.type in _FLAG_OR_FIX_ONLY and rule.action not in ("flag", "fix"):
        raise ContractError(f"rule {rule.id}: type {rule.type} only supports action flag or fix, got {rule.action}")

    lo, hi = _COLUMN_COUNTS.get(rule.type, (0, None))
    if len(rule.columns) < lo or (hi is not None and len(rule.columns) > hi):
        want = f"exactly {lo}" if lo == hi else f"at least {lo}"
        raise ContractError(f"rule {rule.id}: type {rule.type} needs {want} column(s) in `columns`, got {len(rule.columns)}")

    for col in list(rule.columns) + _referenced(rule.params):
        if col not in available_columns:
            where = "not a contract column" if col not in later_outputs else "used before the rule producing it"
            raise ContractError(f"rule {rule.id}: column {col!r} is {where}")


def _rule_items(path) -> list:
    data = _read_yaml(path)
    raw = data.get("rules")
    if not isinstance(raw, list):
        raise ContractError(f"{path}: expected a top-level `rules` list")
    unknown_top = set(data) - {"rules"}
    if unknown_top:
        raise ContractError(f"{path}: unknown top-level keys {sorted(unknown_top)}")
    return raw


def load_manual_rules(path) -> list[Rule]:
    """The hand-written rules at `path` (parsed, not validated against a contract); [] when absent."""
    if path is None or not Path(path).exists():
        return []
    out = []
    for i, item in enumerate(_rule_items(path)):
        try:
            out.append(Rule.model_validate(item))
        except ValidationError as e:
            rid = item.get("id", f"#{i}") if isinstance(item, dict) else f"#{i}"
            raise ContractError(f"{path}: rule {rid}: invalid rule: {e}") from e
    return out


def load_rules(path, contract: SchemaContract, manual_path=None) -> RuleSet:
    """Rules of `path` (approved agent rules), then those of `manual_path` (hand-written, optional:
    skipped when absent), validated as one ordered set: manual rules run after the agent rules."""
    raw = _rule_items(path)
    manual = _rule_items(manual_path) if manual_path is not None and Path(manual_path).exists() else []
    origin = {item.get("id"): path for item in raw if isinstance(item, dict)}
    for item in manual:
        rid = item.get("id") if isinstance(item, dict) else None
        if rid in origin:
            raise ContractError(f"rule {rid}: defined in both {origin[rid]} and {manual_path}")
    raw = raw + manual

    _check_output_names(contract)
    # R14: enrichments are joined before rules; incidents resolve after all rules (output_column unavailable to rules)
    known = {c.name for c in contract.columns} | _enrichment_outputs(contract)
    produced: set[str] = set()
    later = _all_outputs(raw)
    sanitized: dict[str, str] = {}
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
        san = re.sub(r"\W", "_", rule.id)
        if san in sanitized:
            raise ContractError(f"rule {rule.id}: id collides with rule {sanitized[san]} after sanitization ({san})")
        sanitized[san] = rule.id
        validate_rule(rule, contract, known | produced, later_outputs=later)
        for key in ("output_column", "flag_column"):
            if isinstance(rule.params.get(key), str):
                produced.add(rule.params[key])
        try:
            produced.update(f"{c}_flag" for c in _flag_targets(rule))
        except KeyError as e:
            raise ContractError(f"rule {rule.id}: missing param {e}") from e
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

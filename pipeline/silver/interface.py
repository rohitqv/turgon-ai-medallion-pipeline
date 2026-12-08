"""Gold's required silver interface: the consumer-driven contract between silver and gold.

`pipeline/gold_dbt/models/sources.yml` declares, on the silver source table (named like `contract.source`), every
column the gold models read, with the provider responsible for it (`meta.provided_by`) and, for contract columns, a `data_type`. This module
loads that declaration and checks a contract + rule set against it statically (no Spark), so schema
and dq proposals, the pipeline preflight and CI all fail on the same rule before dbt would.

Error strings carry column, provider and type names only, never data values (agents feed them back
to the LLM).
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Literal, get_args

import yaml

from pipeline.silver.contracts import ContractError, Rule, SchemaContract, _flag_targets

Provider = Literal["contract", "rules", "enrichment", "incidents", "engine"]
ALL_PROVIDERS: frozenset[str] = frozenset(get_args(Provider))
# Lineage the silver engine always writes (pipeline/silver/engine.py, final select).
ENGINE_COLUMNS: frozenset[str] = frozenset({"_rules_applied", "_bronze_row_hash", "_source_file", "_source_row", "_run_id"})
ENRICHMENT_STATUS = "enrichment_status"
_DATA_TYPES = {"string", "timestamp", "double", "int"}
_WIDENS = {("double", "int")}  # (required, actual) pairs that are compatible

_HINTS = {
    "contract": "not a contract column",
    "rules": "no rule produces it",
    "enrichment": "human-owned wiring — add `enrichments` to config/agent/silver_schema.yml",
    "incidents": "human-owned wiring — add `incidents` to config/agent/silver_schema.yml",
    "engine": "not produced by the silver engine",
}


@dataclass(frozen=True)
class RequiredColumn:
    name: str
    provided_by: Provider
    data_type: str | None
    description: str
    # canonical value set gold relies on; guaranteed by an in-place enum_map rule (provider: rules)
    accepted_values: tuple[str, ...] = ()


def interface_path(settings) -> Path:
    return Path(settings.dbt_dir) / "models" / "sources.yml"


def load_gold_interface(path: Path, table: str) -> list[RequiredColumn]:
    """Required columns of source `silver.<table>` (`table` is the contract's `source`)."""
    try:
        data = yaml.safe_load(Path(path).read_text())
    except (OSError, yaml.YAMLError) as e:
        raise ContractError(f"cannot read gold interface {path}: {e}") from e
    sources = data.get("sources") if isinstance(data, dict) else None
    silver = next((s for s in sources or [] if isinstance(s, dict) and s.get("name") == "silver"), None)
    table = next((t for t in (silver or {}).get("tables") or [] if isinstance(t, dict) and t.get("name") == table), None)
    if table is None:
        raise ContractError(f"{path}: no `silver.{table}` source table declared")
    out: list[RequiredColumn] = []
    seen: set[str] = set()
    for i, col in enumerate(table.get("columns") or []):
        name = col.get("name") if isinstance(col, dict) else None
        if not isinstance(name, str) or not name:
            raise ContractError(f"{path}: silver.{table} column #{i} has no name")
        if name in seen:
            raise ContractError(f"{path}: silver.{table} column {name!r} declared twice")
        seen.add(name)
        provider = (col.get("meta") or {}).get("provided_by")
        if provider not in ALL_PROVIDERS:
            raise ContractError(f"{path}: column {name!r}: meta.provided_by must be one of "
                                f"{sorted(ALL_PROVIDERS)}, got {provider!r}")
        data_type = col.get("data_type")
        if data_type is not None and data_type not in _DATA_TYPES:
            raise ContractError(f"{path}: column {name!r}: data_type must be one of {sorted(_DATA_TYPES)}, got {data_type!r}")
        accepted = (col.get("meta") or {}).get("accepted_values") or []
        if not isinstance(accepted, list) or not all(isinstance(v, str) and v for v in accepted):
            raise ContractError(f"{path}: column {name!r}: meta.accepted_values must be a list of strings")
        out.append(RequiredColumn(name, provider, data_type, str(col.get("description") or ""), tuple(accepted)))
    return out


def provided_columns(contract: SchemaContract, rules: list[Rule]) -> dict[str, Provider]:
    """Every silver column the contract + rules + engine produce, and who provides it."""
    out: dict[str, Provider] = {c: "engine" for c in ENGINE_COLUMNS}
    for r in rules:
        for key in ("output_column", "flag_column"):
            if isinstance(r.params.get(key), str):
                out[r.params[key]] = "rules"
        try:
            out.update({f"{c}_flag": "rules" for c in _flag_targets(r)})
        except KeyError:  # malformed params: load_rules reports it; nothing produced here
            pass
    if contract.incidents:
        out[contract.incidents.output_column] = "incidents"
    for e in contract.enrichments:
        out.update({c: "enrichment" for c in e.columns})
    if contract.enrichments:
        out[ENRICHMENT_STATUS] = "enrichment"
    out.update({c.name: "contract" for c in contract.columns})
    return out


def _value_errors(r: RequiredColumn, rules: list[Rule]) -> list[str]:
    """An in-place enum_map (fix/nullify, no output_column) can only emit its mapping's values or its
    `unknown` fallback, so canonical values are guaranteed iff all of those are accepted."""
    from pipeline.silver.rule_types import EnumMapParams  # local: rule_types imports contracts
    want = ", ".join(r.accepted_values)
    maps = [x for x in rules if x.type == "enum_map" and x.columns == [r.name]
            and x.action in ("fix", "nullify") and not x.params.get("output_column")]
    if not maps:
        return [f"gold needs silver column {r.name!r} with values in [{want}] (provided by rules): "
                "no in-place enum_map rule normalizes it"]
    errs: list[str] = []
    for x in maps:
        p = EnumMapParams.model_validate(x.params)
        if p.seed is not None:
            errs.append(f"rule {x.id}: normalizes {r.name!r} from seed {p.seed!r}; gold's accepted values "
                        f"[{want}] can only be verified with an inline `mapping`")
        produced = list((p.mapping or {}).values()) + [p.unknown]
        errs += [f"rule {x.id} maps {r.name!r} to {v!r}, not one of gold's accepted values [{want}]"
                 for v in dict.fromkeys(produced) if v not in r.accepted_values]
    return errs


def interface_errors(required: list[RequiredColumn], contract: SchemaContract, rules: list[Rule],
                     owners: Iterable[str]) -> list[str]:
    """Missing or mistyped required columns whose provider is in `owners`, plus (when `rules` is an
    owner) columns whose accepted values no rule guarantees; sorted by column name."""
    owners = set(owners)
    have = provided_columns(contract, rules)
    types = {c.name: c.type for c in contract.columns}
    errs: list[tuple[str, str]] = []
    for r in required:
        if r.accepted_values and "rules" in owners:
            errs += [(r.name, e) for e in _value_errors(r, rules)]
        if r.provided_by not in owners:
            continue
        if r.name not in have:
            errs.append((r.name, f"gold needs silver column {r.name!r} (provided by {r.provided_by}): {_HINTS[r.provided_by]}"))
            continue
        actual = types.get(r.name)
        if r.provided_by == "contract" and r.data_type and actual and actual != r.data_type \
                and (r.data_type, actual) not in _WIDENS:
            errs.append((r.name, f"gold needs silver column {r.name!r} as {r.data_type}, contract declares {actual}"))
    return [e for _, e in sorted(errs)]


def describe_interface(required: list[RequiredColumn], owners: Iterable[str]) -> str:
    """Prompt text: one line per required column whose provider is in `owners`."""
    owners = set(owners)
    lines = []
    for r in required:
        if r.accepted_values and "rules" in owners:
            lines.append(f"- {r.name} (values: {', '.join(r.accepted_values)}): normalize in place with an enum_map "
                         "rule (action fix, no output_column, inline mapping; unmapped values become `unknown`)")
        if r.provided_by not in owners:
            continue
        kind = f"{r.data_type}, provided by {r.provided_by}" if r.data_type else f"provided by {r.provided_by}"
        lines.append(f"- {r.name} ({kind}):" + (f" {r.description}" if r.description else ""))
    return "\n".join(lines)

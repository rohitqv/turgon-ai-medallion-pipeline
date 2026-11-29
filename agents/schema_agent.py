"""Schema agent: proposes `config/silver_schema.yml` from the masked bronze profile.

Two modes share one graph spec; `AgentSpec.prompt` picks the generate prompt
(`generate.md` for "initial", `drift.md` for "drift"). Validation is code, not the LLM: parse
rates come from `agents.tools.cast_stats` (the function behind the `test_cast` tool).
Spark is created lazily, so building the spec (and approving a proposal) never starts Spark.
"""
from __future__ import annotations

import dataclasses
import json
import re
from typing import Literal, get_args

import yaml
from pydantic import BaseModel

from agents.graph import AgentSpec
from agents.profiler import VIEW, masked_bronze, profile, resolve_pii
from agents.registry import register
from agents.tools import ToolGuardError, cast_stats, make_tools
from pipeline.settings import Settings
from pipeline.silver.contracts import ColumnSpec, SchemaContract, SemanticType, load_contract, save_contract
from pipeline.silver.drift import DriftReport
from pipeline.spark import get_spark

BRONZE_TABLE = "bronze.tickets"
CONTRACT_FILE = "silver_schema.yml"
SOURCE = "tickets"
MIN_PARSE_RATE = 0.80
_DM = re.compile(r"(?<![A-Za-z])(dd|MM|d|M)(?![A-Za-z])")
_SWAP = {"dd": "MM", "MM": "dd", "d": "M", "M": "d"}


class ColumnEvidence(BaseModel):
    column: str
    chosen_type: str
    parse_rate: float | None = None
    formats: list[str] = []
    reasoning: str


class SchemaProposal(BaseModel):
    contract: SchemaContract
    evidence: list[ColumnEvidence]


class _LazySpark:
    """Stands in for a SparkSession; the real one is created on first attribute access."""

    def __init__(self, settings: Settings):
        self._settings, self._session = settings, None

    def __getattr__(self, name):
        if self._session is None:
            self._session = get_spark(self._settings, "schema_agent")
        return getattr(self._session, name)


def swap_day_month(fmt: str) -> str | None:
    """The format with dd and MM exchanged, or None if `fmt` is not a slash format."""
    if "/" not in fmt:
        return None
    return _DM.sub(lambda m: _SWAP[m.group(1)], fmt)


def _source_column(c: ColumnSpec, bronze_cols: set[str]) -> str | None:
    return next((n for n in [c.name, *c.aliases] if n in bronze_cols), None)


def _check_parse(df, c: ColumnSpec, src: str) -> list[str]:
    errs: list[str] = []
    try:
        if c.semantic_type == "money":
            rate = cast_stats(df, src, "double", ["money"]).rate
        else:
            rate = cast_stats(df, src, "timestamp", c.formats).rate
            for fmt in c.formats:
                swapped = swap_day_month(fmt)
                if swapped and swapped != fmt:
                    alt = cast_stats(df, src, "timestamp", [fmt]).rate, cast_stats(df, src, "timestamp", [swapped]).rate
                    if alt[1] > alt[0]:
                        errs.append(f"column {c.name}: day/month order of {fmt!r} looks wrong: swapped "
                                    f"{swapped!r} parses {alt[1]} vs {alt[0]}")
    except ToolGuardError as e:
        return [f"column {c.name}: cannot test cast: {e}"]
    if rate < MIN_PARSE_RATE:
        errs.insert(0, f"column {c.name}: parse rate {rate} < {MIN_PARSE_RATE} for formats {c.formats}")
    return errs


def validate_proposal(spark, proposal: SchemaProposal, mode: str, current: SchemaContract | None) -> list[str]:
    """All checks are code. Semantic types are enforced by the pydantic model (Literal set)."""
    c = proposal.contract
    errs: list[str] = []
    if c.source != SOURCE:
        errs.append(f"source must be {SOURCE!r}, got {c.source!r}")
    names = [n for col in c.columns for n in [col.name, *col.aliases]]
    errs += [f"duplicate column name/alias {n!r}" for n in sorted({n for n in names if names.count(n) > 1})]
    if c.key not in {col.name for col in c.columns}:
        errs.append(f"key {c.key!r} is not a contract column")
    if mode == "drift" and current is not None:
        if c.version != current.version + 1:
            errs.append(f"version must be {current.version + 1} (current {current.version}), got {c.version}")
        kept = {col.name for col in c.columns}
        errs += [f"existing column {col.name!r} was dropped" for col in current.columns if col.name not in kept]

    df = spark.table(VIEW)
    bronze_cols = {n for n in df.columns if not n.startswith("_")}
    errs += [f"bronze column {b!r} is not covered by any contract column or alias"
             for b in sorted(bronze_cols - set(names))]
    for col in c.columns:
        src = _source_column(col, bronze_cols)
        if src is None:
            # drift mode: new/renamed columns come from candidate files not yet in bronze
            if mode == "initial":
                errs.append(f"contract column {col.name!r} (or its aliases) not found in bronze")
            continue
        if col.semantic_type in ("timestamp", "money"):
            errs += _check_parse(df, col, src)
    return errs


def _context(settings: Settings, mode: str, drift: DriftReport | None) -> dict[str, str]:
    spark = get_spark(settings, "schema_agent")
    cfg = settings.config_dir / CONTRACT_FILE
    pii, free = resolve_pii(cfg, None)
    masked_bronze(spark, pii, BRONZE_TABLE, text_columns=free)
    ctx = {
        "profile": profile(spark).model_dump_json(indent=2),
        "semantic_types": ", ".join(get_args(SemanticType)),
        "output_schema": json.dumps(SchemaProposal.model_json_schema(), indent=2),
    }
    if mode == "drift":
        ctx["current_contract"] = yaml.safe_dump(load_contract(cfg).model_dump(mode="json", exclude_none=True),
                                                 sort_keys=False)
        ctx["drift_report"] = json.dumps(dataclasses.asdict(drift), indent=2)
    return ctx


def schema_spec(settings: Settings, mode: Literal["initial", "drift"] = "initial",
                drift: DriftReport | None = None) -> AgentSpec:
    if mode == "drift" and drift is None:
        raise ValueError("drift mode needs a DriftReport")
    path = settings.config_dir / CONTRACT_FILE

    def validate(p: SchemaProposal) -> list[str]:
        current = load_contract(path) if mode == "drift" else None
        return validate_proposal(_LazySpark(settings), p, mode, current)

    def promote(p: SchemaProposal):
        path.parent.mkdir(parents=True, exist_ok=True)
        save_contract(p.contract, path)
        return [path]

    return AgentSpec(
        name="schema",
        output_model=SchemaProposal,
        tools=make_tools(_LazySpark(settings), None, names=["profile_column", "test_cast"]),
        build_context=lambda: _context(settings, mode, drift),
        validate=validate,
        render_artifact=lambda p: ("yml", yaml.safe_dump(p.contract.model_dump(mode="json", exclude_none=True),
                                                         sort_keys=False)),
        promote=promote,
        prompt="generate" if mode == "initial" else "drift",
    )


register("schema", lambda settings: schema_spec(settings, "initial"))

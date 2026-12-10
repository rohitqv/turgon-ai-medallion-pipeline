"""Schema agent: proposes `config/agent/silver_schema.yml` from the masked bronze profile.

Two modes share one graph spec; `AgentSpec.prompt` picks the generate prompt
(`generate.md` for "initial", `drift.md` for "drift"). Validation is code, not the LLM: parse
rates come from `agents.evidence.dry_run.cast_stats` (the function behind the `test_cast` tool).
Spark is created lazily, so building the spec (and approving a proposal) never starts Spark.
"""
from __future__ import annotations

import dataclasses
import json
import re
from pathlib import Path
from typing import Literal, get_args

import yaml
from pydantic import BaseModel
from pyspark.sql.types import StringType, StructField, StructType

from agents.core.graph import AgentSpec
from agents.evidence.dry_run import cast_stats
from agents.evidence.errors import ToolGuardError
from agents.evidence.profiler import bronze_view, masked_bronze, profile, resolve_pii
from agents.core.registry import register
from agents.evidence.tools import make_tools
import pipeline.bronze.ingest as bronze
from pipeline.common.settings import Settings
from pipeline.silver.contracts import (ColumnSpec, SchemaContract, SemanticType, load_contract, load_wiring,
                                      save_contract)
from pipeline.silver.interface import RequiredColumn, describe_interface, interface_errors, interface_path, load_gold_interface
from pipeline.silver.drift import DriftReport, check_drift
from pipeline.common.spark import LazySpark

BRONZE_TABLE = "bronze.tickets"
SOURCE = "tickets"
WIRING_OWNERS = ("enrichment", "incidents")  # gold-interface providers wired by humans, not by this agent
CANDIDATE_VIEW = "bronze_candidate"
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


def with_wiring(proposed: SchemaContract, current: SchemaContract | None) -> SchemaContract:
    """`proposed` with the human-owned pipeline wiring (`enrichments`, `incidents`) of `current`.
    The LLM's own wiring is never kept: it cannot see the seeds or the incident design."""
    return proposed.model_copy(update={"enrichments": list(current.enrichments) if current else [],
                                       "incidents": current.incidents if current else None})


def unknown_headers(candidate: Path, contract: SchemaContract) -> set[str]:
    """Candidate headers matching no contract name/alias (case-insensitive): masked until a human classifies them."""
    known = {n.lower() for c in contract.columns for n in [c.name, *c.aliases]}
    return {h for h in bronze.header(candidate) if h.lower() not in known}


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


def validate_proposal(spark, proposal: SchemaProposal, mode: str, current: SchemaContract | None,
                      candidate: Path | None = None, required: list[RequiredColumn] | None = None) -> list[str]:
    """All checks are code. Semantic types are enforced by the pydantic model (Literal set).
    `required` (gold's silver interface) adds the checks for columns the contract must provide."""
    c = proposal.contract
    errs: list[str] = []
    if required is not None:
        errs += interface_errors(required, c, [], {"contract"})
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
        if candidate is not None:  # drift resolved: re-check the candidate header against the PROPOSED contract
            empty = spark.createDataFrame([], StructType([StructField(h, StringType()) for h in bronze.header(candidate)]))
            errs += [f"drift not resolved: required column {m!r} is still missing from the candidate file"
                     for m in check_drift(spark, empty, c, None).missing]

    df = bronze_view(spark)  # fail closed unless the masked temp view is registered
    bronze_cols = {n for n in df.columns if not n.startswith("_")}
    errs += [f"bronze column {b!r} is not covered by any contract column or alias"
             for b in sorted(bronze_cols - set(names))]
    # Columns unknown to the current contract are tokenized in the view the LLM sees; the code
    # validator checks their parse rate on the unmasked candidate instead (never shown to an LLM).
    unknown = unknown_headers(candidate, current) if mode == "drift" and current is not None else set()
    raw_df = None
    for col in c.columns:
        src = _source_column(col, bronze_cols)
        if src is None:
            if mode == "drift" and not col.required:  # optional columns may be absent; check_drift enforces required
                continue
            errs.append(f"contract column {col.name!r} (or its aliases) not found in the profiled data")
            continue
        if col.semantic_type in ("timestamp", "money"):
            check_df = df
            if src in unknown:
                raw_df = raw_df if raw_df is not None else bronze.read_strings(spark, candidate)
                check_df = raw_df
            errs += _check_parse(check_df, col, src)
    return errs


def _context(settings: Settings, mode: str, drift: DriftReport | None, candidate: Path | None) -> dict[str, str]:
    spark = LazySpark(settings, "schema_agent")
    cfg = settings.contract_path
    pii, free = resolve_pii(cfg, None)
    source = BRONZE_TABLE
    if mode == "drift":  # profile the drifted candidate file, read like bronze but never ingested
        bronze.read_strings(spark, candidate).createOrReplaceTempView(CANDIDATE_VIEW)
        source = CANDIDATE_VIEW
        # fail closed: columns the contract does not know yet are tokenized (counts only) until classified
        pii = [*pii, *sorted(unknown_headers(candidate, load_contract(cfg, settings.wiring_path)))]
    try:
        masked_bronze(spark, pii, source, text_columns=free)
    except ValueError as e:
        if mode != "drift":
            raise
        raise ValueError(
            f"candidate lacks a PII column ({e}): if it was renamed, add the new header as an alias of that "
            f"column in config/agent/silver_schema.yml first; if it was removed, mark it required: false") from e
    finally:
        if mode == "drift":  # the raw, unmasked candidate view must not outlive the masked view built from it
            spark.catalog.dropTempView(CANDIDATE_VIEW)
    ctx = {
        "profile": profile(spark).model_dump_json(indent=2),
        "semantic_types": ", ".join(get_args(SemanticType)),
        "output_schema": json.dumps(SchemaProposal.model_json_schema(), indent=2),
        "gold_interface": describe_interface(load_gold_interface(interface_path(settings), SOURCE), {"contract"}),
    }
    if mode == "drift":
        ctx["current_contract"] = yaml.safe_dump(load_contract(cfg, settings.wiring_path).model_dump(mode="json", exclude_none=True),
                                                 sort_keys=False)
        ctx["drift_report"] = json.dumps({**dataclasses.asdict(drift), "candidate_file": str(candidate)}, indent=2)
    return ctx


def schema_spec(settings: Settings, mode: Literal["initial", "drift"] = "initial",
                drift: DriftReport | None = None, candidate: Path | None = None) -> AgentSpec:
    if mode == "drift" and (drift is None or candidate is None):
        raise ValueError("drift mode needs both a DriftReport and the candidate file path")
    candidate = Path(candidate) if candidate is not None else None
    path = settings.contract_path
    spark = LazySpark(settings, "schema_agent")

    wiring = settings.wiring_path

    def _current() -> SchemaContract | None:
        return load_contract(path, wiring) if path.exists() else None

    def merged(p: SchemaProposal) -> SchemaProposal:
        """The proposal with the human-owned wiring: from the wiring file when it exists, else (older
        layout) from the current contract file. This is what validation and the review see."""
        if wiring.exists():
            enrichments, incidents = load_wiring(wiring)
            return p.model_copy(update={"contract": p.contract.model_copy(
                update={"enrichments": enrichments, "incidents": incidents})})
        return p.model_copy(update={"contract": with_wiring(p.contract, _current())})

    def validate(p: SchemaProposal) -> list[str]:
        current = load_contract(path, wiring) if mode == "drift" else None
        return validate_proposal(spark, merged(p), mode, current, candidate,
                                 required=load_gold_interface(interface_path(settings), SOURCE))

    def promote(p: SchemaProposal):
        contract = merged(p).contract
        path.parent.mkdir(parents=True, exist_ok=True)
        # the wiring stays in its own human-owned file; only the older layout keeps it inline
        save_contract(contract, path, include_wiring=not wiring.exists())
        return [path]

    def warnings(p: SchemaProposal) -> list[str]:
        """Gold columns only the human-owned wiring can provide, which the merged contract lacks."""
        required = load_gold_interface(interface_path(settings), SOURCE)
        return [f"{e}; the dq agent cannot pass until it is added"
                for e in interface_errors(required, merged(p).contract, [], WIRING_OWNERS)]

    def render(p: SchemaProposal) -> tuple[str, str]:
        head = f"# mode: {mode}\n" + (f"# candidate: {candidate}\n" if candidate else "")
        return "yml", head + yaml.safe_dump(merged(p).contract.model_dump(mode="json", exclude_none=True), sort_keys=False)

    return AgentSpec(
        name="schema",
        output_model=SchemaProposal,
        tools=make_tools(spark, None, names=["profile_column", "test_cast"]),
        build_context=lambda: _context(settings, mode, drift, candidate),
        validate=validate,
        render_artifact=render,
        promote=promote,
        warnings=warnings,
        prompt="generate" if mode == "initial" else "drift",
    )


# The CLI resume path (agents.cli.approve) rebuilds the initial-mode spec: promote is mode-independent
# (it just saves the approved contract), so drift proposals promote correctly through it.
register("schema", lambda settings: schema_spec(settings, "initial"))

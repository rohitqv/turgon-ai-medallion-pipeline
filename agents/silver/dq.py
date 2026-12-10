"""Data quality agent: proposes silver rules for `config/agent/silver_rules.yml` from the masked bronze profile.

Rules are constrained to the generic rule-type catalog (`RULE_TYPES`). Validation is code: rules must
pass `load_rules` against the committed contract, are dry-run through `agents.evidence.dry_run.rule_stats` (the
function behind the `test_rule` tool) on the masked `bronze_agent` view, and the summed affected rows
of quarantine rules must stay under `quarantine_rate_fail`. Error strings carry counts, rule ids and
column names only, never data values. Spark is created lazily, so building the spec, rendering and
promoting never start Spark.
"""
from __future__ import annotations

import json
import re
import tempfile
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, field_validator

from agents.core.graph import AgentSpec
from agents.evidence.dry_run import CannotDryRun, rule_stats
from agents.evidence.errors import ToolGuardError
from agents.evidence.profiler import bronze_view, masked_bronze, profile, resolve_pii
from agents.core.registry import register
from agents.evidence.tools import make_tools
from pipeline.orchestration.alerts import load_thresholds
from pipeline.common.settings import Settings
from pipeline.silver.contracts import (ContractError, Rule, RuleSet, _referenced, load_contract, load_manual_rules,
                                      load_rules, save_rules)
from pipeline.silver.interface import ALL_PROVIDERS, describe_interface, interface_errors, interface_path, load_gold_interface
from pipeline.silver.rule_types import RULE_TYPES
from pipeline.common.spark import LazySpark

BRONZE_TABLE = "bronze.tickets"
RULES_FILE = "silver_rules.yml"
THRESHOLDS_FILE = "thresholds.yml"
PROPOSED_BY = "dq_agent"


class Finding(BaseModel):
    title: str
    level: Literal["column", "cross_column", "cross_row"]
    evidence: str
    observed: int


class DQProposal(BaseModel):
    rules: list[Rule]
    findings: list[Finding]


# -- LLM output (all fields required, no free-form dicts: strict json_schema) -----------------
_HEX = set("0123456789abcdefABCDEF")


def decode_params(raw: str) -> dict:
    r"""Decode `params_json`. It is JSON nested in a JSON string, so models routinely single-escape
    regexes (`\d`, which is invalid JSON) or write `\b` (valid JSON: a backspace). Params never need
    control characters, so a backslash is literal unless it starts `\"`, `\\`, `\/` or `\uXXXX`."""
    if not raw.strip():
        return {}
    out, i = [], 0
    while i < len(raw):
        ch = raw[i]
        if ch != "\\":
            out.append(ch)
            i += 1
            continue
        nxt = raw[i + 1] if i + 1 < len(raw) else ""
        if nxt in ('"', "\\", "/"):
            out.append(ch + nxt)
            i += 2
        elif nxt == "u" and len(raw) >= i + 6 and set(raw[i + 2:i + 6]) <= _HEX:
            out.append(raw[i:i + 6])
            i += 6
        else:  # literal backslash
            out.append("\\\\")
            i += 1
    data = json.loads("".join(out))
    if not isinstance(data, dict):
        raise ValueError("params_json must encode a JSON object")
    return data


# A `Rule` as the LLM writes it: `params` travels as a JSON-encoded object, because strict structured
# output cannot describe a free-form dict. `proposed_by`/`approved_by` are set in code. (A comment,
# not a docstring: docstrings become schema descriptions in the prompt.)
class RuleDraft(BaseModel):
    id: str
    type: str
    columns: list[str]
    params_json: str
    action: Literal["fix", "nullify", "flag", "quarantine"]
    flag: str | None
    observed: int
    why: str

    @field_validator("params_json")
    @classmethod
    def _params_object(cls, v: str) -> str:  # a parse error here makes the LLM client retry
        try:
            decode_params(v)
        except json.JSONDecodeError as e:
            raise ValueError(f"params_json is not valid JSON: {e.msg}") from None
        return v


class DQDraft(BaseModel):
    rules: list[RuleDraft]
    findings: list[Finding]


def from_draft(d: DQDraft) -> DQProposal:
    rules = [Rule(**r.model_dump(exclude={"params_json"}),
                  params=decode_params(r.params_json),
                  proposed_by=PROPOSED_BY) for r in d.rules]
    return DQProposal(rules=rules, findings=d.findings)


def rule_catalog() -> str:
    """Prompt text generated from RULE_TYPES: name, one-line purpose, params JSON schema."""
    blocks = []
    for name, rt in RULE_TYPES.items():
        doc = (type(rt).__doc__ or "").strip().splitlines()
        purpose = doc[0].strip() if doc else "(no description)"
        schema = json.dumps(rt.params_model.model_json_schema(), separators=(",", ":"))
        blocks.append(f"### {name}\npurpose: {purpose}\nparams: {schema}")
    return "\n\n".join(blocks)


def merge_rules(existing: list[Rule], new: list[Rule], approved_by: str | None = None) -> list[Rule]:
    """Replace same-id rules in place (order preserved), append the rest; new rules are stamped
    `proposed_by=dq_agent` and `approved_by`."""
    stamped = {r.id: r.model_copy(update={"proposed_by": PROPOSED_BY, "approved_by": approved_by}) for r in new}
    merged = [stamped.pop(r.id, r) for r in existing]
    return merged + list(stamped.values())


def _load_existing(path: Path, contract) -> list[Rule]:
    """The approved rules. Incidents inputs are checked after ALL rules, on the merged set
    (validate_proposal), so wiring that names a column no rule produces yet must not block reading."""
    return load_rules(path, contract.model_copy(update={"incidents": None})).rules if path.exists() else []


def _short(e: Exception) -> str:
    return " ".join(str(e).split())[:300]


_EXC_LINE = re.compile(r"^(?:Caused by: )?(?:[\w$]+\.)*([\w$]+(?:Exception|Error)): (.+)")


def _spark_reason(e: Exception) -> str:
    """The useful line of a Spark/Py4J error: its root cause, not the JVM stack trace."""
    lines = [ln.strip() for ln in str(e).splitlines() if ln.strip()]
    caused = [m for ln in lines if ln.startswith("Caused by: ") and (m := _EXC_LINE.match(ln))]
    found = caused[-1] if caused else next((m for ln in lines if (m := _EXC_LINE.match(ln))), None)
    text = f"{found.group(1)}: {found.group(2)}" if found else (lines[0] if lines else "")
    return text[:200]


def _dry_runnable(rule: Rule, base: set[str]) -> bool:
    """Only rules reading plain contract columns run on bronze_agent; enrichment outputs and
    columns produced by other rules do not exist there."""
    return all(c in base for c in [*rule.columns, *_referenced(rule.params)])


def validate_proposal(spark, proposal: DQProposal, settings: Settings) -> list[str]:
    contract = load_contract(settings.contract_path, settings.wiring_path)
    threshold = float(load_thresholds(settings.thresholds_path)["quarantine_rate_fail"])
    bronze_view(spark)  # fail closed unless the masked temp view is registered
    errs: list[str] = []
    ids = [r.id for r in proposal.rules]
    errs += [f"duplicate rule id {i!r}" for i in sorted({i for i in ids if ids.count(i) > 1})]
    errs += [f"rule {r.id}: `why` must not be empty" for r in proposal.rules if not r.why.strip()]
    errs += [f"rule {r.id}: observed is 0, so `why` must say it is defensive"
             for r in proposal.rules if r.observed == 0 and "defensive" not in r.why.lower()]
    try:
        manual = load_manual_rules(settings.manual_rules_path)
    except ContractError as e:
        return errs + [f"contract check failed: {_short(e)}"]
    manual_ids = {r.id for r in manual}
    errs += [f"rule {r.id}: is a hand-written rule in {settings.manual_rules_path.name}; it cannot be replaced "
             "by a proposal" for r in proposal.rules if r.id in manual_ids]
    try:  # what promote would write, plus the manual rules that run after it: rules may use outputs of existing rules
        merged = merge_rules(_load_existing(settings.rules_path, contract), proposal.rules)
        with tempfile.TemporaryDirectory() as d:
            save_rules(RuleSet(rules=merged), Path(d) / RULES_FILE)
            load_rules(Path(d) / RULES_FILE, contract, settings.manual_rules_path)
    except ContractError as e:
        return errs + [f"contract check failed: {_short(e)}"]
    merged = merged + [r for r in manual if r.id not in {m.id for m in merged}]
    errs += interface_errors(load_gold_interface(interface_path(settings), contract.source), contract, merged, ALL_PROVIDERS)

    base = {c.name for c in contract.columns}
    proposed = {r.id for r in proposal.rules}
    affected_q, total = 0, 0
    quarantine_ids: list[str] = []
    for r in merged:  # quarantine rate covers the merged set: kept existing + manual rules + proposed ones
        is_new = r.id in proposed
        if not is_new and r.action != "quarantine":
            continue
        if not _dry_runnable(r, base):
            if is_new and r.action == "quarantine":  # the breaker cannot see it: fail closed
                errs.append(f"rule {r.id}: quarantine rule cannot be dry-run on bronze_agent, so the "
                            "quarantine breaker cannot be checked")
            continue  # flag/fix/nullify rules may be skipped (valid per load_rules)
        try:
            st = rule_stats(spark, contract, r, settings.seeds_dir)
        except (CannotDryRun, ContractError, ToolGuardError) as e:
            errs.append(f"rule {r.id}: dry-run failed: {_short(e)}")
            continue
        except Exception as e:  # Spark / Py4J errors (e.g. a Java-invalid regex): regenerate, never crash
            errs.append(f"rule {r.id}: dry-run failed with {type(e).__name__}: {_spark_reason(e)}")
            continue
        total = max(total, st.total)
        if r.action == "quarantine":
            affected_q += st.affected
            quarantine_ids.append(r.id)
        if is_new and st.affected == 0 and "defensive" not in r.why.lower():
            errs.append(f"rule {r.id}: affects 0 rows, so `why` must say it is defensive")
    rate = affected_q / total if total else 0.0
    if rate >= threshold:
        errs.append(f"quarantine rate {round(rate, 4)} ({affected_q} of {total} rows, rules {quarantine_ids}) "
                    f"must be below {threshold}")
    return errs


def _context(settings: Settings) -> dict[str, str]:
    spark = LazySpark(settings, "dq_agent")
    pii, free = resolve_pii(settings.contract_path, None, spark.table(BRONZE_TABLE).columns)
    masked_bronze(spark, pii, BRONZE_TABLE, text_columns=free)
    contract = load_contract(settings.contract_path, settings.wiring_path)
    # agent rules, then the hand-written ones (`proposed_by: manual`), in the order silver runs them
    existing = _load_existing(settings.rules_path, contract) + load_manual_rules(settings.manual_rules_path)
    return {
        "profile": profile(spark).model_dump_json(indent=2),
        "rule_catalog": rule_catalog(),
        "contract": yaml.safe_dump(contract.model_dump(mode="json", exclude_none=True), sort_keys=False),
        "existing_rules": yaml.safe_dump(RuleSet(rules=existing).model_dump(mode="json", exclude_none=True),
                                         sort_keys=False),
        "output_schema": json.dumps(DQDraft.model_json_schema(), indent=2),
        "quarantine_rate_fail": str(load_thresholds(settings.thresholds_path)["quarantine_rate_fail"]),
        "gold_interface": describe_interface(load_gold_interface(interface_path(settings), contract.source), {"rules"}),
    }


class _LazyContract:
    """Loads the contract fresh on each use, so building the spec never needs the file."""

    def __init__(self, path: Path, wiring_path: Path | None = None):
        self._path, self._wiring = path, wiring_path

    def __getattr__(self, name):
        return getattr(load_contract(self._path, self._wiring), name)


def replaced_rules(path: Path, new: list[Rule]) -> list[dict]:
    """Existing rules (read raw from `path`) whose id a proposed rule would replace: old vs new."""
    if not path.exists():
        return []
    old = {r.get("id"): r for r in (yaml.safe_load(path.read_text()) or {}).get("rules", []) if isinstance(r, dict)}
    brief = lambda r: {k: r.get(k) for k in ("type", "action", "params")}
    return [{"id": r.id,
             "old": {**brief(old[r.id]), "proposed_by": old[r.id].get("proposed_by"),
                     "approved_by": old[r.id].get("approved_by")},
             "new": brief(r.model_dump(mode="json"))} for r in new if r.id in old]


def dq_spec(settings: Settings) -> AgentSpec:
    spark = LazySpark(settings, "dq_agent")
    rules_path = settings.rules_path

    def promote_decided(p: DQProposal, decision: dict | None) -> list[Path]:
        contract = load_contract(settings.contract_path, settings.wiring_path)
        merged = merge_rules(_load_existing(rules_path, contract), p.rules, (decision or {}).get("by"))
        rules_path.parent.mkdir(parents=True, exist_ok=True)
        save_rules(RuleSet(rules=merged), rules_path)
        return [rules_path]

    def render(p: DQProposal) -> tuple[str, str]:
        data = p.model_dump(mode="json", exclude_none=True)
        data["replaces_existing_rules"] = replaced_rules(rules_path, p.rules)  # "Replaces existing rules"
        return "yml", yaml.safe_dump(data, sort_keys=False)

    return AgentSpec(
        name="dq",
        output_model=DQProposal,
        llm_output_model=DQDraft,
        from_llm=from_draft,
        tools=make_tools(spark, _LazyContract(settings.contract_path, settings.wiring_path), seeds_dir=settings.seeds_dir),
        build_context=lambda: _context(settings),
        validate=lambda p: validate_proposal(spark, p, settings),
        render_artifact=render,
        promote=lambda p: promote_decided(p, None),
        promote_decided=promote_decided,
    )


register("dq", dq_spec)

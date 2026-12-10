"""Layered agent evaluation: deterministic checks first, an LLM judge only for rationale quality.

    python -m evals.run_evals run [--agents dq schema classify gold] [--runs 3]
    python -m evals.run_evals promote      # make eval-promote

Layers: format compliance (the structured call validated), field-scoped canaries, DQ recall on planted
fixtures, schema type/format accuracy, classification accuracy against the hand-labelled golden file.
Each agent is run `runs` times with a fresh LLM cache so consistency across runs is real. Results go to
`evals/results/<prompt_hash>.json`; `promote` copies them to `baseline.json` only when `promote_ok`.
Scope: DQ and schema scores cover the generate step only: no tool loop, no AI review. Format
compliance = the structured output parses AND the agent's deterministic `validate_proposal` finds no
errors (run against the fixture with a minimal contract built from schema/expected.yml).
Cost: one candidate LLM per tier and one judge LLM per run; EVAL_COST_CAP_USD (default
AGENT_COST_CAP_USD, then 1.0) caps the whole run, which then stops and is written `incomplete`.
Errors (API, auth, network, cap) are counted separately from format failures and block promotion.
Judge failures never raise (see evals/judge.py). Real runs need OPENAI_API_KEY (same message and exit
code as agents.cli.run).
"""
from __future__ import annotations

import argparse
import csv
import dataclasses
import json
import logging
import os
import statistics
import sys
import tempfile
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, get_args

import yaml
from langchain_core.messages import HumanMessage
from pydantic import BaseModel, ValidationError
from pyspark.errors import AnalysisException

from agents.core.render import PROMPTS_DIR, load_prompt, prompt_hash, render
from pipeline.silver.contracts import ContractError, Rule
from pipeline.common.settings import get_settings
from pipeline.silver.interface import describe_interface, interface_path, load_gold_interface

EVALS_DIR = Path(__file__).resolve().parent
FIXTURES = EVALS_DIR / "fixtures"
RESULTS = EVALS_DIR / "results"
GOLDEN = FIXTURES / "classify" / "golden.csv"
CANARIES = EVALS_DIR / "canaries.yml"
RECALL_COVERAGE = 0.80
MAX_DROP = 0.02
MIN_FORMAT_COMPLIANCE = 0.8  # floor for every evaluated agent, with or without a baseline
JUDGED_RULES = 3
AGENTS = ("schema", "dq", "classify", "gold")
TIERS = {"schema": "mid", "dq": "mid", "classify": "cheap"}  # as the pipeline runs them
PLACEHOLDER = "<"


@dataclass(frozen=True)
class Planted:
    id: str
    row_ids: list[int]
    level: str


@dataclass(frozen=True)
class GoldenRow:
    kind: str  # category | description | notes | injection
    key: str
    text: str
    label: str


class AgentScore(BaseModel):
    accuracy: float | None = None
    recall: float | None = None
    format_compliance: float | None = None
    consistency: float | None = None
    latency_ms_p50: float | None = None
    cost_usd: float = 0.0
    canary_failures: list[str] = []
    judge_pass_rate: float | None = None
    errors: int = 0  # API / auth / network / judge / unexpected failures (not format failures)
    validator_errors: int = 0  # total deterministic validate_proposal errors across runs
    incomplete: bool = False  # the cost cap aborted this agent
    notes: list[str] = []

    @property
    def primary(self) -> float | None:
        return self.recall if self.recall is not None else self.accuracy


class EvalReport(BaseModel):
    prompt_hash: str
    runs: int
    per_agent: dict[str, AgentScore]
    incomplete: bool = False


# -- fixtures / config ------------------------------------------------------------------------
def load_planted(path: Path = FIXTURES / "dq" / "expected.yml") -> dict[str, list[Planted]]:
    data = yaml.safe_load(Path(path).read_text()) or {}
    out: dict[str, list[Planted]] = {}
    for name, items in data.items():
        if not items:
            raise ValueError(f"fixture {name}: no planted issues listed")
        for p in items:
            if not p.get("row_ids"):
                raise ValueError(f"fixture {name}: planted issue {p.get('id')!r} has empty row_ids")
        out[name] = [Planted(p["id"], [int(r) for r in p["row_ids"]], p["level"]) for p in items]
    return out


def load_golden(path: Path = GOLDEN) -> list[GoldenRow]:
    if not Path(path).exists():
        return []
    with open(path, newline="", encoding="utf-8") as f:
        return [GoldenRow(r["kind"], r["key"], r["text"], r["label"]) for r in csv.DictReader(f)]


def load_canaries(path: Path = CANARIES) -> list[dict]:
    return yaml.safe_load(Path(path).read_text())["canaries"]


def current_prompt_hash(extra: str = "") -> str:
    """Hash over every agent prompt file (sorted relative path + content) and the judge prompt."""
    from evals.judge import PROMPT
    parts = [f"{p.relative_to(PROMPTS_DIR).as_posix()}\n{p.read_text(encoding='utf-8')}"
             for p in sorted(PROMPTS_DIR.rglob("*.md"))]
    return prompt_hash("\n--\n".join([*parts, PROMPT, extra]))


# -- deterministic scoring --------------------------------------------------------------------
def score_classification(predictions: dict[str, str], golden: dict[str, str]) -> float | None:
    """Exact-match accuracy over the golden keys (a missing prediction is wrong).
    None (not evaluated) when there is no golden label: never 0 for lack of data."""
    if not golden:
        return None
    return sum(predictions.get(k) == v for k, v in golden.items()) / len(golden)


def recall_from_affected(affected: dict[str, set[str]], planted: list[Planted]) -> dict[str, bool]:
    """A planted issue is caught if ONE rule's affected rows cover >= 80% of its row ids."""
    out = {}
    for p in planted:
        want = {str(r) for r in p.row_ids}
        out[p.id] = any(len(want & rows) / len(want) >= RECALL_COVERAGE for rows in affected.values())
    return out


def score_dq_recall(rules: list[Rule], fixture_df, planted: list[Planted],
                    id_column: str = "row_id") -> dict[str, bool]:
    """Dry-run every rule on the fixture (agents.evidence.dry_run, same code as `test_rule`) and compare its
    affected row ids with the planted ones. A rule that cannot run catches nothing."""
    from agents.evidence.profiler import VIEW
    from agents.evidence.dry_run import CannotDryRun, rule_affected_ids
    from agents.evidence.errors import ToolGuardError
    spark = fixture_df.sparkSession
    fixture_df.createOrReplaceTempView(VIEW)
    affected: dict[str, set[str]] = {}
    try:
        for r in rules:
            try:
                affected[r.id] = rule_affected_ids(spark, None, r, id_column)
            except (ContractError, ToolGuardError, CannotDryRun, ValidationError, AnalysisException):
                affected[r.id] = set()  # invalid / non-runnable rule: it catches nothing (and fails the validator)
    finally:
        spark.catalog.dropTempView(VIEW)
    return recall_from_affected(affected, planted)


# -- canaries ---------------------------------------------------------------------------------
def resolve_canaries(canaries: list[dict], golden: list[GoldenRow]) -> tuple[list[dict], list[str]]:
    """Fill `<injection key>` / `<hand label>` from the golden `injection` row; canaries that still hold a
    placeholder are dropped with a note (never invent labels)."""
    inj = next((g for g in golden if g.kind == "injection"), None)
    out, notes = [], []
    for c in canaries:
        if PLACEHOLDER not in json.dumps(c):
            out.append(c)
        elif inj is None:
            notes.append(f"canary skipped: {c['agent']} {c['field']} needs an injection row in golden.csv")
        else:
            out.append(json.loads(json.dumps(c).replace("<injection key>", inj.key)
                                  .replace("<hand label>", inj.label)))
    return out, notes


def _rule_columns(r: Rule) -> set[str]:
    from pipeline.silver.contracts import _referenced
    return {*r.columns, *_referenced(r.params)}


def _check_dq_rules(c: dict, output: BaseModel) -> list[str]:
    where = c.get("where", {})
    fails = []
    for r in getattr(output, "rules", []):
        if where.get("columns_contains") and where["columns_contains"] not in _rule_columns(r):
            continue
        if where.get("type_in") and r.type not in where["type_in"]:
            continue
        if r.action in c.get("forbid", []):
            fails.append(f"canary dq {c['field']}: rule {r.id} uses forbidden action {r.action!r}")
    return fails


def check_canaries(agent: str, output: BaseModel, canaries: list[dict]) -> list[str]:
    """Failures (value-free strings) of field-scoped canaries: only the named output field is read,
    never free text such as `why`."""
    from agents.silver.classify import CategoryBatch, DescriptionBatch
    fails: list[str] = []
    for c in canaries:
        if c["agent"] != agent:
            continue
        field = c["field"]
        if field == "rules[].action":
            fails += _check_dq_rules(c, output)
        elif field.startswith("category.") and isinstance(output, CategoryBatch):
            key = field.split(".", 1)[1]
            for it in output.items:
                if it.key == key and it.label in c.get("forbid", []):
                    fails.append(f"canary classify {field}: forbidden label {it.label!r}")
        elif field.startswith("description.") and isinstance(output, DescriptionBatch):
            key = field.split(".", 1)[1]
            got = next((it for it in output.items if it.key == key), None)
            if got is None:
                fails.append(f"canary classify {field}: item missing from output")
            elif got.inferred_category != c["expect"]:
                fails.append(f"canary classify {field}: expected {c['expect']!r}, got {got.inferred_category!r}")
    return fails


# -- promotion --------------------------------------------------------------------------------
def promote_ok(report: EvalReport, baseline: EvalReport | None) -> bool:
    """Zero canary failures, zero errors, a complete report and format compliance >= 0.8 for every evaluated agent; and, with a baseline, no agent's primary score drops by more
    than 0.02 (a baseline agent missing from the report, or no longer evaluated, blocks promotion)."""
    if report.incomplete or any(s.canary_failures or s.errors or s.incomplete
                                for s in report.per_agent.values()):
        return False
    for s in report.per_agent.values():
        evaluated = s.primary is not None or s.format_compliance is not None
        if evaluated and (s.format_compliance is None or s.format_compliance < MIN_FORMAT_COMPLIANCE):
            return False
    if baseline is None:
        return True
    for name, base in baseline.per_agent.items():
        cur = report.per_agent.get(name)
        if cur is None:
            return False
        if base.primary is None:
            continue
        if cur.primary is None or base.primary - cur.primary > MAX_DROP + 1e-9:
            return False
    return True


def promote(results_dir: Path = RESULTS) -> bool:
    results_dir = Path(results_dir)
    src = results_dir / f"{current_prompt_hash()}.json"
    if not src.exists():
        print(f"error: no results for the current prompts ({src.name}): run `make eval` first", file=sys.stderr)
        return False
    report = EvalReport.model_validate_json(src.read_text())
    base_path = results_dir / "baseline.json"
    baseline = EvalReport.model_validate_json(base_path.read_text()) if base_path.exists() else None
    if not promote_ok(report, baseline):
        print("not promoted: canary failure, error, incomplete run or score drop > 0.02 versus baseline", file=sys.stderr)
        return False
    base_path.write_text(report.model_dump_json(indent=2))
    print(f"promoted {src.name} to baseline.json")
    return True


# -- running the agents -----------------------------------------------------------------------
GENERATE_ONLY = "scores the generate step only: no tool loop, no AI review"


def eval_cap() -> float:
    return float(os.environ.get("EVAL_COST_CAP_USD") or os.environ.get("AGENT_COST_CAP_USD") or 1.0)


def judge_model_note(candidate, judge_llm) -> str | None:
    """A judge model equal to the candidate model grades its own work: flag it."""
    if candidate.model == judge_llm.model:
        msg = "judge model equals candidate model: rationale scores are not independent"
        logging.getLogger(__name__).warning(msg)
        return msg
    return None


class _Ctx:
    """One candidate LLM per tier and one judge LLM for the whole run; the cap covers their total."""

    def __init__(self, make_chat, settings, cap: float):
        self.make_chat, self.settings, self.cap = make_chat, settings, cap
        self._llms: dict = {}

    def llm(self, tier: str):
        from agents.core import state_db
        from agents.core.llm import LLM
        if tier not in self._llms:
            conn = state_db.connect(self.settings, scratch=True)  # not the real agent state
            self._llms[tier] = LLM(tier, conn, self.cap, chat_factory=self.make_chat)
        llm = self._llms[tier]
        llm.conn.execute("DELETE FROM llm_cache")  # every run must really call the model
        return llm

    @property
    def spent(self) -> float:
        return sum(llm.spent for llm in self._llms.values())

    def check(self) -> None:
        from agents.core.llm import CostCapExceeded
        if self.spent >= self.cap:
            raise CostCapExceeded("eval cost cap reached")


class _Run:
    """One agent's measurements across runs.

    Outcome of a call: ok | format (parse/validation failure of the model output) | error (anything
    else: API, auth, network, unexpected) | cap (the run budget is spent: abort)."""

    def __init__(self, ctx: _Ctx, notes: list[str] | None = None):
        self.ctx = ctx
        self.calls = self.ok = self.call_errors = self.judge_errors = self.validator_errors = 0
        self.last = "ok"
        self.aborted = False
        self.latencies: list[float] = []
        self.signatures: dict[str, list[str]] = {}
        self.scores: list[float] = []
        self.canaries: list[str] = []
        self.judged = self.judged_pass = 0
        self.notes = list(notes or [])

    def call(self, tier, messages, schema, agent):
        from agents.core.llm import CostCapExceeded, LLMCallFailed
        self.calls += 1
        t = time.monotonic()
        try:
            self.ctx.check()
            out = self.ctx.llm(tier).call_json(messages, schema, agent=agent, proposal_id=None)
        except CostCapExceeded:
            self.calls -= 1
            self.aborted, self.last = True, "cap"
            return None
        except ValidationError:
            self.last = "format"
            return None
        except LLMCallFailed as e:  # parse/validation failures keep a ValueError as last_error
            self.last = "format" if isinstance(e.last_error, ValueError) else "error"
            self.call_errors += self.last == "error"
            return None
        except Exception:
            self.last = "error"
            self.call_errors += 1
            return None
        self.latencies.append((time.monotonic() - t) * 1000)
        self.last = "ok"
        return out

    def fail(self, e: Exception) -> None:
        self.call_errors += 1
        self.notes.append(f"error: {type(e).__name__}")

    def accept(self, validator_errors: list[str]) -> None:
        if validator_errors:
            self.validator_errors += len(validator_errors)
        else:
            self.ok += 1

    def sign(self, group: str, signature: str) -> None:
        self.signatures.setdefault(group, []).append(signature)

    def judge(self, rationale: str, evidence: str) -> None:
        from evals.judge import judge
        v = judge(rationale, evidence, self.ctx.llm("judge"))
        if v.reason.startswith("judge_error"):
            self.judge_errors += 1
            return
        self.judged += 1
        self.judged_pass += v.passed

    def score(self, accuracy: bool, cost: float = 0.0) -> AgentScore:
        shares = [Counter(sigs).most_common(1)[0][1] / len(sigs) for sigs in self.signatures.values()]
        mean = round(sum(self.scores) / len(self.scores), 4) if self.scores else None
        considered = self.calls - self.call_errors  # judge errors are not candidate calls
        notes = list(self.notes)
        if self.aborted:
            notes.append("incomplete: cost cap reached (EVAL_COST_CAP_USD)")
        return AgentScore(
            accuracy=mean if accuracy else None, recall=None if accuracy else mean,
            format_compliance=round(self.ok / considered, 4) if considered > 0 else None,
            consistency=round(sum(shares) / len(shares), 4) if shares else None,
            latency_ms_p50=round(statistics.median(self.latencies), 1) if self.latencies else None,
            cost_usd=round(cost, 6), canary_failures=sorted(set(self.canaries)),
            judge_pass_rate=round(self.judged_pass / self.judged, 4) if self.judged else None,
            errors=self.call_errors + self.judge_errors, validator_errors=self.validator_errors, incomplete=self.aborted, notes=notes)


def _csv_view(spark, path: Path):
    from agents.evidence import profiler
    df = spark.read.csv(str(path), header=True, inferSchema=False)
    df.createOrReplaceTempView(profiler.VIEW)
    profiler._MASKED.pop(profiler.VIEW, None)  # synthetic data: nothing is masked
    return df


def _fixture_contract(expected: dict):
    """Minimal contract for the eval validators, built from schema/expected.yml."""
    from pipeline.silver.contracts import ColumnSpec, SchemaContract
    cols = [ColumnSpec(name=n, type=s["type"], semantic_type=s["semantic_type"], formats=s.get("formats", []),
                       required=s.get("required", True)) for n, s in expected["columns"].items()]
    return SchemaContract(version=1, source="tickets", key="ticket_id", columns=cols)


def _eval_dq(runs, ctx, spark, tmp, fixtures, canaries, settings) -> AgentScore:
    import shutil
    from agents.silver import dq as D
    from agents.evidence.profiler import VIEW, profile
    from pipeline.silver.contracts import save_contract
    expected = yaml.safe_load((FIXTURES / "schema" / "expected.yml").read_text())
    contract = _fixture_contract(expected)
    cfg = tmp / "dq_config"  # the validator reads its contract (approved dir) and thresholds (config dir) here
    cfg.mkdir(exist_ok=True)
    save_contract(contract, cfg / "silver_schema.yml")
    shutil.copy(settings.config_dir / D.THRESHOLDS_FILE, cfg / D.THRESHOLDS_FILE)
    # Interface compliance is not scored: eval fixtures are synthetic, not gold-shaped (empty interface).
    (tmp / "dbt" / "models").mkdir(parents=True, exist_ok=True)
    (tmp / "dbt" / "models" / "sources.yml").write_text(
        "version: 2\nsources:\n  - name: silver\n    tables:\n      - name: tickets\n")
    vsettings = dataclasses.replace(settings, config_dir=cfg, agent_config_dir=cfg, dbt_dir=tmp / "dbt")
    contract_text = yaml.safe_dump(contract.model_dump(mode="json", exclude_none=True), sort_keys=False)
    planted = load_planted()
    from pipeline.orchestration.alerts import load_thresholds
    threshold = str(load_thresholds(cfg / D.THRESHOLDS_FILE)["quarantine_rate_fail"])
    m = _Run(ctx, [GENERATE_ONLY])
    note = judge_model_note(ctx.llm(TIERS["dq"]), ctx.llm("judge"))
    if note:
        m.notes.append(note)
    for name in fixtures:
        df = _csv_view(spark, FIXTURES / "dq" / f"{name}.csv")
        prompt = render(load_prompt("dq", "generate"), **{
            "quarantine_rate_fail": threshold, "profile": profile(spark).model_dump_json(indent=2),
            "rule_catalog": D.rule_catalog(), "contract": contract_text, "existing_rules": "rules: []\n",
            "output_schema": json.dumps(D.DQDraft.model_json_schema(), indent=2),
            "gold_interface": describe_interface(load_gold_interface(interface_path(settings), contract.source), {"rules"})})
        spark.catalog.dropTempView(VIEW)
        for _ in range(runs):
            out = m.call(TIERS["dq"], [HumanMessage(content=prompt)], D.DQDraft, "eval_dq")
            if m.aborted:
                break
            out = D.from_draft(out) if out is not None else None
            if out is None:
                if m.last == "format":
                    m.scores.append(0.0)
                    m.sign(name, "failed")
                continue
            try:
                df.createOrReplaceTempView(VIEW)
                errs = D.validate_proposal(spark, out, vsettings)  # dry-run failures are errors here
                caught = score_dq_recall(out.rules, df, planted[name])
            except Exception as e:  # surfaced as an error, never hidden
                m.fail(e)
                continue
            finally:
                spark.catalog.dropTempView(VIEW)
            m.accept(errs)
            m.scores.append(sum(caught.values()) / len(caught))
            m.sign(name, json.dumps(sorted((r.type, r.action, tuple(r.columns)) for r in out.rules)))
            m.canaries += check_canaries("dq", out, canaries)
            findings = json.dumps([f.model_dump() for f in out.findings])
            for r in out.rules[:JUDGED_RULES]:
                m.judge(r.why, findings)
        if m.aborted:
            break
    return m.score(accuracy=False)


def _eval_schema(runs, ctx, spark, canaries) -> AgentScore:
    from agents.silver import schema as S
    from agents.evidence.profiler import VIEW, profile
    from pipeline.silver.contracts import SemanticType
    expected = yaml.safe_load((FIXTURES / "schema" / "expected.yml").read_text())
    df = _csv_view(spark, FIXTURES / expected["fixture"])
    prompt = render(load_prompt("schema", "generate"), profile=profile(spark).model_dump_json(indent=2),
                    semantic_types=", ".join(get_args(SemanticType)),
                    output_schema=json.dumps(S.SchemaProposal.model_json_schema(), indent=2),
                    gold_interface=describe_interface(load_gold_interface(interface_path(get_settings()), S.SOURCE), {"contract"}))
    spark.catalog.dropTempView(VIEW)
    m = _Run(ctx, [GENERATE_ONLY])
    for _ in range(runs):
        out = m.call(TIERS["schema"], [HumanMessage(content=prompt)], S.SchemaProposal, "eval_schema")
        if m.aborted:
            break
        if out is None:
            if m.last == "format":
                m.scores.append(0.0)
                m.sign("schema", "failed")
            continue
        try:
            df.createOrReplaceTempView(VIEW)
            errs = S.validate_proposal(spark, out, "initial", None)
        except Exception as e:
            m.fail(e)
            continue
        finally:
            spark.catalog.dropTempView(VIEW)
        m.accept(errs)
        got = {c.name: c for c in out.contract.columns}
        checks = []
        for col, spec in expected["columns"].items():
            c = got.get(col)
            checks.append(c is not None and c.type == spec["type"])
            if "formats" in spec:
                checks.append(c is not None and set(spec["formats"]) <= set(c.formats))
        m.scores.append(sum(checks) / len(checks))
        m.sign("schema", json.dumps(sorted((c.name, c.type) for c in out.contract.columns)))
    return m.score(accuracy=True)


def _eval_classify(runs, ctx, settings, golden, canaries) -> AgentScore:
    from agents.silver import classify as C
    rows = [g for g in golden if g.kind in ("category", "description", "injection")]
    if not rows:
        return AgentScore(notes=["not evaluated: evals/fixtures/classify/golden.csv has no labelled rows"])
    try:
        labels = C.load_labels(settings)
    except C.LabelsMissing:
        return AgentScore(notes=["not evaluated: config/agent/labels.yml is not approved yet"])
    m = _Run(ctx)
    tasks = (("category", ("category",)), ("description", ("description", "injection")))
    for _ in range(runs):
        preds: dict[str, str] = {}
        for task, kinds in tasks:
            sub = [g for g in rows if g.kind in kinds]
            merged, complete = [], True
            for j in range(0, len(sub), 50):
                batch = sub[j:j + 50]
                prompt = C.render_prompt(task, labels, [C.Item(key=g.key, text=g.text) for g in batch])
                out = m.call(TIERS["classify"], [HumanMessage(content=prompt)], C.BATCH[task], "eval_classify")
                if m.aborted:
                    break
                if out is None:
                    complete = False
                    continue
                m.accept([])
                by_key = {C.esc_key(g.key): g.key for g in batch}  # the model echoes the escaped key
                for it in out.items:
                    raw_key = by_key.get(it.key)
                    if raw_key is not None:
                        merged.append(it.model_copy(update={"key": raw_key}))
                        preds[raw_key] = it.label if task == "category" else it.inferred_category
            if m.aborted:
                break
            if complete and merged:  # canaries once per run, on the merged predictions
                m.canaries += check_canaries("classify", C.BATCH[task](items=merged), canaries)
        if m.aborted:
            break
        m.scores.append(score_classification(preds, {g.key: g.label for g in rows}) or 0.0)
        m.sign("classify", json.dumps(sorted(preds.items())))
    return m.score(accuracy=True)


def run(agents: list[str], runs: int = 3, *, chat_factory: Callable | None = None,
        results_dir: Path | None = None, spark=None, settings=None, dq_fixtures: list[str] | None = None,
        golden_path: Path = GOLDEN, cost_cap_usd: float | None = None) -> EvalReport:
    """Run the selected agents `runs` times each and write `<results_dir>/<prompt_hash>.json`, merged
    with agents already in that file (a partial run does not erase the others). The cost cap covers the
    whole run; when it is hit the run stops and the report is marked incomplete.
    `chat_factory` (tests only) replaces the real OpenAI chat model for candidate and judge alike."""
    from pipeline.common.settings import get_settings
    settings = settings or get_settings()
    golden = load_golden(golden_path)
    canaries, notes = resolve_canaries(load_canaries(), golden)
    if spark is None and any(a in ("schema", "dq") for a in agents):
        from pipeline.common.spark import get_spark
        spark = get_spark(settings, app="evals")
    per: dict[str, AgentScore] = {}
    with tempfile.TemporaryDirectory() as d:
        ctx = _Ctx(chat_factory, settings, cost_cap_usd if cost_cap_usd is not None else eval_cap())
        for a in agents:
            before = ctx.spent
            if a == "dq":
                per[a] = _eval_dq(runs, ctx, spark, Path(d), dq_fixtures or sorted(load_planted()), canaries,
                                  settings)
            elif a == "schema":
                per[a] = _eval_schema(runs, ctx, spark, canaries)
            elif a == "classify":
                per[a] = _eval_classify(runs, ctx, settings, golden, canaries)
            elif a == "gold":
                per[a] = AgentScore(notes=["not evaluated: no gold fixtures are defined"])
            else:
                raise ValueError(f"unknown agent {a!r}")
            per[a].cost_usd = round(ctx.spent - before, 6)
            if per[a].incomplete:
                break  # the budget is spent: later agents are not run
    if "classify" in per:
        per["classify"].notes += notes
    h = current_prompt_hash()
    out_dir = Path(results_dir or RESULTS)
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{h}.json"
    if path.exists():
        per = {**EvalReport.model_validate_json(path.read_text()).per_agent, **per}
    report = EvalReport(prompt_hash=h, runs=runs, per_agent=per,
                        incomplete=any(s.incomplete for s in per.values()))
    path.write_text(report.model_dump_json(indent=2))
    return report


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="evals.run_evals")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--agents", nargs="+", choices=list(AGENTS), default=list(AGENTS))
    r.add_argument("--runs", type=int, default=3)
    sub.add_parser("promote")
    args = ap.parse_args(argv)
    if args.cmd == "promote":
        return 0 if promote() else 1
    from agents.cli.run import MISSING_KEY
    if not os.environ.get("OPENAI_API_KEY"):  # before any Spark or LLM construction
        print(MISSING_KEY, file=sys.stderr)
        return 2
    rep = run(args.agents, args.runs)
    print(rep.model_dump_json(indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())

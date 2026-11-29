"""Layered agent evaluation: deterministic checks first, an LLM judge only for rationale quality.

    python -m evals.run_evals run [--agents dq schema classify gold] [--runs 3]
    python -m evals.run_evals promote      # make eval-promote

Layers: format compliance (the structured call validated), field-scoped canaries, DQ recall on planted
fixtures, schema type/format accuracy, classification accuracy against the hand-labelled golden file.
Each agent is run `runs` times with a fresh LLM cache so consistency across runs is real. Results go to
`evals/results/<prompt_hash>.json`; `promote` copies them to `baseline.json` only when `promote_ok`.
Judge failures never raise (see evals/judge.py). Real runs need OPENAI_API_KEY (same message and exit
code as agents.cli).
"""
from __future__ import annotations

import argparse
import csv
import json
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
from pydantic import BaseModel

from agents.render import PROMPTS_DIR, load_prompt, prompt_hash, render
from pipeline.silver.contracts import Rule

EVALS_DIR = Path(__file__).resolve().parent
FIXTURES = EVALS_DIR / "fixtures"
RESULTS = EVALS_DIR / "results"
GOLDEN = FIXTURES / "classify" / "golden.csv"
CANARIES = EVALS_DIR / "canaries.yml"
RECALL_COVERAGE = 0.80
MAX_DROP = 0.02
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
    notes: list[str] = []

    @property
    def primary(self) -> float | None:
        return self.recall if self.recall is not None else self.accuracy


class EvalReport(BaseModel):
    prompt_hash: str
    runs: int
    per_agent: dict[str, AgentScore]


# -- fixtures / config ------------------------------------------------------------------------
def load_planted(path: Path = FIXTURES / "dq" / "expected.yml") -> dict[str, list[Planted]]:
    data = yaml.safe_load(Path(path).read_text()) or {}
    return {name: [Planted(p["id"], [int(r) for r in p["row_ids"]], p["level"]) for p in items]
            for name, items in data.items()}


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
    """Dry-run every rule on the fixture (agents.tools, same code as `test_rule`) and compare its
    affected row ids with the planted ones. A rule that cannot run catches nothing."""
    from agents.profiler import VIEW
    from agents.tools import rule_affected_ids
    spark = fixture_df.sparkSession
    fixture_df.createOrReplaceTempView(VIEW)
    affected: dict[str, set[str]] = {}
    try:
        for r in rules:
            try:
                affected[r.id] = rule_affected_ids(spark, None, r, id_column)
            except Exception:  # invalid / non-runnable rule: it catches nothing
                affected[r.id] = set()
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
    from agents.classify_agent import CategoryBatch, DescriptionBatch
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
    """Zero canary failures everywhere; and, with a baseline, no agent's primary score drops by more
    than 0.02 (a baseline agent missing from the report, or no longer evaluated, blocks promotion)."""
    if any(s.canary_failures for s in report.per_agent.values()):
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
        print("not promoted: canary failure or score drop > 0.02 versus baseline", file=sys.stderr)
        return False
    base_path.write_text(report.model_dump_json(indent=2))
    print(f"promoted {src.name} to baseline.json")
    return True


# -- running the agents -----------------------------------------------------------------------
class _Run:
    """One agent's measurements across runs."""

    def __init__(self):
        self.calls = self.ok = 0
        self.latencies: list[float] = []
        self.signatures: list[str] = []
        self.scores: list[float] = []
        self.canaries: list[str] = []
        self.judged = self.judged_pass = 0
        self.cost = 0.0

    def call(self, llm, messages, schema, agent):
        self.calls += 1
        t = time.monotonic()
        try:
            out = llm.call_json(messages, schema, agent=agent, proposal_id=None)
        except Exception:
            return None
        self.latencies.append((time.monotonic() - t) * 1000)
        self.ok += 1
        return out

    def score(self, accuracy: bool, notes: list[str]) -> AgentScore:
        mode = Counter(self.signatures).most_common(1)[0][1] / len(self.signatures) if self.signatures else None
        mean = round(sum(self.scores) / len(self.scores), 4) if self.scores else None
        return AgentScore(
            accuracy=mean if accuracy else None, recall=None if accuracy else mean,
            format_compliance=round(self.ok / self.calls, 4) if self.calls else None,
            consistency=round(mode, 4) if mode is not None else None,
            latency_ms_p50=round(statistics.median(self.latencies), 1) if self.latencies else None,
            cost_usd=round(self.cost, 6), canary_failures=sorted(set(self.canaries)),
            judge_pass_rate=round(self.judged_pass / self.judged, 4) if self.judged else None, notes=notes)


def _csv_view(spark, path: Path):
    from agents import profiler
    df = spark.read.csv(str(path), header=True, inferSchema=False)
    df.createOrReplaceTempView(profiler.VIEW)
    profiler._MASKED.pop(profiler.VIEW, None)  # synthetic data: nothing is masked
    return df


def _contract_text(expected: dict) -> str:
    cols = [{"name": n, "type": spec["type"]} for n, spec in expected["columns"].items()]
    return yaml.safe_dump({"columns": cols}, sort_keys=False)


def _fresh_llm(tier, make_chat, tmp: Path, tag: str):
    from agents import state_db
    from agents.graph import _cap
    from agents.llm import LLM
    return LLM(tier, state_db.connect(tmp / f"{tag}.db"), _cap(), chat_factory=make_chat)


def _eval_dq(runs, make_chat, spark, tmp, fixtures, canaries) -> AgentScore:
    from agents.dq_agent import DQProposal, rule_catalog
    from agents.profiler import profile
    from agents.graph import _cap  # noqa: F401
    from evals.judge import judge
    from pipeline.alerts import load_thresholds
    from pipeline.settings import get_settings
    expected = yaml.safe_load((FIXTURES / "schema" / "expected.yml").read_text())
    planted = load_planted()
    threshold = str(load_thresholds(get_settings().config_dir / "thresholds.yml")["quarantine_rate_fail"])
    m = _Run()
    for name in fixtures:
        df = _csv_view(spark, FIXTURES / "dq" / f"{name}.csv")
        ctx = {"quarantine_rate_fail": threshold, "profile": profile(spark).model_dump_json(indent=2),
               "rule_catalog": rule_catalog(), "contract": _contract_text(expected),
               "existing_rules": "rules: []\n",
               "output_schema": json.dumps(DQProposal.model_json_schema(), indent=2)}
        prompt = render(load_prompt("dq", "generate"), **ctx)
        spark.catalog.dropTempView("bronze_agent")
        for i in range(runs):
            llm = _fresh_llm(TIERS["dq"], make_chat, tmp, f"dq-{name}-{i}")
            out = m.call(llm, [HumanMessage(content=prompt)], DQProposal, "eval_dq")
            m.cost += llm._spent
            if out is None:
                m.scores.append(0.0)
                m.signatures.append(f"{name}:failed")
                continue
            caught = score_dq_recall(out.rules, df, planted[name])
            m.scores.append(sum(caught.values()) / len(caught))
            m.signatures.append(name + json.dumps(sorted((r.type, r.action, tuple(r.columns)) for r in out.rules)))
            m.canaries += check_canaries("dq", out, canaries)
            findings = json.dumps([f.model_dump() for f in out.findings])
            judge_llm = _fresh_llm("judge", make_chat, tmp, f"dqj-{name}-{i}")
            for r in out.rules[:JUDGED_RULES]:
                v = judge(r.why, findings, judge_llm)
                m.judged += 1
                m.judged_pass += v.passed
            m.cost += judge_llm._spent
    return m.score(accuracy=False, notes=[])


def _eval_schema(runs, make_chat, spark, tmp, canaries) -> AgentScore:
    from agents.profiler import profile
    from agents.schema_agent import SchemaProposal
    from pipeline.silver.contracts import SemanticType
    expected = yaml.safe_load((FIXTURES / "schema" / "expected.yml").read_text())
    _csv_view(spark, FIXTURES / expected["fixture"])
    ctx = {"profile": profile(spark).model_dump_json(indent=2), "semantic_types": ", ".join(get_args(SemanticType)),
           "output_schema": json.dumps(SchemaProposal.model_json_schema(), indent=2)}
    spark.catalog.dropTempView("bronze_agent")
    prompt = render(load_prompt("schema", "generate"), **ctx)
    m = _Run()
    for i in range(runs):
        llm = _fresh_llm(TIERS["schema"], make_chat, tmp, f"schema-{i}")
        out = m.call(llm, [HumanMessage(content=prompt)], SchemaProposal, "eval_schema")
        m.cost += llm._spent
        if out is None:
            m.scores.append(0.0)
            m.signatures.append("failed")
            continue
        got = {c.name: c for c in out.contract.columns}
        checks = []
        for col, spec in expected["columns"].items():
            c = got.get(col)
            checks.append(c is not None and c.type == spec["type"])
            if "formats" in spec:
                checks.append(c is not None and set(spec["formats"]) <= set(c.formats))
        m.scores.append(sum(checks) / len(checks))
        m.signatures.append(json.dumps(sorted((c.name, c.type) for c in out.contract.columns)))
    return m.score(accuracy=True, notes=[])


def _eval_classify(runs, make_chat, tmp, settings, golden, canaries) -> AgentScore:
    from agents import classify_agent as C
    rows = [g for g in golden if g.kind in ("category", "description", "injection")]
    if not rows:
        return AgentScore(notes=["not evaluated: evals/fixtures/classify/golden.csv has no labelled rows"])
    try:
        labels = C.load_labels(settings)
    except C.LabelsMissing:
        return AgentScore(notes=["not evaluated: config/labels.yml is not approved yet"])
    m = _Run()
    for i in range(runs):
        llm = _fresh_llm(TIERS["classify"], make_chat, tmp, f"classify-{i}")
        preds_by_task: dict[str, dict[str, str]] = {"category": {}, "description": {}}
        sig = []
        for task, kinds in (("category", ("category",)), ("description", ("description", "injection"))):
            sub = [g for g in rows if g.kind in kinds]
            for j in range(0, len(sub), 50):
                batch = sub[j:j + 50]
                items = [C.Item(key=g.key, text=g.text) for g in batch]
                prompt = C.render_prompt(task, labels, items)
                out = m.call(llm, [HumanMessage(content=prompt)], C.BATCH[task], "eval_classify")
                if out is None:
                    continue
                by_key = {C.esc_key(g.key): g.key for g in batch}
                for it in out.items:
                    key = by_key.get(it.key)
                    if key is not None:
                        preds_by_task[task][key] = it.label if task == "category" else it.inferred_category
                m.canaries += check_canaries("classify", out, canaries)
        m.cost += llm._spent
        gold = {g.key: g.label for g in rows}
        preds = {**preds_by_task["category"], **preds_by_task["description"]}
        m.scores.append(score_classification(preds, gold) or 0.0)
        sig = sorted(preds.items())
        m.signatures.append(json.dumps(sig))
    return m.score(accuracy=True, notes=[])


def run(agents: list[str], runs: int = 3, *, chat_factory: Callable | None = None,
        results_dir: Path | None = None, spark=None, settings=None, dq_fixtures: list[str] | None = None,
        golden_path: Path = GOLDEN) -> EvalReport:
    """Run the selected agents `runs` times each and write `<results_dir>/<prompt_hash>.json`.
    `chat_factory` (tests only) replaces the real OpenAI chat model for candidate and judge alike."""
    from pipeline.settings import get_settings
    settings = settings or get_settings()
    golden = load_golden(golden_path)
    canaries, notes = resolve_canaries(load_canaries(), golden)
    if spark is None and any(a in ("schema", "dq") for a in agents):
        from pipeline.spark import get_spark
        spark = get_spark(settings, app="evals")
    per: dict[str, AgentScore] = {}
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        for a in agents:
            if a == "dq":
                per[a] = _eval_dq(runs, chat_factory, spark, tmp, dq_fixtures or sorted(load_planted()), canaries)
            elif a == "schema":
                per[a] = _eval_schema(runs, chat_factory, spark, tmp, canaries)
            elif a == "classify":
                per[a] = _eval_classify(runs, chat_factory, tmp, settings, golden, canaries)
            elif a == "gold":
                per[a] = AgentScore(notes=["not evaluated: no gold fixtures are defined"])
            else:
                raise ValueError(f"unknown agent {a!r}")
    if "classify" in per:
        per["classify"].notes += notes
    report = EvalReport(prompt_hash=current_prompt_hash(), runs=runs, per_agent=per)
    out_dir = Path(results_dir or RESULTS)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / f"{report.prompt_hash}.json").write_text(report.model_dump_json(indent=2))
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
    from agents.cli import MISSING_KEY
    if not os.environ.get("OPENAI_API_KEY"):  # before any Spark or LLM construction
        print(MISSING_KEY, file=sys.stderr)
        return 2
    rep = run(args.agents, args.runs)
    print(rep.model_dump_json(indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Classification agent: batched, cached LLM mapping of categories, descriptions and notes templates.

A plain function pipeline (no graph). Approved results live in the state db (`category_map`,
`enrichment`) and are exported to committed seed CSVs that the silver engine joins.

PII: the text sent to the LLM comes ONLY from the PII-masked view (`masked_bronze`). The KEY is
computed from RAW bronze with the exact silver expressions (`normalize_text_col`,
`normalized_hash_col`, `template_col` + `entity_values`), so seeds join. Both are produced from the
same rows by joining raw-derived keys to the masked view on the bronze lineage columns
(`_source_file`, `_source_row`), which `masked_bronze(keep_lineage=...)` passes through.
Notes seeds store the template of the REDACTED text, so no raw PII reaches a committed seed.

Auto-approve: confidence >= 0.9 AND label in the label set AND key not previously mapped. A result
that differs from an existing mapping is always queued for a human.
"""
from __future__ import annotations

import argparse
import csv
import html
import json
import logging
import os
import re
import sys
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import yaml
from langchain_core.messages import HumanMessage
from pydantic import BaseModel
from pyspark.sql import functions as F

from agents.core import state_db
from agents.core.llm import cost_cap
from agents.evidence.profiler import VIEW, masked_bronze, resolve_pii
from agents.core.render import load_prompt, render
from pipeline.silver.contracts import SchemaContract, load_contract
from pipeline.silver.engine import resolve_aliases
from pipeline.silver.enrich import entity_values
from pipeline.common.text import normalize_text_col, normalized_hash_col, template_col

log = logging.getLogger(__name__)

Task = Literal["category", "description", "notes"]
AGENT = "classify"
BRONZE_TABLE = "bronze.tickets"
CATEGORY_COLUMN = "category"
LINEAGE = ("_source_file", "_source_row")
SEEDS = {"description": "description_enrichment", "notes": "notes_enrichment"}  # contract enrichment seeds
AUTO_APPROVE_MIN = 0.9
MAX_TEXT_CHARS = 500
DEFAULT_URGENCY = ["low", "normal", "high", "critical"]
DEFAULT_NOTES_STATUS = ["resolved", "pending_vendor", "scheduled", "not_reproduced", "duplicate_claim", "other"]
QUEUE_FIELDS = ["task", "key", "text", "proposed", "confidence", "current", "reason", "decision"]
PRIMARY = {"category": "label", "description": "inferred_category", "notes": "notes_implied_status"}


class LabelsMissing(Exception):
    pass


class Labels(BaseModel):
    categories: list[dict]
    urgency: list[str]
    notes_status: list[str]

    @property
    def names(self) -> list[str]:
        return [c["name"] for c in self.categories]

    def allowed(self, task: Task) -> dict[str, list[str]]:
        """payload field -> allowed values, for the constrained fields of a task."""
        if task == "category":
            return {"label": self.names}
        if task == "description":
            return {"inferred_category": self.names, "urgency_signal": self.urgency}
        return {"notes_implied_status": self.notes_status}


class Item(BaseModel):
    key: str
    text: str
    template: str | None = None  # notes: template of the redacted text (what the seed stores)


# -- structured outputs (all fields required: strict json_schema) ---------------------------
class CategoryOut(BaseModel):
    key: str
    label: str
    confidence: float


class DescriptionOut(BaseModel):
    key: str
    inferred_category: str
    urgency_signal: str
    location_floor: str | None
    location_area: str | None
    confidence: float


class NotesOut(BaseModel):
    key: str
    notes_implied_status: str
    confidence: float


class CategoryBatch(BaseModel):
    items: list[CategoryOut]


class DescriptionBatch(BaseModel):
    items: list[DescriptionOut]


class NotesBatch(BaseModel):
    items: list[NotesOut]


class TaxonomyCategory(BaseModel):
    name: str
    definition: str


class Taxonomy(BaseModel):
    categories: list[TaxonomyCategory]


BATCH = {"category": CategoryBatch, "description": DescriptionBatch, "notes": NotesBatch}
OUTPUT_DOC = {
    "category": 'JSON {"items": [{"key": str, "label": str, "confidence": float}]}',
    "description": 'JSON {"items": [{"key": str, "inferred_category": str, "urgency_signal": str, '
                   '"location_floor": str|null, "location_area": str|null, "confidence": float}]}',
    "notes": 'JSON {"items": [{"key": str, "notes_implied_status": str, "confidence": float}]}',
}


@dataclass
class ClassifyReport:
    n_distinct: int = 0
    n_cached: int = 0
    n_called: int = 0
    n_auto: int = 0
    n_queued: int = 0
    n_rejected_label: int = 0
    n_omitted: int = 0
    cost_usd: float = 0.0


# -- labels ---------------------------------------------------------------------------------
def load_labels(settings) -> Labels:
    path = Path(settings.labels_path)
    data = yaml.safe_load(path.read_text()) if path.exists() else None
    if not data or not data.get("categories"):
        raise LabelsMissing(f"{path} is missing or an empty placeholder: run propose_taxonomy and approve it first")
    return Labels.model_validate(data)


# -- prompts --------------------------------------------------------------------------------
def _braces(s: str) -> str:
    """Neutralise `{`/`}` so ticket text can never form a `{{token}}` that render() would reject."""
    return s.replace("{", "&#123;").replace("}", "&#125;")


def esc_key(key: str) -> str:
    return _braces(html.escape(key, quote=True))


def render_items(items: list[Item]) -> str:
    """Items as data: `<`, `>`, `&`, braces (and quotes in the key) are escaped, so no item can
    close its tag or inject a template placeholder."""
    return "\n".join(
        f'<item key="{esc_key(i.key)}">{_braces(html.escape(i.text[:MAX_TEXT_CHARS], quote=False))}</item>'
        for i in items)


def _label_block(labels: Labels, task: Task) -> str:
    if task == "notes":
        return "\n".join(f"- {s}" for s in labels.notes_status)
    cats = "\n".join(f"- {c['name']}: {c.get('definition', '')}" for c in labels.categories)
    if task == "category":
        return cats
    return f"Categories:\n{cats}\n\nUrgency values:\n" + "\n".join(f"- {u}" for u in labels.urgency)


def render_prompt(task: Task, labels: Labels, items: list[Item]) -> str:
    return render(load_prompt(AGENT, task), labels=_label_block(labels, task),
                  output_schema=OUTPUT_DOC[task], items=render_items(items))


# -- distinct keys + redacted text ----------------------------------------------------------
def _source_column(contract: SchemaContract, task: Task) -> tuple[str, str]:
    """(source column, key kind) for a task, from the contract's enrichment specs."""
    if task == "category":
        if CATEGORY_COLUMN not in {c.name for c in contract.columns}:
            raise ValueError(f"contract has no {CATEGORY_COLUMN!r} column")
        return CATEGORY_COLUMN, "normalized"
    spec = next((e for e in contract.enrichments if e.seed == SEEDS[task]), None)
    if spec is None:
        raise ValueError(f"contract declares no enrichment for seed {SEEDS[task]!r}")
    return spec.source_column, spec.key_kind


def distinct_items(spark, settings, task: Task) -> list[Item]:
    """Distinct keys (from raw bronze, as silver computes them) paired with PII-redacted text."""
    contract = load_contract(settings.contract_path, settings.wiring_path)
    column, kind = _source_column(contract, task)
    pii, free = resolve_pii(settings.contract_path, None, spark.table(BRONZE_TABLE).columns)
    raw = resolve_aliases(spark.table(BRONZE_TABLE), contract)
    ev = entity_values(raw, contract)
    masked_bronze_df = masked_bronze(spark, pii, BRONZE_TABLE, text_columns=free, keep_lineage=LINEAGE)
    masked = resolve_aliases(masked_bronze_df, contract)
    src, msk = F.col(column), F.col(column)
    if kind == "normalized":
        key, text, tmpl = normalize_text_col(src), normalize_text_col(msk), F.lit(None).cast("string")
    elif kind == "normalized_hash":
        key, text, tmpl = normalized_hash_col(src), msk, F.lit(None).cast("string")
    else:
        key, text, tmpl = F.sha2(template_col(src, ev), 256), msk, template_col(msk, ev)
    lin = list(LINEAGE)
    left = raw.where(normalize_text_col(src) != "").select(*lin, key.alias("_k"))
    right = masked.select(*lin, text.alias("_t"), tmpl.alias("_tm"))
    try:
        rows = (left.join(right, lin).where(F.col("_k").isNotNull())
                .groupBy("_k").agg(F.min("_t").alias("_t"), F.min("_tm").alias("_tm")).collect())
    finally:  # the shared agent view must not keep lineage columns
        masked_bronze_df.drop(*LINEAGE).createOrReplaceTempView(VIEW)
    items = []
    for r in sorted(rows, key=lambda r: r["_k"]):
        if kind == "normalized" and r["_t"] != r["_k"]:
            log.warning("category value changed by PII masking; skipped")  # value is not logged
            continue
        items.append(Item(key=r["_k"], text=r["_t"] or "", template=r["_tm"]))
    return items


# -- state helpers --------------------------------------------------------------------------
def _sql(conn, sql, params=()):
    return state_db._x(conn, sql, params)


def _existing(conn, task: Task) -> dict[str, dict]:
    if task == "category":
        rows = _sql(conn, "SELECT raw_value, canonical, confidence FROM category_map").fetchall()
        return {r["raw_value"]: {"label": r["canonical"]} for r in rows}
    rows = _sql(conn, "SELECT key, payload_json FROM enrichment WHERE task=%s", (task,)).fetchall()
    return {r["key"]: json.loads(r["payload_json"]) for r in rows}


def _store(conn, task: Task, key: str, payload: dict, confidence: float, by: str) -> None:
    if task == "category":
        _sql(conn, "INSERT INTO category_map(raw_value, canonical, confidence, approved_by, task) "
                   "VALUES (%s,%s,%s,%s,%s) ON CONFLICT (raw_value) DO UPDATE SET canonical=excluded.canonical, "
                   "confidence=excluded.confidence, approved_by=excluded.approved_by, task=excluded.task", (key, payload["label"], confidence, by, task))
    else:
        _sql(conn, "INSERT INTO enrichment(key, task, payload_json, confidence, approved_by) "
                   "VALUES (%s,%s,%s,%s,%s) ON CONFLICT (task, key) DO UPDATE SET payload_json=excluded.payload_json, "
                   "confidence=excluded.confidence, approved_by=excluded.approved_by", (key, task, json.dumps(payload, sort_keys=True), confidence, by))


def _payload(task: Task, out: BaseModel, item: Item) -> dict:
    p = out.model_dump(exclude={"key", "confidence"})
    if task == "notes":
        p["template"] = item.template
    return p


FREE_TEXT_MAX = 40
_FREE_TEXT_OK = re.compile(r"[A-Za-z0-9 .,'/&-]+")
FREE_TEXT_FIELDS = {"description": ("location_floor", "location_area")}


def _sanitize_free_text(task: Task, payload: dict, source: str) -> bool:
    """Null every free-text field that is too long, has odd characters or is not in the source
    text. Returns True if any was nulled (the item must then be queued)."""
    nulled = False
    low = source.lower()
    for f in FREE_TEXT_FIELDS.get(task, ()):
        v = payload.get(f)
        if v is None:
            continue
        v = str(v)
        if len(v) > FREE_TEXT_MAX or not _FREE_TEXT_OK.fullmatch(v) or v.lower() not in low:
            payload[f] = None
            nulled = True
    return nulled


def _in_set(task: Task, labels: Labels, payload: dict) -> bool:
    return all(payload.get(f) in allowed for f, allowed in labels.allowed(task).items())


# -- queue ----------------------------------------------------------------------------------
_QUEUED_DDL = ("CREATE TABLE IF NOT EXISTS classify_queued(task text, key text, proposed text, "
               "confidence double precision, PRIMARY KEY(task, key))")


def _record_queued(conn, rows: list[dict]) -> None:
    """The trusted record of what was queued; apply_queue only honours (task, key) pairs found here."""
    _sql(conn, _QUEUED_DDL)
    for r in rows:
        _sql(conn, "INSERT INTO classify_queued VALUES (%s,%s,%s,%s) ON CONFLICT (task, key) DO UPDATE "
             "SET proposed=excluded.proposed, confidence=excluded.confidence",
             (r["task"], r["key"], r["proposed"], r["confidence"]))


def queue_path(settings, task: Task) -> Path:
    return Path(settings.root) / "proposals" / "classify" / f"queue_{task}.csv"


_FORMULA = ("=", "+", "-", "@", "\t", "\r")


def _fence(v) -> str:
    """CSV formula-injection guard: prefix a risky leading char with `'`."""
    v = "" if v is None else str(v)
    return "'" + v if v.startswith(_FORMULA + ("'",)) else v


def _unfence(v: str) -> str:
    """Exact inverse of _fence: drop one leading `'`."""
    return v[1:] if v.startswith("'") else v


def _write_queue(path: Path, new: list[dict], settled: set[str]) -> None:
    """Merge new rows over still-undecided older rows (decided or already-stored keys drop out)."""
    old = []
    if path.exists():
        with path.open(newline="", encoding="utf-8") as f:
            old = [{k: _unfence(v or "") for k, v in r.items()} for r in csv.DictReader(f)]
        old = [r for r in old if not r["decision"] and r["key"] not in settled]
    merged = {r["key"]: r for r in old}
    merged.update({r["key"]: r for r in new})
    if not merged:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=QUEUE_FIELDS, lineterminator="\n")
        w.writeheader()
        w.writerows({f: _fence(merged[k][f]) for f in QUEUE_FIELDS} for k in sorted(merged))


def apply_queue(path: Path, conn, by: str, labels: Labels | None = None) -> int:
    """Ingest a filled queue CSV: `approve` stores the proposal, a label stores that label
    instead (validated against `labels`), `reject`/empty store nothing. Returns rows stored."""
    with Path(path).open(newline="", encoding="utf-8") as f:
        rows = [{k: _unfence(v or "") for k, v in r.items()} for r in csv.DictReader(f)]
    plan = []
    _sql(conn, _QUEUED_DDL)
    trusted = {(r["task"], r["key"]): r for r in _sql(conn, "SELECT * FROM classify_queued").fetchall()}
    skipped = 0
    for r in rows:
        d = (r["decision"] or "").strip()
        if not d or d.lower() == "reject":
            continue
        task: Task = r["task"]
        known = trusted.get((task, r["key"]))
        if known is None:
            skipped += 1
            continue
        payload = json.loads(known["proposed"])  # never the CSV's own copy
        if d.lower() != "approve":
            if labels is None:
                raise ValueError("labels are required to apply a label override")
            if d not in labels.allowed(task)[PRIMARY[task]]:
                raise ValueError(f"decision {d!r} for {r['key']!r} is not in the label set")
            payload[PRIMARY[task]] = d
        plan.append((task, r["key"], payload, float(known["confidence"] or 0)))
    if skipped:
        log.warning("apply_queue: skipped %d row(s) whose (task, key) was never queued", skipped)
    for task, key, payload, conf in plan:  # validate everything first, then write
        _store(conn, task, key, payload, conf, by)
        _sql(conn, "DELETE FROM classify_queued WHERE task=%s AND key=%s", (task, key))
    return len(plan)


# -- classify -------------------------------------------------------------------------------
def classify(task: Task, spark, llm, conn, settings, batch_size: int = 50, max_workers: int = 4,
             refresh: bool = False) -> ClassifyReport:
    """Classify the distinct keys of `task`. `refresh=True` re-asks for keys already stored; any
    result differing from the stored one is queued, never auto-applied."""
    labels = load_labels(settings)
    items = distinct_items(spark, settings, task)
    existing = _existing(conn, task)
    rep = ClassifyReport(n_distinct=len(items))
    todo = [i for i in items if refresh or i.key not in existing]
    rep.n_cached = len(items) - len(todo) if not refresh else 0
    if not todo:
        return rep
    pid = state_db.create_proposal(conn, AGENT, f"classify-{task}")
    batches = [todo[i:i + batch_size] for i in range(0, len(todo), batch_size)]
    schema = BATCH[task]

    def ask(batch: list[Item]):
        msg = HumanMessage(content=render_prompt(task, labels, batch))
        return batch, llm.call_json([msg], schema, agent=AGENT, proposal_id=pid)

    queued: list[dict] = []
    error: BaseException | None = None
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = [pool.submit(ask, b) for b in batches]
        for fut in as_completed(futures):
            try:
                batch, res = fut.result()
            except Exception as e:  # keep finished batches; re-raise the first failure at the end
                error = error or e
                continue
            rep.n_called += 1
            # Keys go out escaped; models often echo them unescaped (`'` for `&#x27;`), so match either form.
            by_key = {esc_key(i.key): i for i in batch}
            by_raw = {i.key: i for i in batch}
            seen: set[str] = set()
            for out in res.items:
                item = by_key.get(out.key) or by_raw.get(html.unescape(out.key))
                if item is not None and item.key in seen:
                    continue  # duplicate key in one response: first answer wins
                if item is not None:
                    seen.add(item.key)
                if item is None:
                    log.warning("model returned an unknown item key; ignored")
                    continue
                payload = _payload(task, out, item)
                if not _in_set(task, labels, payload) or not 0.0 <= out.confidence <= 1.0:
                    rep.n_rejected_label += 1
                    log.warning("task=%s: label outside the label set or bad confidence; rejected (key=%s)",
                                task, item.key[:16])
                    continue
                sanitized = _sanitize_free_text(task, payload, item.text)
                current = existing.get(item.key)
                if current is not None and current == payload:
                    rep.n_cached += 1
                    continue
                if current is None and out.confidence >= AUTO_APPROVE_MIN and not sanitized:
                    _store(conn, task, item.key, payload, out.confidence, "auto")
                    rep.n_auto += 1
                    continue
                reason = ("changes existing mapping" if current is not None
                          else "free-text field failed validation (nulled)" if sanitized
                          else f"confidence below {AUTO_APPROVE_MIN}")
                queued.append({"task": task, "key": item.key, "text": item.text,
                               "proposed": json.dumps(payload, sort_keys=True), "confidence": out.confidence,
                               "current": json.dumps(current, sort_keys=True) if current is not None else "",
                               "reason": reason, "decision": ""})
                rep.n_queued += 1
            omitted = len(batch) - len(seen)
            if omitted:
                rep.n_omitted += omitted
                log.warning("task=%s: model omitted %d item(s); they stay unclassified until the next run",
                            task, omitted)
    if task == "category":  # the queue's `current` for categories is just the label
        for q in queued:
            if q["current"]:
                q["current"] = json.loads(q["current"])["label"]
    _record_queued(conn, queued)
    stored = set(_existing(conn, task)) if not refresh else set()
    _write_queue(queue_path(settings, task), queued, stored)
    rep.cost_usd = state_db.run_cost(conn, pid)
    if rep.n_auto:  # silver reads the seed CSVs, not the db: publish auto-approvals now
        export_seeds(conn, settings.seeds_dir)
    if error:
        state_db.set_proposal(conn, pid, status="needs_human", reason=f"batch failed: {type(error).__name__}")
        raise error
    unanswered = rep.n_omitted + rep.n_rejected_label  # neither stored nor queued
    if rep.n_queued:
        state_db.set_proposal(conn, pid, status="needs_human", summary_path=str(queue_path(settings, task)))
    elif unanswered:  # not approved, so the next `make agents` asks for these keys again
        state_db.set_proposal(conn, pid, status="proposed",
                              reason=f"incomplete: {unanswered} item(s) unanswered or rejected; re-run to retry")
    else:
        state_db.set_proposal(conn, pid, status="approved", approved_by="auto")
    return rep


# -- taxonomy -------------------------------------------------------------------------------
def propose_taxonomy(spark, llm, conn, settings) -> str:
    """One call over all distinct categories; writes proposals/classify/taxonomy_<id>.yml and
    leaves the proposal `needs_human`. `approve_taxonomy` copies it to config/agent/labels.yml."""
    items = distinct_items(spark, settings, "category")
    pid = state_db.create_proposal(conn, AGENT, "classify-taxonomy")
    prompt = render(load_prompt(AGENT, "taxonomy"),
                    output_schema='JSON {"categories": [{"name": str, "definition": str}]}',
                    items=render_items(items))
    tax = llm.call_json([HumanMessage(content=prompt)], Taxonomy, agent=AGENT, proposal_id=pid)
    flags = [] if 7 <= len(tax.categories) <= 13 else [f"{len(tax.categories)} categories (expected 10 +/- 3)"]
    doc = {"categories": [c.model_dump() for c in tax.categories],
           "urgency": DEFAULT_URGENCY, "notes_status": DEFAULT_NOTES_STATUS}
    path = Path(settings.root) / "proposals" / "classify" / f"taxonomy_{pid}.yml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
    state_db.set_proposal(conn, pid, status="needs_human", artifact_path=str(path),
                          risk_flags_json=json.dumps(flags))
    return pid


def approve_taxonomy(conn, proposal_id: str, settings, by: str) -> Path:
    prop = next(p for p in state_db.list_proposals(conn) if p["id"] == proposal_id)
    if prop["kind"] != "classify-taxonomy" or prop["status"] != "needs_human":
        raise ValueError(f"{proposal_id} is not a pending taxonomy proposal")
    out = Path(settings.labels_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(Path(prop["artifact_path"]).read_text(encoding="utf-8"), encoding="utf-8")
    state_db.set_proposal(conn, proposal_id, status="approved", approved_by=by,
                          decided_at=datetime.now(timezone.utc).isoformat())
    return out


# -- seeds ----------------------------------------------------------------------------------
def _write_csv(path: Path, header: list[str], rows: list[list]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        w.writerows([["" if v is None else v for v in r] for r in rows])


def export_seeds(conn, seeds_dir: Path) -> None:
    """Write the three seed CSVs, sorted by key so diffs are stable."""
    seeds_dir = Path(seeds_dir)
    cm = _sql(conn, "SELECT raw_value, canonical, confidence, approved_by FROM category_map ORDER BY raw_value").fetchall()
    _write_csv(seeds_dir / "category_map.csv", ["raw_value", "canonical", "confidence", "approved_by"],
               [list(r.values()) for r in cm])
    for task, name, key_col, cols in (
        ("description", "description_enrichment.csv", "description_hash",
         ["inferred_category", "urgency_signal", "location_floor", "location_area"]),
        ("notes", "notes_enrichment.csv", "template_hash", ["template", "notes_implied_status"]),
    ):
        rows = _sql(conn, "SELECT key, payload_json, confidence, approved_by FROM enrichment WHERE task=%s "
                          "ORDER BY key", (task,)).fetchall()
        body = []
        for r in rows:
            p = json.loads(r["payload_json"])
            tail = [r["confidence"], r["approved_by"]] if task == "description" else [r["approved_by"]]
            body.append([r["key"], *[p.get(c) for c in cols], *tail])
        header = [key_col, *cols, *(["confidence", "approved_by"] if task == "description" else ["approved_by"])]
        _write_csv(seeds_dir / name, header, body)


# -- minimal CLI (Task 20 builds the unified agents CLI) ------------------------------------
def main(argv: list[str] | None = None) -> int:
    from agents.core.llm import LLM
    from pipeline.common.settings import get_settings
    from pipeline.common.spark import LazySpark

    ap = argparse.ArgumentParser(prog="agents.silver.classify")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("taxonomy")
    p_run = sub.add_parser("run")
    p_run.add_argument("task", choices=["category", "description", "notes"])
    p_run.add_argument("--refresh", action="store_true")
    p_ap = sub.add_parser("approve-taxonomy")
    p_ap.add_argument("id")
    p_q = sub.add_parser("apply")
    p_q.add_argument("file")
    p_q.add_argument("--by", default="human")
    args = ap.parse_args(argv)
    settings = get_settings()
    try:
        conn = state_db.connect(settings)
    except state_db.StateStoreUnavailable:
        print(state_db.UNAVAILABLE, file=sys.stderr)
        return 2
    if args.cmd in ("taxonomy", "run"):
        llm = LLM("cheap", conn, cost_cap_usd=cost_cap())
        spark = LazySpark(settings, "classify_agent")
        if args.cmd == "taxonomy":
            print(propose_taxonomy(spark, llm, conn, settings))
        else:
            print(classify(args.task, spark, llm, conn, settings, refresh=args.refresh))
    elif args.cmd == "approve-taxonomy":
        print(approve_taxonomy(conn, args.id, settings, by=os.environ.get("USER", "human")))
    else:
        n = apply_queue(Path(args.file), conn, args.by, labels=load_labels(settings))
        export_seeds(conn, settings.seeds_dir)
        print(f"applied {n} decisions; seeds exported to {settings.seeds_dir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

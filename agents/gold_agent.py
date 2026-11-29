"""Gold design agent: proposes new dbt models (marts/dims) on top of silver.

LLM-written dbt SQL runs with the pipeline's write permissions, so validation is a security guard
first: every model must be a single SELECT/WITH body whose only Jinja is `ref()`, `source('silver', ..)`
and the project's `dim_key()` macro; no raw `silver.`/`bronze.`/`meta.` table names, no DDL/DML,
no hooks, no column the silver contract tags `sensitivity: pii` (read from the contract, never
hard-coded; `submitted_by` is always forbidden too). Only then is the proposal built by dbt in a
throwaway `dbt/models/proposals/` workspace (schema `gold_proposal`), removed in a `finally`.

Error strings are fed back to the LLM and shown to the approver, so they carry model names, check
names and dbt node names only, never data. Spark is created lazily: building the spec, rendering and
promoting never start Spark.

Promote copies each model into `dbt/models/gold/`. A name that already exists there is promoted as
`agent_<name>` (refs inside the proposal follow the rename); if that also exists the proposal is
rejected. Files are created exclusively, so nothing is ever overwritten. The proposal YAML is NOT
merged into `gold/schema.yml` (rewriting a hand-curated file would drop its comments and could
clobber it); it is written as a separate `schema_agent_<hash>.yml`, which dbt reads like any schema
file. The artifact lists every collision for the approver.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import re
import shutil
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import yaml
from pydantic import BaseModel

from agents.graph import AgentSpec
from agents.profiler import masked_bronze, profile, resolve_pii
from agents.registry import register
from agents.tools import make_tools
from pipeline.gold import run_dbt
from pipeline.settings import Settings
from pipeline.silver.contracts import load_contract
from pipeline.spark import LazySpark

SILVER_TABLE = "silver.tickets"
CONTRACT_FILE = "silver_schema.yml"
DOMAIN_FILE = "domain.md"
PROPOSAL_SCHEMA = "gold_proposal"
ALWAYS_PII = ("submitted_by",)
NAME_RE = re.compile(r"[a-z][a-z0-9_]{0,62}")
PREFIX = "agent_"
PROPOSED_BY = "gold_agent"

RAW_SCHEMAS = ("silver", "bronze", "meta", "spark_catalog", "delta")
FORBIDDEN_KEYWORDS = ("insert", "delete", "drop", "create", "alter", "merge", "update", "grant", "truncate",
                      "call", "vacuum", "optimize")
ALLOWED_TESTS = ("unique", "not_null", "accepted_values", "relationships")
ALLOWED_TEST_ARGS = ("values", "quote", "to", "field")


class DbtModel(BaseModel):
    name: str
    sql: str
    description: str


class GoldProposal(BaseModel):
    models: list[DbtModel]
    schema_yml: str
    rationale: list[str]


class WorkspaceBusy(RuntimeError):
    pass


# ---------------------------------------------------------------- static (code) validation

_COMMENTS = re.compile(r"/\*.*?\*/|--[^\n]*|\{#.*?#\}", re.S)
_LITERALS = re.compile(r"'(?:[^'\\]|\\.|'')*'|\"(?:[^\"\\]|\\.|\"\")*\"", re.S)
_REF = re.compile(r"""\{\{\s*ref\(\s*(['"])(\w+)\1\s*\)\s*\}\}""")
_SOURCE = re.compile(r"""\{\{\s*source\(\s*(['"])(\w+)\1\s*,\s*(['"])(\w+)\3\s*\)\s*\}\}""")
_DIM_KEY = re.compile(r"\{\{\s*dim_key\((.*?)\)\s*\}\}", re.S)
_REF_ANY = re.compile(r"""ref\(\s*(['"])(\w+)\1\s*\)""")
_WILDCARD = re.compile(r"(?:\bselect\s+(?:distinct\s+)?|,\s*)(?:\w+\s*\.\s*)?\*")
_JINJA = re.compile(r"\{[{%#]")


def pii_names(contract) -> list[str]:
    """Names and aliases of every `sensitivity: pii` contract column, plus the always-forbidden ones."""
    names = {n for c in contract.columns if c.sensitivity == "pii" for n in [c.name, *c.aliases]}
    return sorted(names | set(ALWAYS_PII), key=str.lower)


def _word(name: str) -> re.Pattern:
    body = r"\s+".join(re.escape(part) for part in name.split())
    return re.compile(rf"(?<![A-Za-z0-9_]){body}(?![A-Za-z0-9_])", re.I)


def _mentions_pii(text: str, pii: list[str]) -> list[str]:
    plain = text.replace("`", "")
    return [n for n in pii if _word(n).search(plain)]


def _sql_errors(m: DbtModel, pii: list[str]) -> list[str]:
    p = f"model {m.name}:"
    if not m.sql.strip():
        return [f"{p} sql is empty"]
    errs: list[str] = []
    text = _COMMENTS.sub(" ", m.sql)
    hit = _mentions_pii(text, pii)
    if hit:
        errs.append(f"{p} references PII column(s) {hit}; PII must never reach gold")

    for mt in _SOURCE.finditer(text):
        if mt.group(2) != "silver":
            errs.append(f"{p} source() may only read the silver source (ref()/source() only)")
    has_source = bool(_SOURCE.search(text))
    text = _REF.sub(" _ref_ ", text)
    text = _SOURCE.sub(" _src_ ", text)
    text = _DIM_KEY.sub(r" (\1) ", text)
    if _JINJA.search(text):
        errs.append(f"{p} only ref(), source('silver', ..) and dim_key() Jinja is allowed (no config, hooks, "
                    "run_query or macros)")
    code = _LITERALS.sub("''", text).replace("`", "")
    if re.search(rf"(?<![\w.])(?:{'|'.join(RAW_SCHEMAS)})\s*\.\s*\w", code, re.I):
        errs.append(f"{p} references a raw table schema directly; use ref()/source() only")
    if not re.match(r"\s*(select|with)\b", code, re.I):
        errs.append(f"{p} must be a single SELECT/WITH statement")
    if ";" in code:
        errs.append(f"{p} must be a single statement (no semicolons)")
    bad = sorted({k.lower() for k in re.findall(rf"\b({'|'.join(FORBIDDEN_KEYWORDS)})\b", code, re.I)})
    if bad:
        errs.append(f"{p} contains forbidden keyword(s) {bad}; only read-only SELECT is allowed")
    if has_source and _WILDCARD.search(code):
        errs.append(f"{p} selects a wildcard from a source; list columns explicitly")
    return errs


def _check_tests(tests, where: str) -> list[str]:
    errs: list[str] = []
    for t in tests if isinstance(tests, list) else [tests]:
        if isinstance(t, str):
            name, args = t, {}
        elif isinstance(t, dict) and len(t) == 1:
            name, args = next(iter(t.items()))
            args = args if isinstance(args, dict) else {}
        else:
            errs.append(f"schema_yml: {where}: unsupported test form")
            continue
        if name not in ALLOWED_TESTS:
            errs.append(f"schema_yml: {where}: test {name!r} is not allowed (use {list(ALLOWED_TESTS)})")
        errs += [f"schema_yml: {where}: test argument {k!r} is not allowed" for k in args if k not in ALLOWED_TEST_ARGS]
    return errs


def _yaml_errors(p: GoldProposal, pii: list[str]) -> list[str]:
    text = p.schema_yml
    if not text.strip():
        return []
    errs: list[str] = []
    hit = _mentions_pii(text, pii)
    if hit:
        errs.append(f"schema_yml: references PII column(s) {hit}")
    if _JINJA.search(text):
        errs.append("schema_yml: Jinja is not allowed")
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError:
        return errs + ["schema_yml: not valid YAML"]
    if data is None:
        return errs
    if not isinstance(data, dict) or not set(data) <= {"version", "models"}:
        return errs + ["schema_yml: only top-level `version` and `models` are allowed"]
    names = {m.name for m in p.models}
    for ym in data.get("models") or []:
        if not isinstance(ym, dict) or not isinstance(ym.get("name"), str):
            errs.append("schema_yml: every model needs a name")
            continue
        n = ym["name"]
        if n not in names:
            errs.append(f"schema_yml: unknown model {n!r} (not in `models`)")
        extra = set(ym) - {"name", "description", "columns", "tests", "data_tests"}
        errs += [f"schema_yml: model {n}: key {k!r} is not allowed" for k in sorted(extra)]
        errs += _check_tests(ym.get("tests") or ym.get("data_tests") or [], f"model {n}")
        for c in ym.get("columns") or []:
            if not isinstance(c, dict):
                errs.append(f"schema_yml: model {n}: column entries must be mappings")
                continue
            extra = set(c) - {"name", "description", "tests", "data_tests"}
            errs += [f"schema_yml: model {n}: column key {k!r} is not allowed" for k in sorted(extra)]
            errs += _check_tests(c.get("tests") or c.get("data_tests") or [], f"model {n} column {c.get('name')}")
    return errs


def static_errors(p: GoldProposal, contract) -> list[str]:
    errs: list[str] = []
    if not p.models:
        errs.append("proposal contains no models")
    names = [m.name for m in p.models]
    errs += [f"duplicate model name {n!r}" for n in sorted({n for n in names if names.count(n) > 1})]
    pii = pii_names(contract)
    for m in p.models:
        if not NAME_RE.fullmatch(m.name):
            errs.append(f"model name {m.name!r} must match {NAME_RE.pattern}")
            continue
        errs += _sql_errors(m, pii)
        if _mentions_pii(m.description, pii):
            errs.append(f"model {m.name}: description references a PII column")
    return errs + _yaml_errors(p, pii)


# ---------------------------------------------------------------- name resolution and files

def _models_dir(settings: Settings) -> Path:
    return settings.dbt_dir / "models"


def _gold_dir(settings: Settings) -> Path:
    return _models_dir(settings) / "gold"


def existing_names(settings: Settings) -> set[str]:
    """Stems of every committed dbt model, i.e. every name a new model could collide with."""
    root = _models_dir(settings)
    skip = root / "proposals"
    return {f.stem for f in root.rglob("*.sql") if skip not in f.parents} if root.exists() else set()


@dataclass(frozen=True)
class Resolution:
    mapping: dict[str, str]          # proposed name -> promoted name (rejected names are absent)
    collisions: list[tuple[str, str | None]]  # (name, promoted_as or None when rejected)


def resolve_names(models: list[DbtModel], existing: set[str]) -> Resolution:
    taken = set(existing) | {m.name for m in models}
    mapping: dict[str, str] = {}
    collisions: list[tuple[str, str | None]] = []
    for m in models:
        if m.name not in existing:
            mapping[m.name] = m.name
            continue
        alt = PREFIX + m.name
        if NAME_RE.fullmatch(alt) and alt not in taken:
            taken.add(alt)
            mapping[m.name] = alt
            collisions.append((m.name, alt))
        else:
            collisions.append((m.name, None))
    return Resolution(mapping, collisions)


def _rename_refs(text: str, mapping: dict[str, str]) -> str:
    return _REF_ANY.sub(lambda m: f"ref({m.group(1)}{mapping.get(m.group(2), m.group(2))}{m.group(1)})", text)


def _schema_text(p: GoldProposal, mapping: dict[str, str]) -> str:
    """Proposal YAML with renamed models/refs; models missing from it get their description."""
    data = yaml.safe_load(_rename_refs(p.schema_yml, mapping)) if p.schema_yml.strip() else {}
    by_name = {ym["name"]: ym for ym in (data or {}).get("models") or []}
    out = []
    for m in p.models:
        entry = by_name.get(m.name) or {"name": m.name}
        entry["name"] = mapping[m.name]
        entry.setdefault("description", m.description)
        out.append(entry)
    return yaml.safe_dump({"version": 2, "models": out}, sort_keys=False)


def _sql_text(m: DbtModel, mapping: dict[str, str], approved_by: str | None = None) -> str:
    header = f"-- proposed_by: {PROPOSED_BY}" + (f"; approved_by: {approved_by}" if approved_by else "")
    return f"{header}\n{_rename_refs(m.sql, mapping).strip()}\n"


def _write_new(files: dict[Path, str]) -> list[Path]:
    """Create every file exclusively (never overwrite); remove those created if any write fails."""
    done: list[Path] = []
    try:
        for path, content in files.items():
            with open(path, "x", encoding="utf-8") as fh:
                done.append(path)
                fh.write(content)
    except Exception:
        for path in done:
            path.unlink(missing_ok=True)
        raise
    return done


def _schema_file_name(p: GoldProposal, mapping: dict[str, str]) -> str:
    key = hashlib.sha256(json.dumps(sorted(mapping.values())).encode()).hexdigest()[:8]
    return f"schema_agent_{key}.yml"


def _plan(p: GoldProposal, target: Path, mapping: dict[str, str], approved_by: str | None,
          schema_name: str) -> dict[Path, str]:
    files = {target / f"{mapping[m.name]}.sql": _sql_text(m, mapping, approved_by) for m in p.models}
    files[target / schema_name] = _schema_text(p, mapping)
    return files


@contextmanager
def _workspace(settings: Settings, wait: float = 600.0):
    """Exclusive validation workspace `dbt/models/proposals/`: a cross-process lock serialises
    validations; the directory is created empty and always removed on exit."""
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    proposals = _models_dir(settings) / "proposals"
    with open(settings.state_dir / "gold_proposals.lock", "w") as lock:
        deadline = time.monotonic() + wait
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise WorkspaceBusy("another gold proposal validation is running") from None
                time.sleep(0.2)
        try:
            shutil.rmtree(proposals, ignore_errors=True)  # stale leftovers of a crashed run
            proposals.mkdir(parents=True)
            yield proposals
        finally:
            shutil.rmtree(proposals, ignore_errors=True)
            fcntl.flock(lock, fcntl.LOCK_UN)


# ---------------------------------------------------------------- dbt validation

def _node_name(failure: str) -> str | None:
    head = failure.split(":", 1)[0].strip()
    return head if re.fullmatch(r"[\w.]+", head) else None


def _dbt_errors(spark, p: GoldProposal, settings: Settings, mapping: dict[str, str]) -> list[str]:
    spark.version  # start the lazy session before dbt's `session` method calls getOrCreate
    try:
        with _workspace(settings) as ws:
            _write_new(_plan(p, ws, mapping, None, "schema.yml"))
            try:
                res = run_dbt(spark, settings, ["build", "--select", "path:models/proposals"])
            finally:
                try:
                    spark.sql(f"DROP SCHEMA IF EXISTS {PROPOSAL_SCHEMA} CASCADE")
                except Exception:
                    pass
    except WorkspaceBusy as e:
        return [str(e)]
    except Exception as e:  # never crash the graph: regenerate with a value-free message
        return [f"dbt build could not run ({type(e).__name__})"]
    if res.success:
        return []
    errs, seen = [], set()
    for f in res.failures:
        node = _node_name(f)
        # dbt-level exceptions (parse/compile) carry no node: keep a short, whitespace-folded excerpt
        msg = f"dbt build failed for node {node}" if node else f"dbt build failed: {' '.join(f.split())[:300]}"
        if msg not in seen:
            seen.add(msg)
            errs.append(msg)
    return errs or ["dbt build failed"]


def validate_proposal(spark, p: GoldProposal, settings: Settings) -> list[str]:
    contract = load_contract(settings.config_dir / CONTRACT_FILE)
    errs = static_errors(p, contract)
    res = resolve_names(p.models, existing_names(settings))
    errs += [f"model {n}: name collides with an existing model and {PREFIX}{n} is taken too; choose another name"
             for n, alt in res.collisions if alt is None]
    if errs:
        return errs
    return _dbt_errors(spark, p, settings, res.mapping)


# ---------------------------------------------------------------- context, render, promote

def _silver_columns(spark, pii: list[str]) -> str:
    skip = {n.lower() for n in pii}
    return "\n".join(f"{f.name}: {f.dataType.simpleString()}" for f in spark.table(SILVER_TABLE).schema.fields
                     if f.name.lower() not in skip)


def _unbrace(text: str) -> str:
    """Show Jinja delimiters as [[ ]] / [% %] so the prompt renderer sees no placeholders."""
    for a, b in (("{{", "[["), ("}}", "]]"), ("{%", "[%"), ("%}", "%]"), ("{#", "[#"), ("#}", "#]")):
        text = text.replace(a, b)
    return text


def _existing_models(settings: Settings) -> str:
    gold = _gold_dir(settings)
    files = sorted(gold.glob("*.sql")) if gold.exists() else []
    return "\n\n".join(f"### {f.stem}\n{_unbrace(f.read_text().strip())}" for f in files)


def _context(settings: Settings) -> dict[str, str]:
    spark = LazySpark(settings, "gold_agent")
    cfg = settings.config_dir
    pii, free = resolve_pii(cfg / CONTRACT_FILE, None)
    masked_bronze(spark, pii, SILVER_TABLE, text_columns=free)
    contract = load_contract(cfg / CONTRACT_FILE)
    domain = cfg / DOMAIN_FILE
    return {
        "profile": profile(spark).model_dump_json(indent=2),
        "contract": yaml.safe_dump(contract.model_dump(mode="json", exclude_none=True), sort_keys=False),
        "silver_columns": _silver_columns(spark, pii_names(contract)),
        "existing_models": _existing_models(settings),
        "domain": domain.read_text() if domain.exists() else "",
        "output_schema": json.dumps(GoldProposal.model_json_schema(), indent=2),
    }


class _LazyContract:
    """Loads the contract fresh on each use, so building the spec never needs the file."""

    def __init__(self, path: Path):
        self._path = path

    def __getattr__(self, name):
        return getattr(load_contract(self._path), name)


def render_artifact(p: GoldProposal, settings: Settings) -> tuple[str, str]:
    res = resolve_names(p.models, existing_names(settings))
    lines = ["# Gold design proposal", "", "## Name collisions with existing gold models", ""]
    if res.collisions:
        for n, alt in res.collisions:
            lines.append(f"- `{n}` exists: " + (f"will be promoted as `{alt}`" if alt else
                         f"REJECTED, `{PREFIX}{n}` exists too (rename it before approving)"))
    else:
        lines.append("No name collisions.")
    lines += ["", "## Rationale", ""] + [f"- {r}" for r in p.rationale]
    for m in p.models:
        lines += ["", f"## Model `{m.name}`", "", m.description, "", "```sql", m.sql.strip(), "```"]
    lines += ["", "## schema.yml (promoted as a separate schema_agent_<hash>.yml)", "", "```yaml",
              p.schema_yml.strip(), "```", ""]
    return "md", "\n".join(lines)


def promote_decided(p: GoldProposal, decision: dict | None, settings: Settings) -> list[Path]:
    """Copy the approved models into dbt/models/gold/; never overwrites; raises ValueError if the
    proposal is unsafe or a name cannot be resolved (nothing is written then)."""
    errs = static_errors(p, load_contract(settings.config_dir / CONTRACT_FILE))
    res = resolve_names(p.models, existing_names(settings))
    errs += [f"model {n}: {n} and {PREFIX}{n} both already exist" for n, alt in res.collisions if alt is None]
    if errs:
        raise ValueError("; ".join(errs))
    gold = _gold_dir(settings)
    gold.mkdir(parents=True, exist_ok=True)
    return _write_new(_plan(p, gold, res.mapping, (decision or {}).get("by"), _schema_file_name(p, res.mapping)))


def gold_spec(settings: Settings) -> AgentSpec:
    spark = LazySpark(settings, "gold_agent")
    return AgentSpec(
        name="gold",
        output_model=GoldProposal,
        tools=make_tools(spark, _LazyContract(settings.config_dir / CONTRACT_FILE),
                         names=["profile_column", "run_sql"], seeds_dir=settings.seeds_dir),
        build_context=lambda: _context(settings),
        validate=lambda p: validate_proposal(spark, p, settings),
        render_artifact=lambda p: render_artifact(p, settings),
        promote=lambda p: promote_decided(p, None, settings),
        promote_decided=lambda p, d: promote_decided(p, d, settings),
    )


register("gold", gold_spec)

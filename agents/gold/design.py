"""Gold design agent: proposes new dbt models (marts/dims) on top of silver.

LLM-written dbt SQL is executed by Postgres, so validation is a security guard first (see
agents/gold/sql_guard.py): every model must be a single SELECT/WITH body whose only Jinja is `ref()`, `source('silver', ..)`
and the project's `dim_key()` macro; no raw `silver.`/`bronze.`/`meta.` table names, no DDL/DML,
no hooks, no column the silver contract tags `sensitivity: pii` (read from the contract, never
hard-coded; `submitted_by` is always forbidden too). Only then is the proposal built by dbt in a
throwaway `pipeline/gold_dbt/models/proposals/` workspace, as the least-privilege role `dbt_proposal`
(reads silver and gold, owns only `gold_proposal`), into a `gold_proposal` schema that is reset
before the build and again in a `finally`; if that cleanup fails the proposal is rejected.

Error strings are fed back to the LLM and shown to the approver, so they carry model names, check
names and dbt node names only, never data. Spark (used only for the masked exploration view and its
tools) is created lazily: building the spec, rendering, validating and promoting never start Spark.

Promote copies each model into `pipeline/gold_dbt/models/gold/`. A name that already exists there is promoted as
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

from agents.gold.sql_guard import sql_errors
from agents.core.graph import AgentSpec
from agents.evidence.profiler import masked_bronze, profile, resolve_pii
from agents.core.registry import register
from agents.evidence.tools import make_tools
from pipeline.common.db import columns, read_table, readable_columns, reset_schema
from pipeline.orchestration.dbt_runner import run_dbt
from pipeline.common.settings import Settings
from pipeline.silver.contracts import load_contract
from pipeline.common.spark import LazySpark

SILVER_SCHEMA, SILVER_TABLE = "silver", "tickets"
DOMAIN_FILE = "domain.md"
PROPOSAL_SCHEMA = "gold_proposal"
ALWAYS_PII = ("submitted_by",)
NAME_RE = re.compile(r"[a-z][a-z0-9_]{0,62}")
PREFIX = "agent_"
PROPOSED_BY = "gold_agent"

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

_REF_ANY = re.compile(r"""ref\(\s*(['"])(\w+)\1\s*\)""")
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


_TO_REF = re.compile(r"""ref\((['"])([a-z_][a-z0-9_]*)\1\)""")
_FIELD = re.compile(r"[A-Za-z_]\w*")
_BAD_VALUE = re.compile(r"[(){}\[\]]|\b(env_var|var|ref|source|doc)\b", re.I)


def _check_arg(test: str, key: str, val, refs: set[str], where: str) -> str | None:
    if key == "to":
        m = _TO_REF.fullmatch(val) if isinstance(val, str) else None
        return None if m and m.group(2) in refs else f"schema_yml: {where}: relationships.to must be ref() of a proposed or existing gold model"
    if key == "field":
        return None if isinstance(val, str) and _FIELD.fullmatch(val) else f"schema_yml: {where}: field must be a plain column name"
    if key == "quote":
        return None if isinstance(val, bool) else f"schema_yml: {where}: quote must be true/false"
    if key == "values":
        ok = isinstance(val, list) and all(
            isinstance(v, (int, float, bool)) or (isinstance(v, str) and not _BAD_VALUE.search(v)) for v in val)
        return None if ok else f"schema_yml: {where}: accepted_values.values must be plain literals (no calls or brackets)"
    return f"schema_yml: {where}: test argument {key!r} is not allowed"


def _check_tests(tests, where: str, refs: set[str]) -> list[str]:
    errs: list[str] = []
    for t in tests if isinstance(tests, list) else [tests]:
        if isinstance(t, str):
            name, args = t, {}
        elif isinstance(t, dict) and len(t) == 1 and isinstance(next(iter(t.values())), dict):
            name, args = next(iter(t.items()))
        else:
            errs.append(f"schema_yml: {where}: unsupported test form")
            continue
        if name not in ALLOWED_TESTS:
            errs.append(f"schema_yml: {where}: test {str(name)!r} is not allowed (use {list(ALLOWED_TESTS)})")
            continue
        errs += [e for k, v in args.items() if (e := _check_arg(name, k, v, refs, where))]
    return errs


def _both_test_keys(d: dict) -> list:
    out: list = []
    for key in ("tests", "data_tests"):  # dbt reads both: validate both
        v = d.get(key) or []
        out += v if isinstance(v, list) else [v]
    return out


def _strings(obj):
    """Every string key and value of a loaded YAML document, recursively (YAML escapes are decoded)."""
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, dict):
        for k, v in obj.items():
            yield from _strings(k)
            yield from _strings(v)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            yield from _strings(v)


MAX_YAML_BYTES = 64 * 1024
MAX_YAML_DEPTH = 20


def _yaml_shape_errors(text: str) -> list[str]:
    """Size, nesting, anchors, aliases and explicit tags, judged on the parse events (nothing expanded)."""
    if len(text.encode("utf-8")) > MAX_YAML_BYTES:
        return [f"schema_yml: too large (max {MAX_YAML_BYTES} bytes)"]
    depth = 0
    try:
        for ev in yaml.parse(text, Loader=yaml.SafeLoader):
            if isinstance(ev, yaml.AliasEvent) or getattr(ev, "anchor", None):
                return ["schema_yml: YAML anchors and aliases are not allowed"]
            if getattr(ev, "tag", None):
                return ["schema_yml: explicit YAML tags are not allowed"]
            if isinstance(ev, (yaml.MappingStartEvent, yaml.SequenceStartEvent)):
                depth += 1
                if depth > MAX_YAML_DEPTH:
                    return [f"schema_yml: too deeply nested (max {MAX_YAML_DEPTH})"]
            elif isinstance(ev, (yaml.MappingEndEvent, yaml.SequenceEndEvent)):
                depth -= 1
    except yaml.YAMLError:
        return ["schema_yml: not valid YAML"]
    return []


def _plain_scalars(obj) -> bool:
    if obj is None or isinstance(obj, (str, int, float, bool)):
        return True
    if isinstance(obj, dict):
        return all(_plain_scalars(k) and _plain_scalars(v) for k, v in obj.items())
    if isinstance(obj, list):
        return all(_plain_scalars(v) for v in obj)
    return False


def _string_errors(text: str, pii: list[str]) -> list[str]:
    errs = []
    if _JINJA.search(text) or "[[" in text or "[%" in text:
        errs.append("schema_yml: Jinja or [[ / [% delimiters are not allowed in any string")
    if "${" in text:
        errs.append("schema_yml: '${' (Spark variable substitution) is not allowed in any string")
    if _mentions_pii(text, pii):
        errs.append("schema_yml: a string references a PII column")
    return errs


def _yaml_errors(p: GoldProposal, pii: list[str], refs: set[str]) -> list[str]:
    text = p.schema_yml
    if not text.strip():
        return []
    errs: list[str] = []
    hit = _mentions_pii(text, pii)
    if hit:
        errs.append(f"schema_yml: references PII column(s) {hit}")
    if _JINJA.search(text):
        errs.append("schema_yml: Jinja ({{ {% {#) is not allowed anywhere in schema_yml")
    shape = _yaml_shape_errors(text)  # before safe_load: anchors/aliases would expand exponentially
    if shape:
        return errs + shape
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError:
        return errs + ["schema_yml: not valid YAML"]
    if not _plain_scalars(data):
        return errs + ["schema_yml: only plain string/number/boolean/null scalars are allowed (no dates, binary, sets)"]
    for t in set(_strings(data)):  # after decoding: \x7b\x7b and escaped line breaks become real Jinja
        errs += _string_errors(t, pii)
    errs = sorted(set(errs))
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
        errs += _check_tests(_both_test_keys(ym), f"model {n}", refs)
        for c in ym.get("columns") or []:
            if not isinstance(c, dict) or not isinstance(c.get("name"), str) or not _FIELD.fullmatch(c["name"]):
                errs.append(f"schema_yml: model {n}: columns must be mappings with a plain name")
                continue
            extra = set(c) - {"name", "description", "tests", "data_tests"}
            errs += [f"schema_yml: model {n}: column key {k!r} is not allowed" for k in sorted(extra)]
            errs += _check_tests(_both_test_keys(c), f"model {n} column {c['name']}", refs)
    return errs


def static_errors(p: GoldProposal, contract, known_models: set[str] | None = None) -> list[str]:
    """All code checks that need no dbt/Spark. `known_models` = existing gold model names (valid ref targets)."""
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
        try:
            errs += sql_errors(m.name, m.sql, pii)
        except Exception as e:
            errs.append(f"model {m.name}: could not be checked ({type(e).__name__}); rejected")
        if _mentions_pii(m.sql, pii):  # text-level belt for the AST identifier check
            errs.append(f"model {m.name}: references PII column(s) {_mentions_pii(m.sql, pii)}; PII must never reach gold")
        if _JINJA.search(m.description) or "[[" in m.description or "[%" in m.description or "${" in m.description:
            errs.append(f"model {m.name}: description must not contain Jinja ({{{{ {{% {{#)")
        if _mentions_pii(m.description, pii):
            errs.append(f"model {m.name}: description references a PII column")
    try:
        return errs + _yaml_errors(p, pii, set(names) | set(known_models or ()))
    except Exception as e:
        return errs + [f"schema_yml: could not be checked ({type(e).__name__}); rejected"]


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
    """Exclusive validation workspace `pipeline/gold_dbt/models/proposals/`: a cross-process lock serialises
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


def _output_pii(columns: list[str], pii: list[str]) -> list[str]:
    lowered = {n.lower() for n in pii}
    return [c for c in columns if c.lower() in lowered]


def _dbt_errors(p: GoldProposal, settings: Settings, mapping: dict[str, str], pii: list[str]) -> list[str]:
    out_errs: list[str] = []
    cleanup_failed: str | None = None
    try:
        with _workspace(settings) as ws:
            _write_new(_plan(p, ws, mapping, None, "schema.yml"))
            reset_schema(settings, PROPOSAL_SCHEMA)  # no leftovers a ref could pick up
            try:
                res = run_dbt(settings, ["build", "--select", "path:models/proposals",
                                         "--vars", "{gold_proposals: true}"], target="proposal")
                if res.success:  # belt and braces: no PII-named column in what was actually built
                    for m in p.models:
                        built = [c for c, _ in columns(settings, PROPOSAL_SCHEMA, mapping[m.name])]
                        if not built:
                            out_errs.append(f"model {m.name}: built table not found in {PROPOSAL_SCHEMA}")
                        bad = _output_pii(built, pii)
                        if bad:
                            out_errs.append(f"model {m.name}: built output has PII column(s) {bad}")
            finally:
                try:
                    reset_schema(settings, PROPOSAL_SCHEMA)
                except Exception as e:  # fail closed: trial tables may be left behind
                    cleanup_failed = f"proposal cleanup failed ({type(e).__name__}); rejected"
    except WorkspaceBusy as e:
        return [str(e)]
    except Exception as e:  # never crash the graph: regenerate with a value-free message
        return [f"dbt build could not run ({type(e).__name__})"] + ([cleanup_failed] if cleanup_failed else [])
    if cleanup_failed:
        return [cleanup_failed]
    if res.success:
        return out_errs
    errs, seen = [], set()
    for f in res.failures:
        node = _node_name(f)
        # dbt-level exceptions (parse/compile) carry no node: keep a short, whitespace-folded excerpt
        msg = f"dbt build failed for node {node}" if node else f"dbt build failed: {' '.join(f.split())[:300]}"
        if msg not in seen:
            seen.add(msg)
            errs.append(msg)
    return errs or ["dbt build failed"]


def validate_proposal(p: GoldProposal, settings: Settings) -> list[str]:
    contract = load_contract(settings.contract_path, settings.wiring_path)
    known = existing_names(settings)
    errs = static_errors(p, contract, known)
    res = resolve_names(p.models, known)
    errs += [f"model {n}: name collides with an existing model and {PREFIX}{n} is taken too; choose another name"
             for n, alt in res.collisions if alt is None]
    if errs:
        return errs
    return _dbt_errors(p, settings, res.mapping, pii_names(contract))


# ---------------------------------------------------------------- context, render, promote

def _silver_columns(settings: Settings, pii: list[str]) -> str:
    """Silver columns a proposal can use: those dbt_proposal may read, minus PII names."""
    skip = {n.lower() for n in pii}
    cols = readable_columns(settings, SILVER_SCHEMA, SILVER_TABLE, "dbt_proposal")
    return "\n".join(f"{name}: {dtype}" for name, dtype in cols if name.lower() not in skip)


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
    pii, free = resolve_pii(settings.contract_path, None)
    read_table(spark, settings, SILVER_SCHEMA, SILVER_TABLE).createOrReplaceTempView("silver_src")
    masked_bronze(spark, pii, "silver_src", text_columns=free)
    contract = load_contract(settings.contract_path, settings.wiring_path)
    domain = cfg / DOMAIN_FILE
    return {
        "profile": profile(spark).model_dump_json(indent=2),
        "contract": yaml.safe_dump(contract.model_dump(mode="json", exclude_none=True), sort_keys=False),
        "silver_columns": _silver_columns(settings, pii_names(contract)),
        "existing_models": _existing_models(settings),
        "domain": domain.read_text() if domain.exists() else "",
        "output_schema": json.dumps(GoldProposal.model_json_schema(), indent=2),
    }


class _LazyContract:
    """Loads the contract fresh on each use, so building the spec never needs the file."""

    def __init__(self, path: Path, wiring_path: Path | None = None):
        self._path, self._wiring = path, wiring_path

    def __getattr__(self, name):
        return getattr(load_contract(self._path, self._wiring), name)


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
    """Copy the approved models into pipeline/gold_dbt/models/gold/; never overwrites; raises ValueError if the
    proposal is unsafe or a name cannot be resolved (nothing is written then)."""
    errs = static_errors(p, load_contract(settings.contract_path, settings.wiring_path), existing_names(settings))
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
        tools=make_tools(spark, _LazyContract(settings.contract_path, settings.wiring_path),
                         names=["profile_column", "run_sql"], seeds_dir=settings.seeds_dir),
        build_context=lambda: _context(settings),
        validate=lambda p: validate_proposal(p, settings),
        render_artifact=lambda p: render_artifact(p, settings),
        promote=lambda p: promote_decided(p, None, settings),
        promote_decided=lambda p, d: promote_decided(p, d, settings),
    )


register("gold", gold_spec)

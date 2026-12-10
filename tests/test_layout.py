"""Pins the medallion folder layout; fails if any old module or path reference survives."""
import ast
import importlib
import re
from pathlib import Path

import pytest

from pipeline.common.settings import get_settings

ROOT = Path(__file__).resolve().parents[1]
SKIP_DIRS = {"docs", "proposals", "data", "state", "__pycache__", "spark-warehouse", "metastore_db"}

# (regex of an old module path that must no longer appear in code/config, label)
MOVED = [
    (r"\bpipeline\.(settings|spark|meta|text|trace)\b", "pipeline.<helper> -> pipeline.common.<helper>"),
    (r"\bpipeline\.bronze\b(?!\.)", "pipeline.bronze -> pipeline.bronze.ingest"),
    (r"pipeline/bronze\.py", "pipeline/bronze.py path string"),
    (r"\bpipeline\.(alerts|run_pipeline)\b", "pipeline.<x> -> pipeline.orchestration.<x>"),
    (r"\bpipeline\.gold\b", "pipeline.gold -> pipeline.orchestration.dbt_runner"),
    (r"\bfrom pipeline import .*\b(settings|spark|meta|text|trace|bronze|alerts|run_pipeline|gold)\b",
     "from pipeline import <moved module>"),
    (r"(?<![\w/])dbt/(models|target|logs|macros|tests|\.user\.yml|dbt_project|profiles)", "dbt/ -> pipeline/gold_dbt/"),
    (r"\bagents[./](graph|llm|render|state_db|registry|profiler|tools|schema_agent|dq_agent"
     r"|classify_agent|gold_agent|gold_sql_guard|approve|report)\b", "agents.<x> -> agents.<pkg>.<x>"),
    (r"\bagents\.cli\b(?!\.|\s+import\b)", "agents.cli -> agents.cli.run"),
    (r"\bfrom agents import\b", "from agents import <moved module>"),
]


def _code_files(root=ROOT):
    for p in root.rglob("*"):
        if p == Path(__file__).resolve():  # this file names the old paths on purpose
            continue
        parts = p.relative_to(root).parts[:-1]
        # dot-dirs (.git, .claude worktrees, .venv, caches) and runtime dirs hold copies, not our code
        if any(d.startswith(".") for d in parts) or SKIP_DIRS & set(parts):
            continue
        if p.is_file() and (
            p.suffix in {".py", ".yml", ".yaml", ".md", ".toml", ".sql"}
            or p.name in {"Makefile", "Dockerfile", ".gitignore"}
        ):
            yield p


@pytest.mark.parametrize("pattern,label", MOVED, ids=[m[1] for m in MOVED])
def test_old_module_paths_gone(pattern, label):
    rx = re.compile(pattern)
    hits = [f"{p.relative_to(ROOT)}:{i}" for p in _code_files()
            for i, line in enumerate(p.read_text(errors="ignore").splitlines(), 1) if rx.search(line)]
    assert hits == [], f"{label}: {hits}"


@pytest.mark.parametrize("mod", ["settings", "spark", "meta", "text", "trace"])
def test_common_modules_import(mod):
    importlib.import_module(f"pipeline.common.{mod}")


def test_bronze_ingest_module():
    m = importlib.import_module("pipeline.bronze.ingest")
    assert m.TABLE == "bronze.tickets" and callable(m.ingest)


@pytest.mark.parametrize("mod", ["run_pipeline", "alerts", "dbt_runner"])
def test_orchestration_modules_import(mod):
    importlib.import_module(f"pipeline.orchestration.{mod}")


def test_dbt_project_location(tmp_path):
    assert get_settings(tmp_path).dbt_dir == tmp_path.resolve() / "pipeline" / "gold_dbt"
    assert (get_settings(ROOT).dbt_dir / "dbt_project.yml").is_file()
    assert not (ROOT / "dbt").exists()


def test_gold_proposals_dir_is_gitignored():
    # The test container has no git binary, so read the ignore file rather than `git check-ignore`.
    lines = {ln.strip() for ln in (ROOT / ".gitignore").read_text().splitlines()}
    assert "pipeline/gold_dbt/models/proposals/" in lines


def test_no_dbt_artifacts_in_project_dir():
    d = ROOT / "pipeline" / "gold_dbt"
    assert not (d / "target").exists() and not (d / "logs").exists()


def test_scan_skips_dot_dirs_and_runtime_dirs(tmp_path):
    for rel in (".claude/worktrees/x/pipeline/a.py", ".venv/lib/b.py", "spark-warehouse/c.yml",
                "metastore_db/d.sql", "state/e.py"):
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text("from pipeline.gold import run_dbt\n")
    (tmp_path / "pipeline").mkdir()
    (tmp_path / "pipeline" / "kept.py").write_text("")
    assert [p.relative_to(tmp_path).as_posix() for p in _code_files(tmp_path)] == ["pipeline/kept.py"]


AGENT_MODULES = ["core.graph", "core.llm", "core.render", "core.state_db", "core.registry",
                 "evidence.errors", "evidence.profiler", "evidence.sql_guard",
                 "evidence.dry_run", "evidence.tools", "silver.schema", "silver.dq",
                 "silver.classify", "gold.design", "gold.sql_guard", "cli.run", "cli.approve",
                 "cli.report", "cli.llm_call"]


@pytest.mark.parametrize("mod", AGENT_MODULES)
def test_agent_modules_import(mod):
    importlib.import_module(f"agents.{mod}")


def test_prompts_dir_unchanged():
    from agents.core.render import PROMPTS_DIR
    assert PROMPTS_DIR == ROOT / "agents" / "prompts" and (PROMPTS_DIR / "review" / "review.md").is_file()


def test_no_modules_left_at_agents_top_level():
    assert sorted(p.name for p in (ROOT / "agents").glob("*.py")) == ["__init__.py"]


# package -> agents.* packages it may import, pipeline.* packages it may import (None = any)
BOUNDARIES = {
    "core": ({"core"}, {"common"}),
    "evidence": ({"core", "evidence"}, {"common", "silver", "bronze"}),
    "silver": ({"core", "evidence", "silver"}, None),
    "gold": ({"core", "evidence", "gold"}, None),
    "cli": (None, None),
}


def _imports(path):
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            yield from (a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            yield node.module


@pytest.mark.parametrize("pkg", sorted(BOUNDARIES))
def test_agent_import_boundaries(pkg):
    allowed_agents, allowed_pipeline = BOUNDARIES[pkg]
    bad = []
    for f in sorted((ROOT / "agents" / pkg).rglob("*.py")):
        for mod in _imports(f):
            top, _, rest = mod.partition(".")
            sub = rest.split(".")[0]
            if top == "agents" and allowed_agents is not None and sub not in allowed_agents:
                bad.append(f"{f.relative_to(ROOT)}: {mod}")
            if top == "pipeline" and allowed_pipeline is not None and sub not in allowed_pipeline:
                bad.append(f"{f.relative_to(ROOT)}: {mod}")
    assert bad == []


def test_registrations_load_from_new_paths():
    # A fresh interpreter: in this process, other tests' imports have already registered the agents.
    import os
    import subprocess
    import sys
    env = {k: v for k, v in os.environ.items() if k != "AGENT_MODULES"}
    code = ("from agents.cli.approve import _load_registrations; from agents.core.registry import AGENT_SPECS; "
            "_load_registrations(); print(','.join(sorted(AGENT_SPECS)))")
    p = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env, cwd=ROOT)
    assert p.returncode == 0, p.stderr
    assert p.stdout.strip() == "dq,gold,schema"


def test_settings_has_no_agent_db():
    import dataclasses
    from pipeline.common.settings import Settings
    assert "agent_db" not in {f.name for f in dataclasses.fields(Settings)}


def test_no_sqlite_in_agents():
    hits = [str(p.relative_to(ROOT)) for p in (ROOT / "agents").rglob("*.py")
            if re.search(r"\bsqlite3\b|checkpoint\.sqlite", p.read_text())
            and p.name != "migrate_state.py"]
    assert hits == []


AGENT_WRITTEN = {"silver_schema.yml", "silver_rules.yml", "labels.yml", "category_map.csv",
                 "description_enrichment.csv", "notes_enrichment.csv"}


def test_settings_split_human_config_from_agent_outputs(tmp_path):
    s = get_settings(tmp_path)
    root = tmp_path.resolve()
    assert s.config_dir == root / "config" / "human" and s.agent_config_dir == root / "config" / "agent"
    assert s.seeds_dir == root / "config" / "agent" / "seeds"
    assert {s.contract_path, s.rules_path, s.labels_path} == {
        root / "config" / "agent" / n for n in ("silver_schema.yml", "silver_rules.yml", "labels.yml")}
    assert {s.thresholds_path, s.manual_rules_path, s.wiring_path} == {
        root / "config" / "human" / n for n in ("thresholds.yml", "silver_rules_manual.yml", "silver_wiring.yml")}


def test_config_dir_holds_no_agent_written_files():
    names = {p.name for p in (ROOT / "config" / "human").rglob("*") if p.is_file()}
    assert names & AGENT_WRITTEN == set()
    assert {p.name for p in (ROOT / "config" / "agent").rglob("*") if p.is_file()} <= AGENT_WRITTEN
    assert {p.name for p in (ROOT / "config").iterdir()} == {"human", "agent"}


def test_agent_schema_file_holds_no_wiring():
    import yaml
    raw = yaml.safe_load((ROOT / "config" / "agent" / "silver_schema.yml").read_text())
    assert not raw.get("enrichments") and not raw.get("incidents")
    assert (ROOT / "config" / "human" / "silver_wiring.yml").is_file()

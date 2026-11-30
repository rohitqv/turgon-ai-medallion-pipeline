"""Pins the medallion folder layout; fails if any old module or path reference survives."""
import importlib
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SKIP_DIRS = {".git", "docs", "proposals", "data", "state", ".superpowers", "__pycache__"}

# (regex of an old module path that must no longer appear in code/config, label)
MOVED = [
    (r"\bpipeline\.(settings|spark|meta|text|trace)\b", "pipeline.<helper> -> pipeline.common.<helper>"),
    (r"\bpipeline\.bronze\b(?!\.)", "pipeline.bronze -> pipeline.bronze.ingest"),
    (r"pipeline/bronze\.py", "pipeline/bronze.py path string"),
    (r"\bpipeline\.(alerts|run_pipeline)\b", "pipeline.<x> -> pipeline.orchestration.<x>"),
    (r"\bpipeline\.gold\b", "pipeline.gold -> pipeline.orchestration.dbt_runner"),
    (r"\bfrom pipeline import .*\b(settings|spark|meta|text|trace|bronze|alerts|run_pipeline|gold)\b",
     "from pipeline import <moved module>"),
]


def _code_files():
    for p in ROOT.rglob("*"):
        if p == Path(__file__).resolve():  # this file names the old paths on purpose
            continue
        if p.is_file() and not SKIP_DIRS & set(p.relative_to(ROOT).parts) and (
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

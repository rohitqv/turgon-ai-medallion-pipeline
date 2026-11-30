# Layer Folders Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Rearrange `pipeline/` so each folder is named after the medallion layer its code writes to (`common/`, `bronze/`, `silver/`, `gold_dbt/`, `orchestration/`), with no change in behaviour.

**Architecture:** This is a pure move-and-rename refactor. Files move with `git mv` so history follows them. Import paths are rewritten mechanically with `perl -pi` one-liners, which behave the same on macOS and Linux (BSD `sed` has no `\b`). A new `tests/test_layout.py` pins the new layout and fails if any old module path or old `dbt/` path remains. Behaviour is proven unchanged by the existing suite, plus comparing `make run` table row counts before and after.

**Tech Stack:** Python 3.11, PySpark 3.5 + Delta, dbt-core 1.8 / dbt-spark (session), pytest, Docker Compose, Make.

**Spec:** `docs/superpowers/specs/2026-12-01-layer-folders-and-postgres-serving-design.md` (Part 1 only; Part 2 gets its own plan after this merges).

## Global Constraints

- Branch `refactor/layer-folders`; one PR. No behaviour change: same tables, same row counts, same test results as the baseline.
- Top-level package stays `pipeline`; the dbt project folder is `pipeline/gold_dbt/`.
- Move files with `git mv` (keeps history). Don't edit a file's logic in the same commit that moves it, apart from import lines and path strings.
- Never touch `docs/` history files (older specs and plans), `proposals/`, `data/`, or `state/`. They are records or runtime data.
- Query `state/agents.db` only from inside the container, never with host sqlite.
- Run tests in the container: `make test`, or `make test-file f=tests/<file>.py`. `make dev-up` once makes these much faster.
- Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Target layout

```
pipeline/
  __init__.py
  common/         __init__.py, settings.py, spark.py, meta.py, text.py, trace.py
  bronze/         __init__.py, ingest.py              (was pipeline/bronze.py)
  silver/         unchanged
  gold_dbt/       dbt_project.yml, profiles.yml, models/, macros/, tests/   (was dbt/)
  orchestration/  __init__.py, run_pipeline.py, alerts.py, dbt_runner.py (was pipeline/gold.py)
```

## Review Focus

1. **`make run` against an existing `state/` directory.** `state/dbt_target/partial_parse.msgpack` and the Derby metastore were written with the old project path. Expect the run to succeed without deleting `state/`. Checked in Task 5, Step 4.
2. **A Docker image built before the move.** `pyproject.toml` package discovery changes, so a stale image could fail to import `pipeline.common`. Expect `docker compose build` followed by `make run` to work. Checked in Task 5, Step 3.
3. **`make docs` and `make trace`** have no tests. Expect both to run from their new module paths. Checked in Task 5, Step 5.
4. **The gold agent's proposal workspace** (`pipeline/gold_dbt/models/proposals/`) must stay git-ignored, or a crashed validation could leave LLM SQL ready to be committed. Pinned by `test_gold_proposals_dir_is_gitignored` in Task 4.
5. **dbt relative paths** (`seed-paths`, `target-path`) are now two levels deep. A wrong path means the `vendor_type` seed isn't found, or dbt writes `target/` inside the repo. Covered by `tests/test_gold.py` (which runs seeds) plus `test_no_dbt_artifacts_in_project_dir` in Task 4.

---

### Before Task 1: Record a baseline (no commit)

- [ ] **Step 1: Run the full suite on the untouched branch**

Run: `make dev-up && make test 2>&1 | tail -5`
Expected: a pytest summary line. Write down the pass/skip/xfail counts; Task 5 must match them, plus the new `test_layout.py` tests.

- [ ] **Step 2: Capture table row counts**

Run:
```bash
make run
docker compose run --rm -T app python - <<'EOF' > state/baseline_counts.json
import json
from pipeline.settings import get_settings
from pipeline.spark import get_spark
s = get_spark(get_settings(), app="baseline")
out = {}
for db in ("bronze", "silver", "gold"):
    for r in s.sql(f"SHOW TABLES IN {db}").collect():
        out[f"{db}.{r.tableName}"] = s.table(f"{db}.{r.tableName}").count()
print(json.dumps(out, sort_keys=True))
EOF
cat state/baseline_counts.json
```
Expected: a JSON object with bronze, silver and gold tables and non-zero counts. `state/` is git-ignored.

---

### Task 1: `pipeline/common/` — shared helpers

**Files:**
- Create: `pipeline/common/__init__.py` (empty), `tests/test_layout.py`
- Move: `pipeline/{settings,spark,meta,text,trace}.py` → `pipeline/common/`
- Modify (imports only): every `*.py` under `pipeline/ agents/ evals/ tests/ scripts/` that imports these; `Makefile` (`trace` target); `pipeline/common/trace.py` usage string

**Interfaces:**
- Produces: `pipeline.common.settings.{Settings,get_settings}`, `pipeline.common.spark.{get_spark,LazySpark,no_variable_substitution,SCHEMAS}`, `pipeline.common.meta.*`, `pipeline.common.text.*`, `pipeline.common.trace` (CLI: `python -m pipeline.common.trace <key value>`). Names and signatures are unchanged; only the module path moves.
- Produces: `tests/test_layout.py` with `ROOT`, a list `MOVED` of `(old_module_regex, label)` pairs, and the helpers `_code_files()` and `test_old_module_paths_gone`. Later tasks add entries to `MOVED` and add tests.

- [ ] **Step 1: Write the failing layout test**

`tests/test_layout.py`:
```python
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
```
(`_code_files` skips `tests/test_layout.py` itself, because its labels name the old paths.)

- [ ] **Step 2: Run it to see it fail**

Run: `make test-file f=tests/test_layout.py`
Expected: FAIL. `test_old_module_paths_gone` lists many hits, and `test_common_modules_import` raises `ModuleNotFoundError: pipeline.common`.

- [ ] **Step 3: Move the files and rewrite imports**

```bash
mkdir -p pipeline/common && touch pipeline/common/__init__.py
git mv pipeline/settings.py pipeline/spark.py pipeline/meta.py pipeline/text.py pipeline/trace.py pipeline/common/
git grep -lE 'pipeline\.(settings|spark|meta|text|trace)\b' -- '*.py' Makefile docker-compose.yml \
  | xargs perl -pi -e 's/\bpipeline\.(settings|spark|meta|text|trace)\b/pipeline.common.$1/g'
```
Check that the `Makefile` `trace` target now reads `python -m pipeline.common.trace $(ticket)`, and that the usage string in `pipeline/common/trace.py` says `python -m pipeline.common.trace`.

- [ ] **Step 4: Run the layout test and the suites for the moved modules**

Run: `make test-file f="tests/test_layout.py tests/test_spark.py tests/test_meta.py tests/test_trace.py"`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add -A pipeline tests agents evals scripts Makefile
git commit -m "refactor: move shared helpers into pipeline/common

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 2: `pipeline/bronze/` — raw CSV → bronze table

**Files:**
- Create: `pipeline/bronze/__init__.py` (empty)
- Move: `pipeline/bronze.py` → `pipeline/bronze/ingest.py`
- Modify: importers of `pipeline.bronze` (`pipeline/run_pipeline.py`, `pipeline/silver/drift.py`, `tests/test_bronze.py`, others found by grep); `dbt/models/sources.yml:9` (`produced_by: "pipeline/bronze.py"` → `"pipeline/bronze/ingest.py"`); `tests/test_layout.py`

**Interfaces:**
- Consumes: `MOVED` and the test helpers in `tests/test_layout.py` (Task 1).
- Produces: `pipeline.bronze.ingest.{ingest, read_strings, _file_hash, _header, TABLE, BronzeResult}`. Names are unchanged.

- [ ] **Step 1: Extend the layout test**

Add to `MOVED`:
```python
(r"\bpipeline\.bronze\b(?!\.)", "pipeline.bronze -> pipeline.bronze.ingest"),
(r"pipeline/bronze\.py", "pipeline/bronze.py path string"),
```
Add:
```python
def test_bronze_ingest_module():
    m = importlib.import_module("pipeline.bronze.ingest")
    assert m.TABLE == "bronze.tickets" and callable(m.ingest)
```

- [ ] **Step 2: Run it to see it fail**

Run: `make test-file f=tests/test_layout.py`
Expected: FAIL. Old-path hits are listed, and `ModuleNotFoundError: pipeline.bronze.ingest`.

- [ ] **Step 3: Move and rewrite**

`git mv` can't turn a file into a same-named folder in one step, so go through a temporary name:
```bash
git mv pipeline/bronze.py pipeline/_bronze_ingest.py
mkdir pipeline/bronze && touch pipeline/bronze/__init__.py
git mv pipeline/_bronze_ingest.py pipeline/bronze/ingest.py
git grep -lE 'pipeline\.bronze\b' -- '*.py' | xargs perl -pi -e 's/\bpipeline\.bronze\b(?!\.)/pipeline.bronze.ingest/g'
perl -pi -e 's#pipeline/bronze\.py#pipeline/bronze/ingest.py#g' dbt/models/sources.yml
```

- [ ] **Step 4: Run tests**

Run: `make test-file f="tests/test_layout.py tests/test_bronze.py tests/test_drift.py tests/test_drift_demo.py tests/test_interface.py"`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add -A pipeline tests agents evals dbt
git commit -m "refactor: move bronze ingestion into pipeline/bronze

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 3: `pipeline/orchestration/` — run entrypoint, alerts, dbt runner

**Files:**
- Create: `pipeline/orchestration/__init__.py` (empty)
- Move: `pipeline/run_pipeline.py`, `pipeline/alerts.py` → `pipeline/orchestration/`; `pipeline/gold.py` → `pipeline/orchestration/dbt_runner.py`
- Modify: importers (`agents/gold_agent.py`, `evals/run_evals.py`, `tests/test_run_pipeline.py`, `tests/test_gold.py`, `tests/test_alerts.py`, others found by grep); `Makefile` (`run`, `docs`); `docker-compose.yml:11` (`command`); usage string in `dbt_runner.py`; `tests/test_layout.py`

**Interfaces:**
- Consumes: `pipeline.common.*` (Task 1), `pipeline.bronze.ingest` (Task 2).
- Produces: `pipeline.orchestration.run_pipeline.main`, `pipeline.orchestration.alerts.*`, and `pipeline.orchestration.dbt_runner.{run_dbt(spark, settings, args) -> DbtRunResult, DbtRunResult}`. Signatures are unchanged. CLIs: `python -m pipeline.orchestration.run_pipeline` and `python -m pipeline.orchestration.dbt_runner docs`.

- [ ] **Step 1: Extend the layout test**

Add to `MOVED`:
```python
(r"\bpipeline\.(alerts|run_pipeline)\b", "pipeline.<x> -> pipeline.orchestration.<x>"),
(r"\bpipeline\.gold\b", "pipeline.gold -> pipeline.orchestration.dbt_runner"),
```
Add:
```python
@pytest.mark.parametrize("mod", ["run_pipeline", "alerts", "dbt_runner"])
def test_orchestration_modules_import(mod):
    importlib.import_module(f"pipeline.orchestration.{mod}")
```
(`\bpipeline\.gold\b` doesn't match `pipeline.gold_dbt`, because `_` is a word character.)

- [ ] **Step 2: Run it to see it fail**

Run: `make test-file f=tests/test_layout.py`
Expected: FAIL. Hits in `Makefile`, `docker-compose.yml`, `agents/gold_agent.py` and others, plus `ModuleNotFoundError`.

- [ ] **Step 3: Move and rewrite**

```bash
mkdir -p pipeline/orchestration && touch pipeline/orchestration/__init__.py
git mv pipeline/run_pipeline.py pipeline/alerts.py pipeline/orchestration/
git mv pipeline/gold.py pipeline/orchestration/dbt_runner.py
git grep -lE 'pipeline\.(alerts|run_pipeline|gold)\b' -- '*.py' Makefile docker-compose.yml \
  | xargs perl -pi -e 's/\bpipeline\.(alerts|run_pipeline)\b/pipeline.orchestration.$1/g; s/\bpipeline\.gold\b/pipeline.orchestration.dbt_runner/g'
```
Check these results: `Makefile` `run:` → `python -m pipeline.orchestration.run_pipeline`; `docs:` → `python -m pipeline.orchestration.dbt_runner docs`; `docker-compose.yml` `command: python -m pipeline.orchestration.run_pipeline`; the `SystemExit` usage text in `dbt_runner.py` says `python -m pipeline.orchestration.dbt_runner docs`.

- [ ] **Step 4: Run tests**

Run: `make test-file f="tests/test_layout.py tests/test_run_pipeline.py tests/test_gold.py tests/test_alerts.py tests/test_gold_agent.py"`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add -A pipeline tests agents evals Makefile docker-compose.yml
git commit -m "refactor: move run entrypoint, alerts and dbt runner into pipeline/orchestration

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 4: `pipeline/gold_dbt/` — the dbt project

**Files:**
- Move: `dbt/` → `pipeline/gold_dbt/` (whole tree)
- Modify: `pipeline/common/settings.py` (`dbt_dir`); `pipeline/gold_dbt/dbt_project.yml` (relative paths); `.gitignore` (lines `dbt/target/`, `dbt/logs/`, `dbt/models/proposals/`, `dbt/.user.yml`); `tests/test_prompt_snapshots.py:17`; `tests/test_interface.py:1,11`; `tests/test_gold_agent.py:217`; `tests/test_run_pipeline.py:19` (comment); docstrings in `pipeline/silver/interface.py:3` and `agents/gold_agent.py:8,14,369,518`; `tests/test_layout.py`
- Leave alone: `evals/run_evals.py:429-432` and the `tmp_path / "dbt"` fixtures in tests. They build their own throwaway project folder and pass it as `dbt_dir`, so the name doesn't matter.

**Interfaces:**
- Consumes: `Settings`/`get_settings` from `pipeline.common.settings` (Task 1).
- Produces: `get_settings(root).dbt_dir == root / "pipeline" / "gold_dbt"`. All `dbt_dir`-based code (gold agent, interface, dbt runner) follows automatically.

- [ ] **Step 1: Extend the layout test**

Add to `MOVED`:
```python
(r"(?<![\w/])dbt/(models|target|logs|macros|tests|\.user\.yml|dbt_project|profiles)", "dbt/ -> pipeline/gold_dbt/"),
```
Add `import subprocess` and `from pipeline.common.settings import get_settings` to the imports at the top, then:
```python
def test_dbt_project_location(tmp_path):
    assert get_settings(tmp_path).dbt_dir == tmp_path.resolve() / "pipeline" / "gold_dbt"
    assert (get_settings(ROOT).dbt_dir / "dbt_project.yml").is_file()
    assert not (ROOT / "dbt").exists()


def test_gold_proposals_dir_is_gitignored():
    probe = "pipeline/gold_dbt/models/proposals/x.sql"
    assert subprocess.run(["git", "check-ignore", "-q", probe], cwd=ROOT).returncode == 0


def test_no_dbt_artifacts_in_project_dir():
    d = ROOT / "pipeline" / "gold_dbt"
    assert not (d / "target").exists() and not (d / "logs").exists()
```
(The negative lookbehind `(?<![\w/])` allows `pipeline/gold_dbt/models` and `tmp / "dbt"` but catches a bare `dbt/models`.)

- [ ] **Step 2: Run it to see it fail**

Run: `make test-file f=tests/test_layout.py`
Expected: FAIL. `dbt_dir` points at `root/dbt`, old `dbt/` hits are listed, and the gitignore probe fails.

- [ ] **Step 3: Move the project and fix paths**

```bash
git mv dbt pipeline/gold_dbt
perl -pi -e 's#dbt_dir=root / "dbt"#dbt_dir=root / "pipeline" / "gold_dbt"#' pipeline/common/settings.py
perl -pi -e 's#"\.\./(config|state)/#"../../$1/#g' pipeline/gold_dbt/dbt_project.yml
perl -pi -e 's#^dbt/#pipeline/gold_dbt/#' .gitignore
git grep -lP '(?<![\w/])dbt/models' -- '*.py' | xargs perl -pi -e 's#(?<![\w/])dbt/models#pipeline/gold_dbt/models#g'
```
Then fix the two `Path(...) / "dbt"` joins that the regex doesn't catch:
- `tests/test_prompt_snapshots.py:17` and `tests/test_interface.py:11`: `/ "dbt" / "models" / "sources.yml"` → `/ "pipeline" / "gold_dbt" / "models" / "sources.yml"`
- `tests/test_gold_agent.py:217`: `parents[1] / "dbt" / "models" / "gold"` → `parents[1] / "pipeline" / "gold_dbt" / "models" / "gold"`
- `tests/test_run_pipeline.py:19` comment: `repo dbt/` → `repo pipeline/gold_dbt/`

Check that `dbt_project.yml` now reads `seed-paths: ["../../config/seeds"]`, `target-path: "../../state/dbt_target"`, `log-path: "../../state/dbt_logs"`, `clean-targets: ["../../state/dbt_target"]`.

- [ ] **Step 4: Run tests**

Run: `make test-file f="tests/test_layout.py tests/test_gold.py tests/test_gold_agent.py tests/test_interface.py tests/test_prompt_snapshots.py tests/test_schema_agent.py tests/test_dq_agent.py tests/test_run_pipeline.py"`
Expected: PASS. If a prompt snapshot differs only because of the path text, regenerate it the way `tests/snapshot.py` documents, and check that the diff contains only path changes.

- [ ] **Step 5: Commit**

```bash
git add -A pipeline tests agents .gitignore
git commit -m "refactor: move dbt project to pipeline/gold_dbt

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 5: Packaging, README, end-to-end verification

**Files:**
- Modify: `pyproject.toml` (`[tool.setuptools]`), `README.md`
- `Dockerfile`: no change needed. It copies only the top-level `__init__.py` files, which haven't moved. Confirm this in Step 3.

**Interfaces:**
- Consumes: everything above.

- [ ] **Step 1: Switch to package discovery**

In `pyproject.toml`, replace `packages = ["pipeline", "agents", "evals"]` under `[tool.setuptools]` with:
```toml
[tool.setuptools.packages.find]
include = ["pipeline*", "agents*", "evals*"]
```

- [ ] **Step 2: Add a layout section to `README.md`**

Under the title, add a "Pipeline layout" section with the target-layout tree from this plan's header. Add one line per folder saying what it writes: `bronze/` raw CSV → `bronze.tickets` (Delta); `silver/` bronze → silver Spark rules; `gold_dbt/` dbt models → `gold.*`; `orchestration/` runs bronze → silver → gold → alerts; `common/` settings, Spark session, run metadata, lineage trace. Then add the run command `make run`.

- [ ] **Step 3: Rebuild the image and run the full suite**

Run: `make dev-down; docker compose build && make dev-up && make test 2>&1 | tail -5`
Expected: the same pass/skip/xfail counts as the baseline, plus the new `test_layout.py` tests, with 0 failures.

- [ ] **Step 4: Run the pipeline on the existing `state/` and compare row counts**

Run `make run`. Then rerun the Step 2 counting script from "Before Task 1", with `pipeline.settings`/`pipeline.spark` replaced by `pipeline.common.settings`/`pipeline.common.spark`, writing to `state/after_counts.json`. Compare:
```bash
diff <(python3 -m json.tool --sort-keys state/baseline_counts.json) <(python3 -m json.tool --sort-keys state/after_counts.json)
```
Expected: `make run` exits 0 and `diff` prints nothing.

- [ ] **Step 5: Smoke-test the untested CLIs**

Run:
```bash
T=$(python3 -c "import csv;print(next(csv.DictReader(open('data/raw/raw_tickets.csv', encoding='utf-8-sig')))['ticket_id'])")
make trace ticket="$T"
docker compose run --rm -T app python -c "from pipeline.common.settings import get_settings; from pipeline.common.spark import get_spark; from pipeline.orchestration.dbt_runner import run_dbt; s=get_settings(); assert run_dbt(get_spark(s), s, ['docs','generate']).success"
git status --porcelain
```
Expected: trace prints a report for that ticket, exits 0, and shows no usage error. The trace key is `ticket_id` (`key:` in `config/silver_schema.yml`). If the raw header spells it differently, check the contract's aliases for the raw name. `docs generate` exits 0. `git status` shows only the `pyproject.toml` and `README.md` edits: no `target/`, `logs/` or `proposals/` under `pipeline/gold_dbt/`.

- [ ] **Step 6: Commit**

```bash
git add pyproject.toml README.md
git commit -m "build: discover pipeline subpackages; document layer layout

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

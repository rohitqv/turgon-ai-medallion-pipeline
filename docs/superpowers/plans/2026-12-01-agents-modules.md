# Agent Package Layout Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Split the flat `agents/` folder into `core/`, `evidence/`, `silver/`, `gold/` and `cli/` packages with no change in behaviour, and enforce the import rules between them with a test.

**Architecture:** A pure move-and-rename refactor, like `2026-12-01-layer-folders.md`. Files move with `git mv` so history follows them. Import paths are rewritten with one `perl -pi` pass (it behaves the same on macOS and Linux). `tests/test_layout.py` gets the old module paths in `MOVED` and a new `ast`-based boundary test. Behaviour is proven unchanged by the existing suite (same counts as the baseline) and an unchanged eval prompt hash.

**Tech Stack:** Python 3.11, pytest, Docker Compose, Make.

**Spec:** `docs/superpowers/specs/2026-12-01-agents-modules-and-postgres-state-design.md` (Part 1 only; Part 2 is `2026-12-01-agent-state-postgres.md`, started after this merges).

## Global Constraints

- Branch `refactor/agents-modules`; one PR. No behaviour change: same test results as the baseline, plus the new layout tests.
- Move files with `git mv`. In the commit that moves a file, change only import lines, dotted-path strings and path mentions in comments.
- Where a renamed module is used as a namespace under its old name, keep the old name as an import alias (`from agents.silver import classify as classify_agent`) so the move commit doesn't touch code lines.
- `agents/prompts/` does not move. `evals.run_evals.current_prompt_hash()` must return the same value after the move.
- No compatibility shims at old module paths.
- Never touch `docs/` history files, `proposals/`, `data/`, `state/`.
- Query `state/agents.db` only from inside the container, never with host sqlite.
- Run tests in the container: `make test` or `make test-file f=tests/<file>.py` (after `make dev-up`).
- Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Target layout

```
agents/
  __init__.py
  core/       __init__.py graph.py llm.py render.py state_db.py registry.py
  evidence/   __init__.py profiler.py tools.py
  silver/     __init__.py schema.py dq.py classify.py
  gold/       __init__.py design.py sql_guard.py
  cli/        __init__.py run.py approve.py report.py
  prompts/    unchanged
```

| Old module | New module |
|---|---|
| `agents.graph` / `llm` / `render` / `state_db` / `registry` | `agents.core.<same>` |
| `agents.profiler` / `tools` | `agents.evidence.<same>` |
| `agents.schema_agent` / `dq_agent` / `classify_agent` | `agents.silver.schema` / `dq` / `classify` |
| `agents.gold_agent` / `gold_sql_guard` | `agents.gold.design` / `sql_guard` |
| `agents.cli` / `approve` / `report` | `agents.cli.run` / `approve` / `report` |

## Review Focus

1. **`make agents`, `make approve`, `make agent-report` from the Makefile.** No test runs the Makefile. Expect each to start from its new module path. Checked in Task 3, Step 3.
2. **Approving a proposal created before the move.** `proposals.agent` stores the agent name (`schema`, `dq`, `gold`), not a module path, so `approve` must still find its spec through the new registration list. Pinned by `test_registrations_load_from_new_paths` in Task 2.
3. **`AGENT_MODULES` set to an old dotted name** (e.g. `agents.gold_agent`). `_load_registrations` skips a missing module silently, so the agent would quietly vanish. Expect the suite's `MOVED` scan to catch it in repo files. Env values outside the repo are a release-note item in the PR body (Task 3, Step 5).
4. **Stale `agents/cli.py` bytecode next to the new `agents/cli/` package.** Expect `python -m agents.cli.run` to import the package. Checked by clearing `__pycache__` in Task 1, Step 3, and running the CLI in Task 3.
5. **Eval results keyed by prompt hash.** A changed `PROMPTS_DIR` would orphan `evals/results/*.json`. Pinned by `test_prompts_dir_unchanged` in Task 1 plus the hash comparison in Task 3.

---

### Before Task 1: Record a baseline (no commit)

- [ ] **Step 1: Run the full suite on the untouched branch**

Run: `make dev-up && make test 2>&1 | tail -3`
Expected: a pytest summary line. Write down the pass/skip/xfail counts.

- [ ] **Step 2: Record the eval prompt hash**

Run: `docker compose exec -T dev python -c "from evals.run_evals import current_prompt_hash; print(current_prompt_hash())"`
Expected: a 12-character hex string. Write it down.

---

### Task 1: Move every module and rewrite imports

**Files:**
- Create: `agents/{core,evidence,silver,gold,cli}/__init__.py` (empty)
- Move: every module per the table above
- Modify (imports, dotted-path strings, path comments only): every file under `agents/ evals/ tests/ pipeline/` and `Makefile`, `README.md` that names an old path
- Modify: `agents/core/render.py:10` (`PROMPTS_DIR`), `agents/cli/approve.py:20` (registration list)
- Test: `tests/test_layout.py`

**Interfaces:**
- Produces: the new module paths in the table. Names and signatures inside each module are unchanged.
- Produces: `agents.core.render.PROMPTS_DIR == <repo>/agents/prompts`.
- Produces: `agents.cli.approve._load_registrations()` importing `agents.silver.schema`, `agents.silver.dq`, `agents.gold.design`, then `AGENT_MODULES`.

- [ ] **Step 1: Add the failing layout tests**

In `tests/test_layout.py`, append to `MOVED`:
```python
    (r"\bagents[./](graph|llm|render|state_db|registry|profiler|tools|schema_agent|dq_agent"
     r"|classify_agent|gold_agent|gold_sql_guard|approve|report)\b", "agents.<x> -> agents.<pkg>.<x>"),
    (r"\bagents\.cli\b(?!\.)", "agents.cli -> agents.cli.run"),
    (r"\bfrom agents import\b", "from agents import <moved module>"),
```
and add:
```python
AGENT_MODULES = ["core.graph", "core.llm", "core.render", "core.state_db", "core.registry",
                 "evidence.profiler", "evidence.tools", "silver.schema", "silver.dq",
                 "silver.classify", "gold.design", "gold.sql_guard", "cli.run", "cli.approve",
                 "cli.report"]


@pytest.mark.parametrize("mod", AGENT_MODULES)
def test_agent_modules_import(mod):
    importlib.import_module(f"agents.{mod}")


def test_prompts_dir_unchanged():
    from agents.core.render import PROMPTS_DIR
    assert PROMPTS_DIR == ROOT / "agents" / "prompts" and (PROMPTS_DIR / "review" / "review.md").is_file()


def test_no_modules_left_at_agents_top_level():
    assert sorted(p.name for p in (ROOT / "agents").glob("*.py")) == ["__init__.py"]
```

- [ ] **Step 2: Run it to see it fail**

Run: `make test-file f=tests/test_layout.py`
Expected: FAIL. `test_old_module_paths_gone` lists hits for the three new patterns, `test_agent_modules_import` raises `ModuleNotFoundError`, `test_no_modules_left_at_agents_top_level` lists 15 files.

- [ ] **Step 3: Move the files**

```bash
find agents -name __pycache__ -prune -exec rm -rf {} +
mkdir -p agents/core agents/evidence agents/silver agents/gold
git mv agents/cli.py agents/_run.py && mkdir agents/cli && git mv agents/_run.py agents/cli/run.py
touch agents/{core,evidence,silver,gold,cli}/__init__.py
git mv agents/{graph,llm,render,state_db,registry}.py agents/core/
git mv agents/{profiler,tools}.py agents/evidence/
git mv agents/schema_agent.py agents/silver/schema.py
git mv agents/dq_agent.py agents/silver/dq.py
git mv agents/classify_agent.py agents/silver/classify.py
git mv agents/gold_agent.py agents/gold/design.py
git mv agents/gold_sql_guard.py agents/gold/sql_guard.py
git mv agents/approve.py agents/report.py agents/cli/
git add agents
```

- [ ] **Step 4: Rewrite dotted paths and path mentions**

```bash
git grep -lE 'agents[./]' -- '*.py' '*.yml' '*.toml' Makefile README.md ':!docs' ':!proposals' ':!tests/test_layout.py' \
| xargs perl -pi -e '
  BEGIN { %m = (graph=>"core.graph", llm=>"core.llm", render=>"core.render", state_db=>"core.state_db",
                registry=>"core.registry", profiler=>"evidence.profiler", tools=>"evidence.tools",
                schema_agent=>"silver.schema", dq_agent=>"silver.dq", classify_agent=>"silver.classify",
                gold_agent=>"gold.design", gold_sql_guard=>"gold.sql_guard",
                approve=>"cli.approve", report=>"cli.report");
          $alt = join "|", keys %m; }
  s/\bagents\.($alt)\b/"agents.".$m{$1}/ge;
  s{\bagents/($alt)(\.py)?\b}{ (my $p = "agents/".$m{$1}) =~ tr{.}{/}; $p.($2//"") }ge;
  s/\bagents\.cli\b(?!\.)/agents.cli.run/g;'
```
Expected: no output. `agents/prompts/...` and `state/agents.db` are untouched (neither matches).

- [ ] **Step 5: Fix the `from agents import …` lines by hand**

Run: `git grep -nE '\bfrom agents import\b' -- ':!docs' ':!tests/test_layout.py'`
Rewrite each so it imports from the new package. Keep the old name as an alias where the module is used under it, e.g.:
- `from agents import classify_agent, state_db` → `from agents.silver import classify as classify_agent` + `from agents.core import state_db`
- `from agents import cli, report, state_db` → `from agents.cli import run as cli, report` + `from agents.core import state_db`
- `from agents import classify_agent as C` → `from agents.silver import classify as C`

- [ ] **Step 6: Fix the two path computations**

- `agents/core/render.py`: `PROMPTS_DIR = Path(__file__).parents[1] / "prompts"`.
- `agents/cli/approve.py` `_load_registrations`: check Step 4 produced `("agents.silver.schema", "agents.silver.dq", "agents.gold.design", *extra)`.

- [ ] **Step 7: Run the layout test, then the full suite**

Run: `make test-file f=tests/test_layout.py && make test 2>&1 | tail -3`
Expected: layout tests PASS. The full suite has the baseline counts plus the new layout tests, all passing. If a test patches a dotted string Step 4 missed, the failure names it. Fix it there.

- [ ] **Step 8: Commit**

```bash
git add -A agents evals tests pipeline Makefile README.md
git commit -m "refactor(agents): split agents/ into core, evidence, silver, gold and cli packages

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 2: Public cost cap and enforced import boundaries

**Files:**
- Modify: `agents/core/graph.py` (remove `_cap`), `agents/core/llm.py` (add `cost_cap`), `agents/silver/classify.py`, `agents/cli/run.py` (callers)
- Test: `tests/test_layout.py`, `tests/test_cli.py`

**Interfaces:**
- Consumes: the package layout from Task 1.
- Produces: `agents.core.llm.cost_cap() -> float`: `float(os.environ.get("AGENT_COST_CAP_USD", "1.0"))`, same as `graph._cap` today. `graph._cap` no longer exists.

- [ ] **Step 1: Write the failing tests**

In `tests/test_layout.py`:
```python
import ast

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


def test_registrations_load_from_new_paths(monkeypatch):
    from agents.cli.approve import _load_registrations
    from agents.core.registry import AGENT_SPECS
    monkeypatch.delenv("AGENT_MODULES", raising=False)
    _load_registrations()
    assert {"schema", "dq", "gold"} <= set(AGENT_SPECS)
```
In `tests/test_cli.py`:
```python
def test_cost_cap_reads_env(monkeypatch):
    from agents.core import graph, llm
    monkeypatch.setenv("AGENT_COST_CAP_USD", "2.5")
    assert llm.cost_cap() == 2.5
    assert not hasattr(graph, "_cap")
```

- [ ] **Step 2: Run them**

Run: `make test-file f="tests/test_layout.py tests/test_cli.py"`
Expected: `test_cost_cap_reads_env` FAILS (`cost_cap` not defined). The boundary tests are expected to PASS already, because the current imports respect the rules. If one fails, it names the offending import: stop and report it rather than loosening `BOUNDARIES`.

- [ ] **Step 3: Move `_cap` to `agents.core.llm.cost_cap`**

Add `cost_cap()` to `agents/core/llm.py`, delete `_cap` from `graph.py`, and point its callers (`graph.run_agent`, `silver/classify.py`, `cli/run.py` including `_safe_error`) at `llm.cost_cap()`.

- [ ] **Step 4: Run the full suite**

Run: `make test 2>&1 | tail -3`
Expected: all pass; counts = baseline + layout tests + `test_cost_cap_reads_env`.

- [ ] **Step 5: Commit**

```bash
git add -A agents tests
git commit -m "refactor(agents): public cost_cap in core.llm; test the package import boundaries

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 3: End-to-end check and PR

**Files:** none changed unless a check fails.

- [ ] **Step 1: Compare the eval prompt hash**

Run: `docker compose exec -T dev python -c "from evals.run_evals import current_prompt_hash; print(current_prompt_hash())"`
Expected: the same 12 characters as the baseline.

- [ ] **Step 2: Rebuild the image**

Run: `docker compose build app`
Expected: build succeeds (Dockerfile unchanged; this proves the editable install still resolves the subpackages).

- [ ] **Step 3: Run the Makefile entry points that have no test**

Run: `make agent-report && make review && docker compose run --rm app python -m agents.cli.run run --name nope; echo rc=$?`
Expected: the report table prints; `make review` lists proposals from `state/agents.db`; the last command prints argparse's "invalid choice" error and `rc=2` (it loaded the module and rejected the name before any agent work).

- [ ] **Step 4: Full suite one last time**

Run: `make test 2>&1 | tail -3`
Expected: same counts as at the end of Task 2.

- [ ] **Step 5: Open the PR**

Push `refactor/agents-modules` and open a PR. In the body, include the old → new module table and one line: "If you set `AGENT_MODULES` outside this repo, update it to the new dotted names; an old name is skipped silently."

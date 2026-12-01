# Agent package layout and Postgres agent state — design

Date: 2026-12-01
Status: draft, awaiting approval

## Intent

Two problems with `agents/`:

1. **It is one flat folder of 16 modules.** It doesn't show which agents serve silver and which serve
   gold, and the shared framework (graph, LLM client, state store) sits mixed in with agents and
   command-line entry points. `pipeline/` was split by layer on 2026-12-01; `agents/` should get the
   same treatment.
2. **Agent state lives in SQLite (`state/agents.db`).** SQLite was picked on 2026-11-29 because Delta
   handles small transactional writes badly, and Postgres didn't exist in the stack yet. Postgres now
   runs in Docker Compose for silver and gold. The SQLite file is the weakest part of the setup: a host-side read
   corrupted it once, LangGraph's checkpointer needs a subclass to keep it out of WAL mode on the
   bind mount (`agents/graph.py:190`), and every write is serialised through one process-wide lock.

## Goals

- `agents/` is split by role: shared framework, read-only evidence, silver agents, gold agents,
  command-line entry points. A package's name tells you what is in it.
- Import boundaries between those packages are enforced by a test.
- All agent state (LLM cache, call log, proposals, classification results, LangGraph checkpoints)
  lives in Postgres, in its own schema owned by its own role.
- Existing state is carried over, above all `llm_cache` (losing it means paying for the same LLM
  calls again) and the proposal and cost history that `make agent-report` reads.
- `make test`, `make run`, the `make agents/agent/approve/reject/agent-report/eval` targets keep
  working. The full suite passes after each part.

## Non-goals

- No change to what any agent proposes, how it validates, or how approval works.
- No change to prompt text or prompt file locations.
- No change to the approved-results flow: `category_map` and `enrichment` rows are still exported
  to the committed seed CSVs in `config/seeds/`, which is what the silver engine reads and what
  code review sees.
- No change to column types beyond what the port forces. Timestamps stay ISO-8601 text.
- No move of `pipeline/` code to psycopg 3. The pipeline keeps psycopg2.

## Anti-goals (failure even if it "works")

- Losing `llm_cache` or `llm_calls` history during the move.
- A pending proposal that silently can't be approved any more because its checkpoint didn't
  move.
- Any of `pipeline`, `dbt_gold`, `dbt_proposal` being able to read agent state. `llm_calls` holds
  full LLM inputs and outputs, and `dbt_proposal` runs LLM-written SQL.
- Changing the eval prompt hash as a side effect of moving files. Results in `evals/results/` are
  keyed by it.

## Constraints

- Everything runs from `docker compose`. No cloud services.
- Query `state/agents.db` only from inside the container, never with host sqlite.
- Historical files under `proposals/` and `docs/` keep their old paths. They're records.
- Part 1 lands and merges before Part 2 starts. Each is its own branch and PR.

---

## Part 1 — Package layout

### Current modules by role

| Role | Modules |
|---|---|
| Framework, works the same for every agent | `graph.py`, `llm.py`, `render.py`, `state_db.py`, `registry.py` |
| Evidence: deterministic, read-only, no LLM | `profiler.py`, `tools.py` |
| Silver agents | `schema_agent.py`, `dq_agent.py`, `classify_agent.py` |
| Gold agents | `gold_agent.py`, `gold_sql_guard.py` |
| Command-line entry points | `cli.py`, `approve.py`, `report.py` |

There is no bronze agent. Every agent reads bronze through the PII-masked view, but none writes
bronze artefacts, so there is no `agents/bronze/`.

### Approaches considered

| Option | Trade-off |
|---|---|
| **A. Split by role: `core/`, `evidence/`, `silver/`, `gold/`, `cli/`** (chosen) | Mirrors `pipeline/`. Shared code is visibly shared. Five small packages. |
| B. One package per agent (`agents/schema/`, `agents/dq/`, …) holding its module and prompts | Each agent is self-contained, but the layer is still invisible, and moving prompts changes the eval hash. |
| C. Only `silver/` and `gold/`, framework left at the top level | Least churn, but the top level stays a mixed bag of framework and entry points. |

### Target layout

```
agents/
  __init__.py
  core/       __init__.py  graph.py  llm.py  render.py  state_db.py  registry.py
  evidence/   __init__.py  profiler.py  tools.py
  silver/     __init__.py  schema.py (was schema_agent.py)  dq.py (was dq_agent.py)
              classify.py (was classify_agent.py)
  gold/       __init__.py  design.py (was gold_agent.py)  sql_guard.py (was gold_sql_guard.py)
  cli/        __init__.py  run.py (was cli.py)  approve.py  report.py
  prompts/    unchanged: classify/ dq/ gold/ review/ schema/
```

Inside a layer package the `_agent` suffix adds nothing, so it's dropped. `gold_agent.py` becomes
`design.py` after what it does (its docstring: "Gold design agent").

### Import rules

| Package | May import from `agents.` | May import from `pipeline.` |
|---|---|---|
| `core` | `core` | `common` |
| `evidence` | `core`, `evidence` | `common`, `silver`, `bronze` |
| `silver` | `core`, `evidence`, `silver` | any |
| `gold` | `core`, `evidence`, `gold` | any |
| `cli` | any | any |

`silver` and `gold` never import each other. Nothing outside `cli` imports `cli`. The current
imports already follow these rules. One private name crosses modules today: `graph._cap`, used by
`classify_agent` and `cli`. It becomes public as `agents.core.llm.cost_cap()`, since it reads the
LLM budget (`AGENT_COST_CAP_USD`).

### What has to change with the move

- **Prompt location.** `render.PROMPTS_DIR` is `Path(__file__).parent / "prompts"`; in `core/` it
  becomes `Path(__file__).parents[1] / "prompts"`. The prompts don't move, so
  `evals.run_evals.current_prompt_hash()` (which hashes each prompt's path relative to
  `PROMPTS_DIR`) returns the same value before and after.
- **Agent registration.** `approve._load_registrations` imports agent modules by dotted name:
  `agents.silver.schema`, `agents.silver.dq`, `agents.gold.design`. The `AGENT_MODULES` env var
  keeps working, with new-style names.
- **Entry points.** The Makefile calls `python -m agents.cli.run`, `agents.cli.approve`,
  `agents.cli.report`, `agents.silver.classify`. Target names don't change. No compatibility
  shims are left at the old paths.
- **Tests, evals and docs** that import the old paths, or patch by dotted string (e.g.
  `"agents.render.PROMPTS_DIR"`), are updated. Path mentions in comments (`dbt_project.yml`,
  `rule_types.py`) too.
- **Docker image.** No change. The Dockerfile copies only `agents/__init__.py` before an editable
  install, and subpackages resolve from the mounted source, as `pipeline.common` already does.

`tests/test_layout.py` gets the old module paths in its `MOVED` list, so a leftover reference
fails the suite, plus a boundary test that parses every `agents/**/*.py` with `ast` and checks the
import rules above.

---

## Part 2 — Agent state in Postgres

### Approaches considered

| Option | Trade-off |
|---|---|
| **A. `agent` schema in the existing `warehouse` database, owned by a new `agent` role** (chosen) | Same server, same backups, same role pattern as `silver`/`gold`/`gold_proposal`. Isolation comes from grants. |
| B. A separate `agents` database on the same server | Stronger isolation, but a second database for the test fixture to create and drop, and grants already give the isolation needed. |
| C. Keep SQLite, move the file off the bind mount | Fixes the corruption risk only. Keeps the lock, the WAL workaround and a second storage technology. |

### Driver

`langgraph-checkpoint-postgres` needs psycopg 3. Agent code (`state_db`, the checkpointer, the
report, the migration) uses psycopg 3. `pipeline/` keeps psycopg2. Moving the pipeline over is a
separate, optional change. New pins: `langgraph-checkpoint-postgres==3.2.1`,
`psycopg[binary]==3.3.9`, `psycopg-pool==3.3.3`. `langgraph-checkpoint-sqlite` is removed.

### Role and schema

- New role `agent` (login, password from `PG_AGENT_PASSWORD`, default `agent`), created by
  `pipeline.common.db.bootstrap` like the others, with `search_path = agent`.
- New schema `agent`, owned by role `agent`. No grants to `pipeline`, `dbt_gold` or
  `dbt_proposal`.
- Agent code connects as `agent` with `search_path=agent`, `autocommit=True`, dict rows.

### Tables

The five `state_db` tables and `classify_queued` are ported column for column:

| SQLite | Postgres |
|---|---|
| `TEXT` | `text` |
| `REAL` | `double precision` |
| `INTEGER` | `bigint` |
| `llm_calls.id INTEGER PRIMARY KEY AUTOINCREMENT` | `bigint generated by default as identity primary key` |
| `INSERT OR REPLACE` | `INSERT … ON CONFLICT (<pk>) DO UPDATE SET …` |
| `?` placeholders | `%s` |
| `sqlite3.IntegrityError` | `psycopg.errors.UniqueViolation` |

`state_db.connect` keeps creating tables with `CREATE TABLE IF NOT EXISTS`, as it does now. The
SQLite-only enrichment primary-key migration (`_migrate_enrichment_pk`) is dropped: Postgres
tables start with the composite `(task, key)` key.

`state_db.connect(path)` becomes `state_db.connect(settings)`. `Settings.agent_db` goes away once
nothing reads it. The migration script reads the old file from `settings.state_dir / "agents.db"`.

### Checkpoints

`make_checkpointer` returns a `PostgresSaver` on its own psycopg 3 connection (autocommit, dict rows,
`search_path=agent`), with `setup()` run once per process. Its tables (`checkpoints`,
`checkpoint_blobs`, `checkpoint_writes`, `checkpoint_migrations`) land in the `agent` schema. The
`_RollbackJournalSaver` subclass and its test are deleted.

### Report

`make agent-report` queries Postgres instead of opening the SQLite file read-only. It still treats
a missing table as zero (checked with `to_regclass`) and still never creates anything. The
`--db PATH` option is removed.

### Migrating existing state

`python -m agents.cli.migrate_state` (`make migrate-agent-state`), run in the container. It lives
in `agents/cli/` because it is an entry point, and so tests can import it (`scripts/` is not a
package):

1. Opens `state/agents.db` read-only. Refuses if the file is missing.
2. Refuses if any `agent.*` state table already has rows, so it can't run twice by accident.
3. **Pending proposals.** LangGraph checkpoints are not copied: the SQLite and Postgres savers
   store them differently. A proposal whose status is `proposed` or `needs_human` would lose its
   paused graph. The script lists them and refuses. With `--abandon-pending`, it copies them as
   `rejected`, with `approved_by = 'migration'`,
   `reason = 'superseded: agent state moved to Postgres'` and `decided_at` set to now. The
   intended path is to approve or reject them with `make approve`/`make reject` first.
4. Copies `llm_cache`, `llm_calls` (keeping `id`, then moving the identity sequence past the max),
   `proposals`, `category_map`, `enrichment`, `classify_queued` (if present) in one transaction.
5. Checks row counts match per table and prints them. Leaves the SQLite file untouched as a
   backup.

As of 2026-12-01 the file holds 129 cache rows, 168 calls, 21 proposals (1 `proposed`,
4 `needs_human`), 96 category-map rows, 4,649 enrichment rows and 62 checkpoints.

### Tests

The session fixture already creates a throwaway Postgres database. A new function-scoped fixture
drops and recreates the `agent` schema, so each test starts with empty agent state, as a fresh
`tmp_path` SQLite file gives today. Tests that used SQLite-specific behaviour (journal mode,
enrichment PK migration, the `sqlite_master` lookup in the report) are replaced, not ported.

## Risks

| Risk | Mitigation |
|---|---|
| A paused proposal becomes un-approvable after the move | Migration refuses while any are pending; `--abandon-pending` records why. |
| `dbt_proposal` (runs LLM SQL) reads LLM inputs/outputs | No grants on `agent`; a test connects as each other role and expects permission denied. |
| Classification runs share one connection across a thread pool | psycopg 3 connections serialise their own use; `state_db._x` keeps its lock and still materialises rows inside it. The concurrent `log_call` test is kept. |
| Eval hash drifts during Part 1 | Prompts don't move; the hash is recorded before and compared after. |
| `make agents` can't reach Postgres | `docker compose run` already waits for Postgres to be healthy; `make db-init` creates the role. |

# Layer folders and Postgres serving layer — design

Date: 2026-12-01
Status: draft, awaiting approval

## Intent

This repo will be demoed and questioned in a round-2 interview. Two problems:

1. **The layout doesn't show the medallion shape.** `pipeline/` is flat. `bronze.py` and `gold.py` are
   single files next to shared helpers. The dbt project sits apart from the rest in a root `dbt/`. A
   reviewer should be able to open the repo and see bronze → silver → gold, with each folder named
   after the layer its code writes to.
2. **dbt runs inside the Spark Python process** (dbt-spark `method: session`). That's hard to explain
   and isn't how dbt normally runs. Moving silver and gold to a Postgres database (run in Docker) lets
   dbt run standalone against a normal database server, which is easy to explain.

## Goals

- Folders follow the layers: a folder is named after the layer its code writes to. Shared code goes
  in `common/` and the run entrypoint in `orchestration/`.
- Bronze stays as Delta, written by Spark. Silver is written by Spark to Postgres. Gold is built by
  dbt in Postgres, and dbt runs as a standalone command.
- `make run`, `make test` and the agents all keep working. The full test suite passes after each part.

## Non-goals

- No change to the bronze → silver transformation logic (rules, enrichment, quarantine,
  row-conservation check, circuit breaker).
- No change to what the gold models compute. Only their SQL dialect changes.
- No change to the LLM agents' behaviour beyond what the storage move forces.
- No orchestrator framework (Airflow, Dagster). `run_pipeline` stays a plain Python entrypoint.

## Anti-goals (failure even if it "works")

- A broken or half-migrated repo on interview day. Each part must land on its own green.
- A silver table left half-written after a failed run, so that gold reads partial data.
- Weakening the gold agent's SQL guard: LLM-written SQL must stay sandboxed on Postgres just as it
  is on Spark today.

## Constraints

- Everything runs from `docker compose`. No cloud services.
- Tests run under `make test` (containers) and CI (`.github/workflows/ci.yml`, run by hand only).
- Query `state/agents.db` only from inside the container, never with host sqlite.
- Historical files under `proposals/` and `docs/` keep their old paths. They're records.

---

## Part 1 — Folder restructure

### Approaches considered

| Option | Trade-off |
|---|---|
| **A. `pipeline/gold_dbt/` holds only the dbt project; the dbt runner goes in `orchestration/`** (chosen) | Gold folder is pure dbt/SQL. The runner is Spark↔dbt glue, so it sits with orchestration. |
| B. `pipeline/gold/` Python package with the runner plus a `dbt/` subfolder | Looks like bronze and silver, but mixes Python glue into the gold folder. |
| C. Rename top-level to `medallion_pipeline/` | Clearer name, but more import churn for no structural gain. |

### Target layout

```
pipeline/
  __init__.py
  common/          settings.py, spark.py, meta.py, text.py, trace.py
  bronze/          ingest.py            (was pipeline/bronze.py)
  silver/          unchanged contents   (engine, contracts, rule_types*, enrich, drift, interface, ...)
  gold_dbt/        dbt_project.yml, profiles.yml, models/, macros/, tests/   (was root dbt/)
  orchestration/   run_pipeline.py, alerts.py, dbt_runner.py (was pipeline/gold.py)
```

### What changes

- Python imports across `pipeline/`, `agents/`, `evals/`, `tests/`, `scripts/` (~120 lines).
- `Settings.dbt_dir` → `root / "pipeline" / "gold_dbt"`.
- Relative paths in `dbt_project.yml` (`seed-paths`, `target-path`, `log-path`, `clean-targets`)
  move from `../` to `../../` because the project is now two levels deep.
- `Makefile` module paths (`pipeline.run_pipeline` → `pipeline.orchestration.run_pipeline`,
  `pipeline.gold docs`, `pipeline.trace`, `pipeline.silver.drift`), `docker-compose.yml` `command`,
  `Dockerfile` `COPY .../__init__.py` lines, and `pyproject.toml` packages (switch to package
  discovery so subpackages are included).
- Hard-coded `dbt/` paths in tests (`test_gold_agent`, `test_interface`, `test_prompt_snapshots`,
  `test_schema_agent`, `test_dq_agent`), `evals/run_evals.py`, docstrings and agent prompts that
  mention `dbt/models/...`.
- Prompt snapshots (`tests/snapshots/`) are regenerated if their text mentions the moved paths.
- README gets a short layout section.

**Done when:** `make test` is fully green and `make run` produces the same bronze, silver and gold
tables as before.

---

## Part 2 — Postgres for silver and gold

### Approaches considered

| Option | Trade-off |
|---|---|
| **A. Silver and gold in Postgres; bronze and `meta.*` stay Delta** (chosen) | dbt runs standalone. Spark transformations unchanged. Lose Delta versioning for silver and gold. |
| B. Silver in Delta and copied to Postgres; gold in Postgres | Keeps Delta history for silver, but writes everything twice. The owner chose not to do this. |
| C. Everything stays in Spark; add a Spark Thrift Server so dbt connects over the network | No dialect changes, but needs two more containers (Thrift server + shared metastore DB) and is harder to explain. |

### Target data flow

```
raw CSV ──Spark──▶ bronze.tickets (Delta)
                    │
                    └─Spark rules─▶ silver.tickets, silver.tickets_quarantine (Postgres)
                                       │
                                       └─dbt-postgres─▶ gold.* (Postgres)
meta.* (run log, manifest, alerts, column_tags) stays Delta
```

### Design

**Infrastructure**
- New `postgres` service in `docker-compose.yml` (official image, pinned version, named volume,
  healthcheck). `app` and `dev` depend on it being healthy.
- **Three database roles** (decided by the owner):

  | Role | Rights | Used by |
  |---|---|---|
  | `pipeline` | owns schema `silver`; create/replace tables, `COMMENT ON` | Spark JDBC silver write, psycopg swap |
  | `dbt_gold` | `SELECT` on `silver`; owns `gold` | production `dbt build` |
  | `dbt_proposal` | `SELECT` on `silver`; owns `gold_proposal` only; no rights on `gold` | gold-agent validation of LLM SQL |

  None is a superuser. Connection settings from env: `PG_HOST`, `PG_PORT`, `PG_DB`, admin
  `PG_ADMIN_USER`/`PG_ADMIN_PASSWORD`, plus a user/password pair per role. Defaults go in
  `.env.example`; all of them go in `Settings`.
- **Role bootstrap:** an idempotent `pipeline.common.db.bootstrap(settings)` uses the admin
  credentials to create the schemas, roles and grants if missing. It runs at the start of
  `run_pipeline`, in the test fixtures, and as `make db-init`. It doesn't rely on
  `docker-entrypoint-initdb.d`, which only runs on a fresh volume. CI uses the same function.
- Postgres JDBC driver added to the Spark session (`spark.jars.packages` with
  `org.postgresql:postgresql`).
- Python dependency changes: drop `dbt-spark[session]`, add `dbt-postgres` (same minor version as
  `dbt-core`) and `psycopg` (for DDL and comments run outside Spark).

**Silver write (`pipeline/silver/`)**
- The transformation code is unchanged. Only `engine._write` changes.
- **Atomic swap:** Spark writes to `silver.<table>__staging` over JDBC. Then, in one Postgres
  transaction: drop the old table, rename staging to the real name, re-apply column comments.
  A failed JDBC write leaves the live table untouched.
- Column descriptions: `ALTER TABLE ... ALTER COLUMN ... COMMENT` (Spark SQL) becomes
  `COMMENT ON COLUMN` run through psycopg.
- `meta.column_tags` stays in Delta, unchanged.

**Reading silver back into Spark**
- One helper in `common/` (e.g. `read_silver(spark, settings, table)`) returns a DataFrame via
  `spark.read.jdbc`. Callers switch from `spark.table("silver.…")` to it: `trace.py`,
  `agents/gold_agent.py` (`_silver_columns`), `agents/profiler.py`, and the masked agent view in
  `agents/tools.py`. The agents' Spark-SQL tools keep working, because they query a temp view
  registered over that DataFrame.

**Gold (`pipeline/gold_dbt/`)**
- `profiles.yml` becomes `type: postgres`, reading credentials with `env_var()`.
- `dbt_project.yml`: drop `+file_format: delta`.
- `sources.yml`: silver source points at the Postgres `silver` schema. Its `data_type` entries
  **stay logical types** (`string`, `timestamp`, `double`, `int`). `pipeline/silver/interface.py`
  reads them as gold's silver interface and checks them against the silver contract. The real
  Postgres column types come from the JDBC write. (Builder's call, recorded.)
- `profiles.yml` has two targets: `prod` (role `dbt_gold`) and `proposal` (role `dbt_proposal`).
  The gold agent's validation always uses `--target proposal`.
- Dialect rewrites: `cast(... as string)` → `cast(... as text)`;
  `unix_timestamp(a) - unix_timestamp(b)` → `extract(epoch from a - b)`;
  `sha2(x, 256)` → `encode(sha256(convert_to(x, 'UTF8')), 'hex')` (in the `dim_key` macro and two
  marts); `cast('Infinity' as double)` → `'Infinity'::double precision`.
- `dim_key` hashes must stay deterministic. They don't have to match the old Spark values, because
  gold is fully rebuilt.

**Orchestration**
- `dbt_runner.py` keeps the same `run_dbt(settings, args) -> DbtRunResult` interface. It still calls
  `dbtRunner().invoke(...)` in Python, so failure collection stays the same, but it no longer needs a
  SparkSession or the `${env:}` guard. dbt can also be run by hand:
  `dbt build --project-dir pipeline/gold_dbt --profiles-dir pipeline/gold_dbt`.
- `make docs` serves dbt docs against Postgres.
- The run log's `delta_versions` keeps bronze. For silver and gold it records row counts instead.

**Gold agent (`agents/gold_agent.py`, `agents/gold_sql_guard.py`, gold prompt)**
- Validation builds proposals with dbt-postgres into schema `gold_proposal`, then drops it
  (`DROP SCHEMA ... CASCADE` via psycopg).
- SQL guard switches sqlglot to `read="postgres"` and uses a Postgres function allow-list. It must
  reject `pg_read_file`, `pg_ls_dir`, `lo_import`, `COPY`, `dblink`, `set_config`, and anything
  outside the allow-list. Existing adversarial guard tests are ported to Postgres equivalents.
- **Defence in depth:** validation runs as `dbt_proposal`, which can't write `gold` even if the
  guard misses something.
- **Exploration stays in Spark** (decided by the owner): `run_sql` and `profile_column` keep
  running Spark SQL over the masked view, which is now built from silver read via JDBC. They keep
  the existing Spark allow-list. The prompt states the split plainly: explore with Spark SQL
  tools, write models in PostgreSQL. `GOLD_FUNCS` becomes its own Postgres allow-list and no
  longer derives from the Spark list. Moving exploration to Postgres is a known follow-up.
- Prompt snapshots are regenerated.
- **Existing approved gold models** (`mart_site_*`, `schema_agent_*.yml`, etc.) get a mechanical
  dialect port. Their logic is unchanged, and the commit message records it as a dialect port of
  approved models. (Builder's call.)
- **Existing gold proposals** (checked 2026-12-01 in `state/agents.db`):
  - `gold-20261130-34f4`, approved: already promoted as `mart_site_incident_service_pressure.sql`.
    It gets the dialect port with the other models. No DB change.
  - `gold-20261130-3130` and `gold-20261130-3c04`, needs_human: both failed before producing usable
    SQL (missing silver table; placeholder render error). Reject both via
    `python -m agents.approve reject <id> --reason "superseded: gold moved to Postgres"`. The
    status enum has no `expired`, and `promote_decided` only re-runs static checks, so leaving them
    open risks promoting Spark SQL later. Their `proposals/gold/*.md` records stay as history.
  - Done includes **one live gold-agent run on Postgres** (needs the OpenAI key; the owner agreed):
    propose → validate as `dbt_proposal` → review → approve or reject → `make run` green. This
    proves the full agent loop works on the new stack.
- **LLM evals are part of done** (the owner agreed): after the prompt changes, run `make eval`.
  Promote a new baseline with `make eval-promote` only if no canary fails and no score drops more
  than 0.02. If one does, report it; don't force it.

**Lineage (`make trace`)**
- Bronze version is still read from Delta. Silver lineage reads current Postgres rows. The
  "silver Delta version" field is dropped or reported as not applicable.

**Tests and CI**
- Tests that touch silver or gold need Postgres: the compose `postgres` service locally, a
  `services: postgres` container in CI.
- Each test run uses a fresh database or schema prefix so tests stay isolated.
- Pure tests (rule parsing, contracts, guards) stay database-free.

### What we give up (state in the interview)

Delta time travel and version history for silver and gold. Bronze keeps them, so any silver/gold
state can be rebuilt from a bronze version.

**Done when:** `make run` builds bronze (Delta), silver and gold (Postgres); `dbt build` works
standalone; the full test suite passes; both stale gold proposals are rejected; one live gold-agent
run completes on Postgres; `make eval` has run and its result has been reported.

---

## Delivery

- Two branches and two PRs: Part 1 first, Part 2 after Part 1 merges.
- Part 1 must not depend on Part 2. If Part 2 slips, Part 1 is the demo.

## Left to the builder

- Exact Postgres image tag and version pins (pick current stable, at least two weeks old).
- How tests isolate per-run state (database per session needs `CREATEDB` on the admin role;
  schema prefixes don't).
- Swapping silver and quarantine together in one transaction.
- Whether `trace` drops the silver-version field or shows "n/a".
- Exact Postgres function allow-list, starting from the Spark allow-list's equivalents.

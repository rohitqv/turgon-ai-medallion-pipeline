# Postgres Serving Layer Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Silver and gold move from Delta to Postgres. Bronze and `meta.*` stay Delta. dbt runs as a normal `dbt-postgres` project that can also be run standalone from the shell.

**Architecture:**
- A new `pipeline/common/db.py` owns everything Postgres: connection settings, role bootstrap, an atomic Spark→Postgres table swap (JDBC write to a staging table, then rename in one transaction), and reads back into Spark.
- The silver engine keeps all its Spark logic and only swaps its write. dbt switches adapter, and the gold SQL is ported to the Postgres dialect.
- The gold agent validates LLM SQL as a least-privilege role. Its exploration tools keep running Spark SQL over a masked temp view built from silver read via JDBC.

**Tech Stack:**
- PySpark 3.5.3 + Delta 3.2.1 (bronze/meta)
- PostgreSQL 16, Postgres JDBC driver `org.postgresql:postgresql:42.7.4`
- dbt-core 1.8.9 + dbt-postgres 1.8.2, psycopg2-binary 2.9.10
- sqlglot 26 (`postgres` dialect)
- pytest, Docker Compose

**Spec:** `docs/superpowers/specs/2026-12-01-layer-folders-and-postgres-serving-design.md` (Part 2). Builds on Part 1 (PR #6, branch `refactor/layer-folders`). This plan's branch, `feat/postgres-serving`, is stacked on it.

## Global Constraints

- Bronze (`bronze.*`) and `meta.*` stay Delta in the Spark warehouse. Only silver and gold move to Postgres.
- The bronze → silver transformation logic doesn't change. Only the write and read of silver change.
- Gold models compute the same things as before. Only the dialect changes. The value assertions in `tests/test_gold.py` are the regression guard and keep their expected values.
- There are three login roles plus an admin, with the rights in the spec's table and none of them a superuser:
  - `pipeline`: owns `silver`.
  - `dbt_gold`: reads `silver`, owns `gold`.
  - `dbt_proposal`: reads `silver` and `gold`, owns `gold_proposal`, and cannot write `gold`.
- Env vars, with local-demo defaults in both `Settings` and `.env.example`:
  - `PG_HOST` (`postgres`), `PG_PORT` (`5432`), `PG_DB` (`warehouse`)
  - `PG_ADMIN_USER` (`postgres`), `PG_ADMIN_PASSWORD` (`postgres`)
  - `PG_PIPELINE_PASSWORD` (`pipeline`), `PG_DBT_GOLD_PASSWORD` (`dbt_gold`), `PG_DBT_PROPOSAL_PASSWORD` (`dbt_proposal`)
- `sources.yml` silver `data_type` values stay logical (`string`, `timestamp`, `double`, `int`).
- The gold agent's `run_sql`/`profile_column` stay Spark SQL. Model SQL is PostgreSQL. The prompt says so.
- Delta time travel for silver and gold is given up. `make trace` and the run log no longer report silver/gold Delta versions.
- Query `state/agents.db` only from inside the container, never with host sqlite.
- Tests run in the container with `make test` / `make test-file f=...`. CI gets a Postgres service.
- On macOS, use `git grep -P` (not `-E`) for `\b` patterns.
- Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **A failed silver write mid-run.** The JDBC write dies partway (executor error, Postgres restart). Expect the live `silver.tickets`/`silver.tickets_quarantine` to be untouched and no `__staging` table left behind. Pinned by `test_failed_write_keeps_live_tables` (Task 2).
2. **Integer division in the gold port.** `count(x) / count(*)` gives a decimal in Spark but truncates to 0 in Postgres. Expect `sla_coverage_pct` and every other ratio column to be fractional. Pinned by `test_ratio_columns_are_fractional` (Task 4).
3. **dbt creating schemas it doesn't own.** dbt-postgres issues `create schema if not exists gold`. Expect `dbt_gold` and `dbt_proposal` to run that without `CREATE` on the database. Pinned by `test_dbt_roles_can_create_schema_if_not_exists` (Task 1).
4. **LLM SQL reaching server-side Postgres functions.** `pg_read_file`, `lo_import`, `dblink`, `set_config`, `current_setting`, `query_to_xml`, `copy`, and `pg_catalog.*` must all be rejected by the guard. Even if one gets through, `dbt_proposal` can't write `gold`. Pinned by `test_guard_rejects_pg_server_functions` (Task 6) and `test_dbt_proposal_cannot_write_gold` (Task 1).
5. **First `make run` on a fresh Postgres volume.** Expect bootstrap to create roles, schemas and grants, and the run to succeed without any manual step. Checked in Task 7, Step 3.
6. **Tests writing to the real `warehouse` database.** Any test that builds its own `Settings` from `get_settings()` must still land in the per-session test database. Pinned by `test_tests_never_touch_warehouse_db` (Task 1).

---

### Task 1: Postgres service, settings, role bootstrap

**Files:**
- Create: `pipeline/common/db.py`, `tests/test_db.py`
- Modify: `pipeline/common/settings.py`, `docker-compose.yml`, `.env.example`, `.github/workflows/ci.yml`, `Makefile` (`db-init`), `pyproject.toml` (add `psycopg2-binary==2.9.10`, `dbt-postgres==1.8.2`; keep `dbt-spark` until Task 4), `tests/conftest.py`

**Interfaces:**
- Produces:
  - `pipeline.common.settings.PgSettings`, a frozen dataclass: `host: str, port: int, db: str, admin_user: str, admin_password: str, passwords: dict[str, str]`. `passwords` is keyed by role name. `Settings.pg: PgSettings` is filled from the env vars in Global Constraints.
  - In `pipeline.common.db`:
    - `ROLES = ("pipeline", "dbt_gold", "dbt_proposal")`
    - `SCHEMA_OWNERS = {"silver": "pipeline", "gold": "dbt_gold", "gold_proposal": "dbt_proposal"}`
    - `connect(settings, role: str = "admin") -> psycopg2.extensions.connection`. `role` is `"admin"` or a member of `ROLES`.
    - `bootstrap(settings) -> None`
    - `reset_schema(settings, schema: str) -> None`: as admin, drop the schema with cascade, recreate it with its owner, and re-apply grants.
- Produces (tests): a session fixture `settings` in `tests/conftest.py` whose `pg.db` is a fresh database `t_<8 hex>`, created and bootstrapped at session start and dropped `WITH (FORCE)` at the end.

- [ ] **Step 1: Write the failing tests** in `tests/test_db.py`:
  - `test_bootstrap_is_idempotent(settings)`: call `bootstrap(settings)` twice. Then `pg_namespace` joined to `pg_roles` returns owners `{"silver": "pipeline", "gold": "dbt_gold", "gold_proposal": "dbt_proposal"}`.
  - `test_no_role_is_superuser(settings)`: `select rolname from pg_roles where rolsuper and rolname = any(%s)` with `ROLES` returns `[]`.
  - `test_dbt_proposal_cannot_write_gold(settings)`: as `dbt_proposal`, `create table gold.x (a int)` raises `psycopg2.errors.InsufficientPrivilege`.
  - `test_dbt_gold_cannot_write_silver(settings)`: as `dbt_gold`, `create table silver.x (a int)` raises `InsufficientPrivilege`.
  - `test_dbt_roles_read_silver_tables_created_later(settings)`: as `pipeline`, `create table silver.later (a int)` and insert one row. Then `select count(*) from silver.later` returns `1` as both `dbt_gold` and `dbt_proposal`.
  - `test_dbt_proposal_reads_gold(settings)`: as `dbt_gold`, `create table gold.g (a int)`. As `dbt_proposal`, `select count(*) from gold.g` returns `0`.
  - `test_dbt_roles_can_create_schema_if_not_exists(settings)`: `create schema if not exists gold` as `dbt_gold`, and `create schema if not exists gold_proposal` as `dbt_proposal`, both succeed.
  - `test_reset_schema_empties_and_keeps_owner(settings)`: create `gold_proposal.t` as `dbt_proposal`, call `reset_schema(settings, "gold_proposal")`. The table is gone and the owner is still `dbt_proposal`.
  - `test_settings_pg_from_env(monkeypatch, tmp_path)`: set `PG_HOST=h`, `PG_PORT=6543`, `PG_DBT_GOLD_PASSWORD=s`. `get_settings(tmp_path).pg` has `host == "h"`, `port == 6543` and `passwords["dbt_gold"] == "s"`. With the env vars unset, defaults are `postgres`, `5432`, `warehouse`.

- [ ] **Step 2: Add the compose service, then run the tests to see them fail**
  - `docker-compose.yml`: add a `postgres` service with `image: postgres:16.4`, `environment: POSTGRES_USER: ${PG_ADMIN_USER:-postgres}`, `POSTGRES_PASSWORD: ${PG_ADMIN_PASSWORD:-postgres}`, `POSTGRES_DB: ${PG_DB:-warehouse}`, a named volume `pgdata:/var/lib/postgresql/data`, and a healthcheck `pg_isready -U ${PG_ADMIN_USER:-postgres}` (interval 2s, retries 30).
  - `app` and `dev` get `depends_on: postgres: condition: service_healthy` and `PG_HOST: postgres`.
  - Rebuild and restart the dev container: `make dev-down; docker compose build && make dev-up`.

  Run: `make test-file f=tests/test_db.py`
  Expected: FAIL with `ImportError` (no `pipeline.common.db`) or `AttributeError` (no `Settings.pg`).

- [ ] **Step 3: Implement `PgSettings`, `get_settings` env reading, and `db.connect` / `bootstrap` / `reset_schema`**

  `bootstrap` connects as admin with `autocommit=True` and is idempotent:
  - For each role: `create role <r> login password %s` if it's missing from `pg_roles`, else `alter role <r> password %s`.
  - `revoke create on schema public from public`.
  - For each schema in `SCHEMA_OWNERS`: `create schema if not exists <s> authorization <owner>`.
  - `grant usage on schema silver to dbt_gold, dbt_proposal`
  - `grant select on all tables in schema silver to dbt_gold, dbt_proposal`
  - `alter default privileges for role pipeline in schema silver grant select on tables to dbt_gold, dbt_proposal`
  - `grant usage on schema gold to dbt_proposal`
  - `grant select on all tables in schema gold to dbt_proposal`
  - `alter default privileges for role dbt_gold in schema gold grant select on tables to dbt_proposal`

  Build identifiers with `psycopg2.sql.Identifier`, never string formatting. If `test_dbt_roles_can_create_schema_if_not_exists` fails with a privilege error, grant `create on database` to `dbt_gold` and `dbt_proposal`, and record that as a ruling.

  `tests/conftest.py` `settings`:
  - As admin on the default db: `create database t_<uuid8>`.
  - Set `os.environ["PG_DB"]` to that name for the whole session, so any test or code path that calls `get_settings()` directly (for example `test_run_pipeline._fresh`) also lands in the test database and never in `warehouse`.
  - `dataclasses.replace` `pg` with the new db name, then `bootstrap`, then yield.
  - Teardown: restore `PG_DB`, then `drop database ... with (force)`.

  Add `test_tests_never_touch_warehouse_db(settings)` to `tests/test_db.py`: `get_settings().pg.db == settings.pg.db != "warehouse"`.

  Also:
  - `Makefile`: `db-init:` → `$(RUN) python -c "from pipeline.common.settings import get_settings; from pipeline.common.db import bootstrap; bootstrap(get_settings())"`.
  - `.env.example`: all eight `PG_*` vars with their defaults.
  - `ci.yml`: add `services: postgres: image: postgres:16.4` with `POSTGRES_PASSWORD: postgres`, `POSTGRES_DB: warehouse`, ports `5432:5432`, health options `--health-cmd pg_isready --health-interval 2s --health-retries 30`, and job `env: PG_HOST: localhost`.

- [ ] **Step 4: Run tests**

  Run: `make test-file f="tests/test_db.py tests/test_layout.py"`
  Expected: PASS.

  Then run `make test` to confirm the 653 existing tests are still green, now with Postgres starting up.

- [ ] **Step 5: Commit**: `feat(db): Postgres service, settings and least-privilege role bootstrap`

---

### Task 2: Spark ↔ Postgres table I/O with atomic swap

**Files:**
- Modify: `pipeline/common/db.py`, `pipeline/common/spark.py` (JDBC driver)
- Create: `tests/test_db_io.py`

**Interfaces:**
- Consumes: `connect`, `bootstrap`, `ROLES` (Task 1).
- Produces, in `pipeline.common.db`:
  - `jdbc_url(settings) -> str`, returning `jdbc:postgresql://{host}:{port}/{db}`.
  - `write_tables_atomic(spark, settings, schema: str, frames: dict[str, DataFrame], comments: dict[str, dict[str, str]] | None = None) -> None`: writes as `pipeline`. Each frame goes to `<schema>.<table>__staging` via JDBC (`mode("overwrite")`, `driver=org.postgresql.Driver`). Then, in ONE psycopg2 transaction as `pipeline`, for each table: `drop table if exists <t>`, `alter table <t>__staging rename to <t>`, then `comment on column` for each `comments[t]` entry. On any exception, drop every `__staging` table it created and re-raise.
  - `read_table(spark, settings, schema: str, table: str, role: str = "pipeline") -> DataFrame`, via `spark.read.jdbc`.
  - `list_tables(settings, schema: str) -> list[str]`: sorted base-table names from `information_schema.tables`.
  - `columns(settings, schema: str, table: str) -> list[tuple[str, str]]`: `(column_name, data_type)` in ordinal order.
  - `table_oid(settings, schema: str, table: str) -> int | None`: `to_regclass(...)::oid`. A rewrite gives a new oid.
- `get_spark` passes `extra_packages=["org.postgresql:postgresql:42.7.4"]` to `configure_spark_with_delta_pip`.

- [ ] **Step 1: Write the failing tests** in `tests/test_db_io.py`. Use the `spark` and `settings` fixtures; tables live under `silver`.
  - `test_roundtrip_types`: a frame with `string`, `timestamp`, `double`, `int`, `boolean` and `array<string>` columns (one row, plus one all-null row). `write_tables_atomic(..., "silver", {"rt": df})`, then `read_table` gives the same rows and the same Spark types.
  - `test_swap_replaces_rows_and_drops_staging`: write 3 rows, then 1 row. `read_table` has 1 row. `list_tables(settings, "silver")` contains `"rt2"` and no name ending in `__staging`.
  - `test_failed_write_keeps_live_tables`: write `{"a": 2 rows, "b": 2 rows}`. Then call again with `"a"` valid and `"b"` = `spark.range(3).select(F.raise_error(F.lit("boom")).alias("x"))`. It raises. `a` and `b` still have their 2 original rows, and no `__staging` tables remain.
  - `test_comments_applied`: `comments={"c": {"x": "it's a note"}}`. `select col_description('silver.c'::regclass, 1)` returns `"it's a note"`.
  - `test_dbt_roles_can_read_swapped_table`: after a swap, `select count(*) from silver.<t>` works as `dbt_gold`.

- [ ] **Step 2: Run to see them fail**

  Run: `make test-file f=tests/test_db_io.py`
  Expected: FAIL, `ImportError: cannot import name 'write_tables_atomic'`.

- [ ] **Step 3: Implement the functions above and the JDBC package**

- [ ] **Step 4: Run tests**

  Run: `make test-file f="tests/test_db_io.py tests/test_db.py tests/test_spark.py"`
  Expected: PASS.

- [ ] **Step 5: Commit**: `feat(db): atomic Spark-to-Postgres table swap and JDBC reads`

---

### Task 3: Silver engine writes to Postgres

**Files:**
- Modify: `pipeline/silver/engine.py` (`build_silver` signature, `_write`, `_write_tags_and_comments`), `pipeline/orchestration/run_pipeline.py` (`build_silver` call only), `tests/test_silver_engine.py`, and `agents/tools.py` if it calls `build_silver` (`git grep -n "build_silver("`)

**Interfaces:**
- Consumes: `write_tables_atomic`, `read_table` (Task 2).
- Produces: `build_silver(spark, contract, rules, seeds_dir, run_id, run_date, quarantine_fail_rate, settings: Settings) -> SilverResult`. It writes `silver.<source>` and `silver.<source>_quarantine` to Postgres in one `write_tables_atomic` call, with column comments from `contract.columns[*].description`. `meta.column_tags` is still written to Delta exactly as before.

- [ ] **Step 1: Update tests first** in `tests/test_silver_engine.py`:
  - Pass `settings` into the `build_silver` helper (line ~59).
  - Replace every `spark.table(SILVER)` / `spark.table(QUAR)` with `read_table(spark, settings, "silver", "engine_fx")` / `(..., "engine_fx_quarantine")`. `SILVER`/`QUAR` stay as the `meta.column_tags` keys.
  - Add `test_silver_comments_in_postgres`: after a build, `col_description` on `silver.engine_fx` for a column the fixture contract describes equals that description.
  - The existing circuit-breaker test (~line 233-238) must keep asserting that a tripped run leaves the previous silver rows unchanged. It now reads via `read_table`.

- [ ] **Step 2: Run to see them fail**

  Run: `make test-file f=tests/test_silver_engine.py`
  Expected: FAIL, `TypeError: build_silver() takes 7 positional arguments` or the tables are missing in Postgres.

- [ ] **Step 3: Implement**
  - Delete the Delta `_write`.
  - Make one `write_tables_atomic(spark, settings, "silver", {source: silver_df, f"{source}_quarantine": q_df}, comments={source: {...}})` call in place of the two `_write` calls.
  - `_write_tags_and_comments` keeps only the `meta.column_tags` part. The Spark `ALTER TABLE ... COMMENT` loop is removed.
  - Pass `settings` from `run_pipeline`.

- [ ] **Step 4: Run tests**

  Run: `make test-file f="tests/test_silver_engine.py tests/test_tools.py tests/test_dq_agent.py"`
  Expected: PASS.

- [ ] **Step 5: Commit**: `feat(silver): write silver and quarantine to Postgres atomically`

---

### Task 4: Gold dbt project on Postgres

**Files:**
- Modify:
  - `pipeline/gold_dbt/profiles.yml`, `dbt_project.yml`, `models/sources.yml`, `macros/dim_key.sql`, all 11 `models/gold/*.sql`
  - `pipeline/orchestration/dbt_runner.py`
  - `pipeline/orchestration/run_pipeline.py` (gold stage only)
  - `pyproject.toml` (remove `dbt-spark[session]`)
  - `tests/test_gold.py`
- Create: `tests/test_dbt_standalone.py`

**Interfaces:**
- Consumes: `bootstrap`, `write_tables_atomic`, `read_table`, `list_tables` (Tasks 1-2).
- Produces:
  - `pipeline.orchestration.dbt_runner.run_dbt(settings, args: list[str], target: str = "prod") -> DbtRunResult`. It no longer takes `spark`. It passes `--target`, `--project-dir`, `--profiles-dir`, `--target-path`, `--log-path`. While `dbtRunner().invoke` runs, it sets these env vars in `os.environ` and restores them afterwards: `DBT_PG_HOST`, `DBT_PG_PORT`, `DBT_PG_DB`, `DBT_PG_GOLD_PASSWORD`, `DBT_PG_PROPOSAL_PASSWORD`, all from `settings.pg`.
  - `DbtRunResult` is unchanged. `no_variable_substitution` is no longer used here.
  - `profiles.yml`: profile `medallion`, `target: prod`, outputs `prod` (user `dbt_gold`, schema `gold`) and `proposal` (user `dbt_proposal`, schema `gold_proposal`). Both are `type: postgres`, `threads: 4`, with host/port/dbname/password from `env_var('DBT_PG_*', <default>)`, using the same defaults as Global Constraints.

- [ ] **Step 1: Port the tests first**
  - **`tests/test_gold.py`:**
    - The fixture writes silver with `write_tables_atomic(spark, settings, "silver", {"tickets": df, "tickets_quarantine": empty})`. Drop the `bronze.tickets` write: no gold model reads bronze.
    - It calls `run_dbt(settings, ["seed"])` then `run_dbt(settings, ["build"])`.
    - Add a helper `gold(spark, settings, name)` returning `read_table(spark, settings, "gold", name, role="dbt_gold")`. Every `spark.table("gold.X")` becomes `gold(spark, settings, "X")`, and `spark.catalog.listTables("gold")` becomes `list_tables(settings, "gold")`.
    - **Keep every expected value.** `month = '2024-03-01'` filters become `F.col("month") == F.lit(datetime(2024, 3, 1))`.
  - **Add `test_ratio_columns_are_fractional`:** in `mart_sla_performance`, for the Plumbing/High/2024-03 row, `0 < sla_coverage_pct < 1` and `0 < sla_met_pct < 1`. In `mart_vendor_scorecard`, all of `sla_met_pct`, `escalation_rate`, `claimed_duplicate_rate` are within `[0, 1]`, and at least one is strictly between 0 and 1.
  - **`tests/test_dbt_standalone.py::test_dbt_build_runs_from_shell`:**
    - Arrange silver exactly as in the `tests/test_gold.py` fixture (extract that fixture's data/setup into a shared helper).
    - Run `subprocess.run(["dbt", "build", "--project-dir", str(settings.dbt_dir), "--profiles-dir", str(settings.dbt_dir), "--target-path", str(tmp/"t"), "--log-path", str(tmp/"l")], env={**os.environ, DBT_PG_*...})`.
    - Expect `returncode == 0` and `"gold" in` the schemas that `list_tables` sees non-empty.

- [ ] **Step 2: Run to see them fail**

  Run: `make test-file f="tests/test_gold.py tests/test_dbt_standalone.py"`
  Expected: FAIL. `run_dbt()` gets an unexpected argument, or the profile type is wrong.

- [ ] **Step 3: Port the dbt project**
  - **`dbt_project.yml`:** remove both `+file_format: delta` lines.
  - **`sources.yml`:** remove the `bronze` source (bronze isn't in Postgres, and no model reads it). The `silver` source and its logical `data_type`s are unchanged.
  - **`dim_key.sql`:** `encode(sha256(convert_to(cast(coalesce({{ expr }}, '{{ unknown }}') as text), 'UTF8')), 'hex')`.
  - **Dialect rewrites, applied everywhere:**

    | Spark | Postgres |
    |---|---|
    | `cast(x as string)` | `cast(x as text)` (including `dim_key("cast(null as string)")` in `dim_building.sql` → `cast(null as text)`) |
    | `cast(x as double)` | `cast(x as double precision)` |
    | `avg(cast(<bool> as double))` | `avg(case when <bool> then 1.0 when not <bool> then 0.0 end)`, which keeps NULLs out of the average as before |
    | `unix_timestamp(a) - unix_timestamp(b)` | `extract(epoch from (a - b))` |
    | `to_date(x)` | `cast(x as date)` |
    | `year(d)` / `month(d)` / `quarter(d)` | `cast(extract(year from d) as int)` (same for month / quarter) |
    | `date_format(d, 'EEEE')` | `trim(to_char(d, 'FMDay'))` |
    | `count_if(cond)` | `count(*) filter (where cond)` |
    | `percentile_approx(x, p)` | `percentile_disc(p) within group (order by x)` (`percentile_disc` returns an actual value, like `percentile_approx`) |
    | `current_timestamp()` | `current_timestamp` |
    | `sha2(s, 256)` | `encode(sha256(convert_to(s, 'UTF8')), 'hex')` |
    | `count(a) / count(*)` and any int/int ratio | `count(a)::double precision / nullif(count(*), 0)` |
    | `cast('Infinity' as double)` | `'Infinity'::double precision` |
    | `concat(...)` with non-text args | unchanged (Postgres `concat` accepts any type) |

  - **`dim_date.sql`:** replace `lateral view explode(sequence(d0, d1, interval 1 day)) x as d` with `cross join lateral generate_series(d0, d1, interval '1 day') as g(ts)`, then select `cast(g.ts as date) as d` in a CTE. Output columns, names and types stay the same (`date_key date`, year/quarter/month ints, `month_start`/`quarter_start` timestamps, `day_name` text).
  - Then `git grep -nP '\b(unix_timestamp|to_date|count_if|percentile_approx|date_format|sha2|explode|sequence)\s*\(|as (string|double)\b|current_timestamp\(\)' pipeline/gold_dbt` must print nothing.
  - **`dbt_runner.py`:** new `run_dbt` signature as above. `__main__ docs` calls `run_dbt(settings, ["docs", "generate"])` and then `serve`, with no Spark.
  - **`run_pipeline.py` gold stage:**
    - `run_dbt(settings, args)` for `["seed"]` then `["build"]`.
    - `rec.rows_out = sum(<row count of each table in list_tables(settings, "gold")>)`. Count with one psycopg2 query per table as `dbt_gold`.
    - No `delta_versions` for gold.
  - Remove `dbt-spark[session]` from `pyproject.toml`.

- [ ] **Step 4: Run tests**

  Run: `make test-file f="tests/test_gold.py tests/test_dbt_standalone.py tests/test_interface.py"`
  Expected: PASS with the original expected values. If a `percentile_disc` median assertion differs, check the fixture by hand first: `percentile_approx` with these few rows returns the lower middle value, which `percentile_disc` also returns. Record any change in the ledger as a ruling, with the arithmetic.

- [ ] **Step 5: Commit**: `feat(gold): run dbt on Postgres; port gold models to the Postgres dialect`

  The commit body must say: "Dialect port of approved gold models (incl. agent-approved mart_site_incident_service_pressure from gold-20261130-34f4); logic unchanged."

---

### Task 5: Orchestration, run log and lineage on Postgres

**Files:**
- Modify: `pipeline/orchestration/run_pipeline.py`, `pipeline/common/trace.py`, `tests/test_run_pipeline.py`, `tests/test_trace.py`, `tests/conftest.py` (helper)

**Interfaces:**
- Consumes: `bootstrap`, `reset_schema`, `read_table`, `list_tables`, `table_oid` (Tasks 1-2), and `run_dbt(settings, ...)` (Task 4).
- Produces:
  - `run_pipeline.main(settings)` calls `bootstrap(settings)` first, before drift.
  - `_null_rates(spark, settings, schema, table)` reads via `read_table`.
  - Silver stage `rec.delta_versions` is empty. Bronze, `meta.*` and the alerts stage are unchanged.
  - `TraceReport` loses `silver_version`. `format_trace` prints `silver     : kept; rules applied: ...` with no `(delta vN)`. `_gold_tables` uses `list_tables(settings, "gold")` + `read_table(..., role="dbt_gold")`. Silver and quarantine are read via `read_table`, with `list_tables(settings, "silver")` standing in for `tableExists`.
  - Test helper `pg_reset(settings)` in `tests/conftest.py` calls `reset_schema` for `silver`, `gold`, `gold_proposal`. `test_run_pipeline._fresh` calls it, so every e2e case starts with empty Postgres schemas.

- [ ] **Step 1: Update tests first**
  - **`test_run_pipeline.py`:**
    - Counts at line ~43-44 come from `read_table` (silver) and `list_tables` + `read_table` (gold).
    - `test_delta_versions_recorded` (~line 80) now asserts:
      - `"bronze.tickets" in stages["bronze"]["delta_versions"]`
      - `stages["silver"]["delta_versions"] == {}`
      - `stages["gold"]["rows_out"] > 0`
    - In `test_blocking_drift_fails_cleanly` (~line 109-120), replace both `DESCRIBE HISTORY silver.tickets` lines with `table_oid(settings, "silver", "tickets")`, captured before and asserted equal after. A swap would create a new table and change the oid.
    - Line ~175 columns: `{c for c, _ in columns(settings, "silver", "tickets")}`.
  - **`test_trace.py`:**
    - The fixtures that create `silver.dupsrc`/`idsrc` (+ `_quarantine`) with Delta `saveAsTable` now use `write_tables_atomic`.
    - Assertions on `silver_version` are removed.
    - Add `test_trace_format_has_no_delta_version`: the formatted report contains `"silver     : kept"` and no `"delta v"`.

- [ ] **Step 2: Run to see them fail**

  Run: `make test-file f="tests/test_run_pipeline.py tests/test_trace.py"`
  Expected: FAIL (silver tables not found in Postgres, `silver_version` still present, and so on).

- [ ] **Step 3: Implement** the Produces list above.

- [ ] **Step 4: Run tests**

  Run: `make test-file f="tests/test_run_pipeline.py tests/test_trace.py tests/test_meta.py tests/test_alerts.py"`
  Expected: PASS.

- [ ] **Step 5: Commit**: `feat(orchestration): bootstrap Postgres per run; run log and trace read silver/gold from Postgres`

---

### Task 6: Gold agent on Postgres

**Files:**
- Modify: `agents/gold_sql_guard.py`, `agents/gold_agent.py`, `agents/prompts/gold/generate.md`, `tests/test_gold_agent.py`, `tests/snapshots/gold_generate.txt` (regenerated)

**Interfaces:**
- Consumes: `read_table`, `columns`, `reset_schema` (Tasks 1-2), and `run_dbt(settings, args, target)` (Task 4).
- Produces:
  - `gold_sql_guard`:
    - `GOLD_FUNCS` is its own Postgres allow-list. It is no longer derived from `agents.tools._ALLOWED_FUNCS`.
    - `_pg_func_name(node) -> str` mirrors `_spark_func_name` but renders with `dialect="postgres"`.
    - Parsing uses `read="postgres"`.
    - `_DK` accepts `cast(null as text)` (not `string`).
    - `RAW_PREFIX` adds `pg_catalog|pg_temp|public|gold_proposal`.
    - The banned-function message says "PostgreSQL built-ins from the allow-list only".
  - `GOLD_FUNCS` is exactly these names:
    ```
    count sum avg min max stddev stddev_samp stddev_pop variance var_samp var_pop percentile_cont percentile_disc mode
    row_number rank dense_rank ntile lag lead first_value last_value nth_value cume_dist percent_rank
    length char_length character_length lower upper trim ltrim rtrim btrim substr substring concat concat_ws
    coalesce nullif greatest least round floor ceil ceiling abs sign sqrt power exp ln log mod cast
    left right reverse replace translate initcap position strpos split_part regexp_replace starts_with
    md5 sha256 encode convert_to to_char to_date to_timestamp date_trunc date_part extract make_date age
    current_date current_timestamp now bool_and bool_or every array_agg string_agg
    ```
    If sqlglot renders an allowed construct under another name (for example `extract` → `date_part`, `percentile_disc ... within group`, `count(*) filter (...)`, or a `case` / `::` cast class), add that name, and record each addition as a ruling. Never add a set-returning, file, network, config or admin function.
  - `gold_agent`:
    - `validate_proposal(p, settings) -> list[str]` (no `spark`).
    - `_dbt_errors(p, settings, mapping, pii)`:
      - Run `reset_schema(settings, "gold_proposal")` before the build and in the `finally`.
      - `run_dbt(settings, ["build", "--select", "path:models/proposals", "--vars", "{gold_proposals: true}"], target="proposal")`.
      - The output PII check uses `columns(settings, "gold_proposal", mapping[m.name])`.
    - `_context`: `read_table(spark, settings, "silver", "tickets").createOrReplaceTempView("silver_src")`, then `masked_bronze(spark, pii, "silver_src", text_columns=free)`.
    - `_silver_columns(settings, pii)` lists `name: data_type` from `columns(settings, "silver", "tickets")` (Postgres types).
    - `gold_spec` passes `validate=lambda p: validate_proposal(p, settings)`. `make_tools` and the Spark exploration tools are unchanged.
  - **Prompt `gold/generate.md`:**
    - Replace the "Use only Spark built-in..." bullet with: "Write model SQL for PostgreSQL 16. Use only the allowed PostgreSQL functions (aggregate, window, string, date/time, math); no set-returning functions such as generate_series, no server, file or config functions. Use `count(*) filter (where ...)` instead of count_if and `percentile_cont/percentile_disc(p) within group (order by x)` for percentiles. Cast before dividing integers."
    - Replace "Models materialise as Delta tables in gold" with "Models materialise as tables in the Postgres gold schema".
    - Replace the tools sentence with: "...the masked view `bronze_agent` (it is `silver.tickets` with PII tokenised) with the `profile_column` and `run_sql` tools. Those tools run **Spark SQL**, so explore with Spark SQL there, but write the models in PostgreSQL."

- [ ] **Step 1: Update and add tests first** in `tests/test_gold_agent.py`:
  - **`test_guard_accepts_postgres_idioms`:** `sql_errors` returns `[]` for each of these model bodies over `{{ source('silver', 'tickets') }}`:
    - `percentile_disc(0.5) within group (order by sla_hours)`
    - `count(*) filter (where status = 'Open')`
    - `extract(epoch from (resolved_at - created_at)) / 3600.0`
    - `to_char(created_at, 'YYYY-MM')`
    - `date_trunc('month', created_at)`
    - `cast(sla_hours as double precision)`
    - `sla_hours::numeric`
    - `{{ dim_key('building') }}`
  - **`test_guard_rejects_pg_server_functions`:** each of these, used in a select list, yields an error containing `"is not allowed"`: `pg_read_file('/etc/passwd')`, `pg_ls_dir('.')`, `lo_import('/x')`, `dblink('h','q')`, `set_config('a','b',false)`, `current_setting('a')`, `query_to_xml('select 1',true,true,'')`, `generate_series(1,3)`, `pg_sleep(1)`.
  - **`test_guard_rejects_pg_catalog_and_public`:** `select relname from pg_catalog.pg_class` and `select a from public.t` are rejected.
  - **`test_guard_rejects_spark_only_functions`:** `percentile_approx(x, 0.5)` and `count_if(x)` are rejected, so the LLM gets a clear message instead of a dbt runtime error.
  - **Port the existing guard tests:**
    - Spark-only syntax cases (backticks, `lateral view`, `explode`) stay as rejections.
    - Spark built-ins that are not in the Postgres list (for example `nvl`) are now expected rejections.
    - Cases that build dbt (`_dbt_errors`, the PII probe at ~line 388, the workspace tests at ~398-481, line ~440 silver setup) write silver via `write_tables_atomic` and call `validate_proposal(p, settings)`.
  - **`test_proposal_build_cannot_touch_gold`:**
    - Validate a proposal whose `schema_yml` declares a dbt `post_hook`. The static guard should reject it; if not, assert at the role level.
    - Directly, as role `dbt_proposal` via `connect`: `create table gold.evil (a int)` raises `InsufficientPrivilege`. Hooks are already statically banned; this pins defence in depth.
  - **`test_validation_leaves_no_proposal_tables`:** after `validate_proposal` (pass or fail), `list_tables(settings, "gold_proposal") == []`.
  - **Snapshot:** regenerate `tests/snapshots/gold_generate.txt` the way `tests/snapshot.py` documents. The diff must contain only the three prompt edits and the Postgres types in `silver_columns`.

- [ ] **Step 2: Run to see them fail**

  Run: `make test-file f="tests/test_gold_agent.py tests/test_prompt_snapshots.py"`
  Expected: FAIL. The Postgres idioms are rejected by the Spark parser/allow-list, and `validate_proposal` gets the wrong arguments.

- [ ] **Step 3: Implement** the Produces list above.

- [ ] **Step 4: Run tests**

  Run: `make test-file f="tests/test_gold_agent.py tests/test_prompt_snapshots.py tests/test_tools.py tests/test_graph.py tests/test_cli.py"`
  Expected: PASS.

- [ ] **Step 5: Commit**: `feat(gold-agent): validate proposals on Postgres as dbt_proposal; Postgres SQL guard`

---

### Task 7: Stale proposals, docs, end-to-end, live agent run, evals

**Files:**
- Modify: `README.md`, `.github/workflows/ci.yml` (if Task 1 left anything)
- Runtime only (no commit): `state/agents.db` via `make reject`

**Interfaces:**
- Consumes: everything above.

- [ ] **Step 1: Full suite**

  Run: `make dev-down; docker compose build && make dev-up && make test 2>&1 | tail -3`
  Expected: 0 failures. The count is 653 minus removed Delta-specific tests plus the new ones. List both in the ledger.

- [ ] **Step 2: Reject the two stale gold proposals**

  Run:
  ```bash
  make reject id=gold-20261130-3130 reason="superseded: gold moved to Postgres"
  make reject id=gold-20261130-3c04 reason="superseded: gold moved to Postgres"
  make review
  ```
  Expected: neither id is listed as `proposed`. `gold-20261130-34f4` stays `approved`. If `reject` refuses a `needs_human` proposal, check `agents/approve.py` for the supported transition and use it. Don't write to `state/agents.db` directly.

- [ ] **Step 3: Fresh-volume end-to-end**

  Run:
  ```bash
  docker compose down -v && make dev-up && make run
  ```
  Expected:
  - `make run` exits 0.
  - The `Run summary` line shows `bronze=10280 silver=10256 quarantined=24`, the same as the Part 1 baseline.
  - `gold` in Postgres has the same 12 tables (11 models + `vendor_type`), with the row counts from `state/baseline_counts.json`. Check with a psycopg2 one-liner as `dbt_gold`, `select count(*)` per table.

  Note that `docker compose down -v` deletes the Postgres volume only. `state/` is a bind mount and is kept.

- [ ] **Step 4: dbt standalone from the shell**

  Run:
  ```bash
  docker compose run --rm -T app dbt build --project-dir pipeline/gold_dbt --profiles-dir pipeline/gold_dbt
  ```
  Expected: `Completed successfully`. This is the interview demo command, so it must work with only the `.env` defaults.

- [ ] **Step 5: Smoke-test trace and docs**

  Run `make trace ticket=TKT-3960`, and `docker compose run --rm -T app python -m pipeline.orchestration.dbt_runner docs` for about 15 seconds, then stop it.
  Expected:
  - The trace shows `silver     : kept` and a `gold :` line listing `gold.fct_incidents, gold.fct_tickets`.
  - The docs server logs `Serving docs at 8080`.

- [ ] **Step 6: Live gold-agent run** (needs `OPENAI_API_KEY` in `.env`, which is present)

  Run: `make agent name=gold`, then `make review`.
  Expected:
  - The run ends with a proposal, either `proposed` or `needs_human`, and no crash.
  - If the proposal is `proposed`, show the owner its id and summary and **ask before approving**. Approving promotes SQL into `pipeline/gold_dbt/models/gold/`.
  - If approved, `make run` exits 0 with the new model in `gold`.
  - Record the proposal id and outcome in the ledger.

- [ ] **Step 7: LLM evals**

  Run: `make eval`, then read `evals/results/<hash>.json`.
  - If no canary failed and no score dropped by more than 0.02 against `evals/results/baseline.json`, run `make eval-promote`.
  - Otherwise don't promote. Report the per-agent scores and the failing canary or drop.

- [ ] **Step 8: README and commit**
  - Update the README layout block: `silver/ ... -> silver.tickets in Postgres`, `gold_dbt/ dbt-postgres project: silver -> gold.* in Postgres`.
  - Add a "Storage" line: bronze + run metadata in Delta; silver + gold in Postgres; dbt runs standalone (`dbt build --project-dir pipeline/gold_dbt --profiles-dir pipeline/gold_dbt`).
  - Add a "Database roles" line naming the three roles.
  - Commit `docs: storage layout after Postgres move`, including any promoted eval baseline file.

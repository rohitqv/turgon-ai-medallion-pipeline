# Agent State in Postgres Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Move all agent state (LLM cache, call log, proposals, classification results, LangGraph checkpoints) from `state/agents.db` (SQLite) to an `agent` schema in the existing Postgres `warehouse` database, owned by a new `agent` role, and carry the existing rows across.

**Architecture:** `pipeline.common.db.bootstrap` creates the `agent` role and schema, with no grants to other roles. `agents.core.state_db` is ported to psycopg 3, keeping its function names; `connect(path)` becomes `connect(settings)`. The LangGraph checkpointer becomes `PostgresSaver`. `make agent-report` reads Postgres read-only. A one-off command copies the SQLite rows over in one transaction, refusing while any proposal is paused.

**Tech Stack:** Python 3.11, Postgres 16.4, psycopg 3.3.9 (agent code), psycopg2 (pipeline, unchanged), LangGraph 1.2.24 + `langgraph-checkpoint-postgres` 3.2.1, pytest, Docker Compose.

**Spec:** `docs/superpowers/specs/2026-12-01-agents-modules-and-postgres-state-design.md` (Part 2). Starts after `2026-12-01-agents-modules.md` has merged; all paths below are the new `agents/<pkg>/` paths.

## Global Constraints

- Branch `feat/agent-state-postgres`; one PR.
- Role `agent`, password env `PG_AGENT_PASSWORD` (default `agent`), schema `agent`, `search_path = agent`. No grants on schema `agent` to `pipeline`, `dbt_gold` or `dbt_proposal`.
- Agent code connects with psycopg 3: `autocommit=True`, `row_factory=dict_row`, `options="-c search_path=agent"`. `pipeline/` keeps psycopg2.
- Pins: add `psycopg[binary]==3.3.9`, `psycopg-pool==3.3.3`, `langgraph-checkpoint-postgres==3.2.1`; remove `langgraph-checkpoint-sqlite==3.1.3`. After changing `pyproject.toml`: `docker compose build && make dev-down dev-up`.
- Column types port 1:1 (`TEXT`→`text`, `REAL`→`double precision`, `INTEGER`→`bigint`). Timestamps stay ISO-8601 text. No behaviour change in any agent.
- Seed CSV export (`config/seeds/`) is unchanged.
- Fixed user-facing text: `UNAVAILABLE = "error: agent state store unreachable as Postgres role 'agent'; run `make db-init`"` and `ABANDON_REASON = "superseded: agent state moved to Postgres"`.
- Query `state/agents.db` only from inside the container, never with host sqlite. Never modify or delete it: it stays as the backup.
- Run tests in the container: `make test` / `make test-file f=...`.
- Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **A Postgres volume bootstrapped before this change** (no `agent` role). `make agents` / `make approve` must print `UNAVAILABLE`, not a traceback. Pinned by `test_cli_reports_unreachable_state_store` in Task 2.
2. **Connections piling up.** Every `run_agent`/`resume` used to open a SQLite connection and never close it; in Postgres that eventually exhausts `max_connections` (100) in a long test session. Pinned by `test_run_agent_closes_its_connections` in Task 3.
3. **`dbt_proposal` (runs LLM-written SQL) reading `agent.llm_calls`.** Pinned by `test_agent_schema_isolated` in Task 1.
4. **`make agent-report` creating tables** on an empty schema (it must stay read-only). Pinned by `test_report_empty_schema_creates_nothing` in Task 4.
5. **Migration run twice, or failing halfway.** Pinned by `test_refuses_when_target_has_rows` and `test_mismatch_rolls_back` in Task 5.

---

### Before Task 1: Baseline (no commit)

- [ ] **Step 1: Suite counts.** Run `make dev-up && make test 2>&1 | tail -3`. Write down the counts.
- [ ] **Step 2: Report snapshot.** Run `make agent-report > state/report_before.txt && cat state/report_before.txt`. Expected: per-agent rows with non-zero calls. `state/` is git-ignored.

---

### Task 1: `agent` role and schema

**Files:**
- Modify: `pipeline/common/settings.py` (`_pg_from_env`), `pipeline/common/db.py` (`ROLES`, `SCHEMA_OWNERS`, `bootstrap`), `.env.example`
- Modify: `tests/conftest.py` (new fixture)
- Test: `tests/test_db.py`

**Interfaces:**
- Produces: `settings.pg.passwords["agent"]` from `PG_AGENT_PASSWORD` (default `"agent"`).
- Produces: `pipeline.common.db.ROLES == ("pipeline", "dbt_gold", "dbt_proposal", "agent")`, `SCHEMA_OWNERS["agent"] == "agent"`, so `connect(settings, "agent")` and `reset_schema(settings, "agent")` work.
- Produces: pytest fixture `agent_settings(settings) -> Settings`: calls `reset_schema(settings, "agent")` and returns the session `settings`. Every test that touches agent state uses it (or derives its settings from it) and starts with an empty `agent` schema.

- [ ] **Step 1: Write the failing tests** in `tests/test_db.py`:

```python
def test_agent_role_owns_agent_schema(agent_settings):
    conn = connect(agent_settings, "agent")
    with conn, conn.cursor() as cur:
        cur.execute("show search_path")
        assert cur.fetchone()[0] == "agent"
        cur.execute("create table t_probe(x int)")
        cur.execute("select to_regclass('agent.t_probe') is not null")
        assert cur.fetchone()[0]
    conn.close()


@pytest.mark.parametrize("role", ["pipeline", "dbt_gold", "dbt_proposal"])
def test_agent_schema_isolated(agent_settings, role):
    owner = connect(agent_settings, "agent")
    with owner, owner.cursor() as cur:
        cur.execute("create table agent.secret(x text)")
    owner.close()
    conn = connect(agent_settings, role)
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        with conn.cursor() as cur:
            cur.execute("select * from agent.secret")
    conn.close()
```

- [ ] **Step 2: Run them.** `make test-file f=tests/test_db.py`. Expected: FAIL (`fixture 'agent_settings' not found`, then `unknown role 'agent'`).

- [ ] **Step 3: Implement.** In `bootstrap`, after the role loop: `alter role agent set search_path = agent`, and add `agent` to the `revoke create on database … from` list. `_apply_grants` creates the schema from `SCHEMA_OWNERS`; add no grants. Add `PG_AGENT_PASSWORD=agent` to `.env.example`. Add the `agent_settings` fixture to `tests/conftest.py`.

- [ ] **Step 4: Run.** `make test-file f=tests/test_db.py`. Expected: PASS.

- [ ] **Step 5: Commit.** `git add pipeline/common tests .env.example && git commit -m "feat(db): agent role and schema, no grants to pipeline or dbt roles"` (plus the Co-Authored-By line).

---

### Task 2: `state_db` on Postgres

**Files:**
- Modify: `pyproject.toml` (add `psycopg[binary]==3.3.9`), `agents/core/state_db.py`
- Modify (callers of `connect`): `agents/core/graph.py` (`run_agent`, `resume`), `agents/cli/run.py`, `agents/cli/approve.py`, `agents/silver/classify.py` (`main`, `_store`, `_record_queued`, `_QUEUED_DDL`, `apply_queue`)
- Test: `tests/test_state_db.py`, plus every test found by `git grep -n "state_db.connect" tests`: `test_cli.py`, `test_classify_agent.py`, `test_graph.py`, `test_evals.py`, `test_llm.py`

**Interfaces:**
- Consumes: `agent_settings` fixture, role `agent` (Task 1).
- Produces in `agents.core.state_db`:
  - `class StateStoreUnavailable(RuntimeError)` and `UNAVAILABLE` (exact text in Global Constraints).
  - `conninfo(settings: Settings) -> dict` with keys `host, port, dbname, user ("agent"), password, options ("-c search_path=agent")`. Task 3, 4 and 5 use it.
  - `connect(settings: Settings) -> psycopg.Connection`: autocommit, `dict_row`, runs the table DDL (`CREATE TABLE IF NOT EXISTS`), raises `StateStoreUnavailable(UNAVAILABLE)` on `psycopg.OperationalError`.
  - Unchanged names and signatures (apart from the `conn` type): `_x`, `cache_get`, `cache_put`, `log_call`, `create_proposal`, `set_proposal`, `list_proposals`, `run_cost`. Rows are dicts.
- `Settings.agent_db` still exists in this task (the checkpointer still reads it until Task 3).

- [ ] **Step 1: Rewrite `tests/test_state_db.py` against Postgres (failing)**

Keep `test_state_db_proposal_lifecycle` (minus the two `PRAGMA` asserts), `test_cache_and_run_cost` and `test_concurrent_log_call_from_threads`, each taking `agent_settings` and calling `db.connect(agent_settings)`. Count with `SELECT COUNT(*) AS n …` and `["n"]`. Replace the two enrichment tests with:
```python
def test_enrichment_same_key_different_tasks(agent_settings):
    conn = db.connect(agent_settings)
    for task in ("description", "notes"):
        db._x(conn, _ENRICH, ("h", task, "{}", 0.9, "auto"))
    db._x(conn, _ENRICH, ("h", "notes", '{"n": 2}', 0.8, "human"))  # upsert, not a duplicate
    rows = db._x(conn, "SELECT task, payload_json FROM enrichment ORDER BY task").fetchall()
    assert rows == [{"task": "description", "payload_json": "{}"}, {"task": "notes", "payload_json": '{"n": 2}'}]


def test_create_proposal_retries_on_id_collision(agent_settings, monkeypatch):
    conn = db.connect(agent_settings)
    tokens = iter(["abcd", "abcd", "ef01"])
    monkeypatch.setattr(db.secrets, "token_hex", lambda n: next(tokens))
    assert db.create_proposal(conn, "x", "k").endswith("-abcd")
    assert db.create_proposal(conn, "x", "k").endswith("-ef01")
```
where `_ENRICH = "INSERT INTO enrichment(key, task, payload_json, confidence, approved_by) VALUES (%s,%s,%s,%s,%s) ON CONFLICT (task, key) DO UPDATE SET payload_json=excluded.payload_json, confidence=excluded.confidence, approved_by=excluded.approved_by"`.

In `tests/test_cli.py` add:
```python
def test_cli_reports_unreachable_state_store(keyed, capsys):
    bad = dataclasses.replace(keyed, pg=dataclasses.replace(
        keyed.pg, passwords={**keyed.pg.passwords, "agent": "wrong"}))
    assert cli.main(["run", "--name", "dq"], settings=bad) == 1
    err = capsys.readouterr().err
    assert "make db-init" in err and "Traceback" not in err
```

- [ ] **Step 2: Run.** `make test-file f=tests/test_state_db.py`. Expected: FAIL (`connect` still takes a path).

- [ ] **Step 3: Port `state_db`.** Add the psycopg pin and rebuild (see Global Constraints). Port `_SCHEMA` with the type table from the spec; `llm_calls.id bigint generated by default as identity primary key`. `?` → `%s`; `INSERT OR REPLACE` → `ON CONFLICT (<pk>) DO UPDATE SET …`; `sqlite3.IntegrityError` → `psycopg.errors.UniqueViolation`. Delete `_migrate_enrichment_pk` and the `PRAGMA` lines. Keep `_LOCK` and `_x` (rows materialised inside the lock; `rowcount` from the cursor).

- [ ] **Step 4: Port the callers.** `state_db.connect(settings.agent_db)` → `state_db.connect(settings)` everywhere. In `agents/silver/classify.py` port `_QUEUED_DDL`, `_store`, `_record_queued`, `apply_queue` the same way (primary keys: `category_map(raw_value)`, `enrichment(task, key)`, `classify_queued(task, key)`). In `agents/cli/run.py`, move `state_db.connect` inside the `try`, and have `_safe_error` return `UNAVAILABLE` for `StateStoreUnavailable`. In `agents/cli/approve.py`, catch `StateStoreUnavailable` around `connect`, print `UNAVAILABLE` to stderr, return 2. Then run `git grep -nE "_(sql|x)\(.*\)\.fetch(one|all)\(\)\[0\]|\[0\]\]" agents` and switch any positional row access to column names.

- [ ] **Step 5: Port the tests.** For each test file from `git grep -n "state_db.connect\|agent_db" tests`: take `agent_settings` (or derive the fixture's settings from it) and drop `agent_db=` from `dataclasses.replace(...)` calls, except in `test_graph.py`'s `env` fixture, which keeps `agent_db` for the checkpointer until Task 3 but must depend on `agent_settings` so the Postgres env is set.

- [ ] **Step 6: Run the full suite.** `make test 2>&1 | tail -3`. Expected: all pass; counts = baseline + Task 1 tests + the new state_db and cli tests − the two deleted SQLite tests.

- [ ] **Step 7: Commit.** `git add -A agents tests pyproject.toml && git commit -m "feat(agents): agent state tables in Postgres via psycopg 3"`.

---

### Task 3: Postgres checkpointer; drop SQLite and `Settings.agent_db`

**Files:**
- Modify: `pyproject.toml` (add `psycopg-pool==3.3.3`, `langgraph-checkpoint-postgres==3.2.1`; remove `langgraph-checkpoint-sqlite==3.1.3`), `agents/core/graph.py`, `pipeline/common/settings.py`, `tests/conftest.py`, `tests/test_run_pipeline.py`, `tests/test_graph.py`
- Test: `tests/test_graph.py`, `tests/test_layout.py`

**Interfaces:**
- Consumes: `state_db.conninfo(settings)` (Task 2).
- Produces: `agents.core.graph.make_checkpointer(settings: Settings) -> PostgresSaver`: one psycopg 3 connection (`**conninfo`, `autocommit=True`, `prepare_threshold=0`, `row_factory=dict_row`), `setup()` called, then returned.
- Produces: `run_agent` and `resume` close every connection they open (their state connection and the checkpointer's `conn`) in `finally`. Connections owned by `LLM` objects passed in by the caller are not closed.
- Produces: `Settings` has no `agent_db` field.

- [ ] **Step 1: Write the failing tests.** In `tests/test_graph.py`, delete `test_agent_db_stays_in_rollback_journal_mode` and add:
```python
def _admin_scalar(settings, q):
    from pipeline.common.db import connect
    c = connect(settings)
    with c, c.cursor() as cur:
        cur.execute(q)
        v = cur.fetchone()[0]
    c.close()
    return v


def test_checkpoints_live_in_agent_schema(env):
    run(env, FakeChat(json=[Out(value="good")]), FakeChat(json=[OK_REVIEW]))
    assert _admin_scalar(env, "select to_regclass('agent.checkpoints') is not null")
    assert _admin_scalar(env, "select to_regclass('public.checkpoints') is null")


def test_run_agent_closes_its_connections(env):
    q = "select count(*) from pg_stat_activity where usename = 'agent'"
    mid = FakeChat(json=[Out(value=f"good{i}") for i in range(3)])
    rev = FakeChat(json=[OK_REVIEW] * 3)
    a, b, _ = llms(env, mid, rev)  # the test's own connection, opened before counting
    before = _admin_scalar(env, q)
    for _ in range(3):
        run_agent(make_spec([], []), env, llm_mid=a, llm_review=b)
    assert _admin_scalar(env, q) == before
```
In `tests/test_layout.py`:
```python
def test_settings_has_no_agent_db():
    import dataclasses
    from pipeline.common.settings import Settings
    assert "agent_db" not in {f.name for f in dataclasses.fields(Settings)}


def test_no_sqlite_in_agents():
    hits = [str(p.relative_to(ROOT)) for p in (ROOT / "agents").rglob("*.py")
            if re.search(r"\bsqlite3\b|checkpoint\.sqlite", p.read_text())
            and p.name != "migrate_state.py"]
    assert hits == []
```

- [ ] **Step 2: Run.** `make test-file f="tests/test_graph.py tests/test_layout.py"`. Expected: the new tests FAIL.

- [ ] **Step 3: Implement.** Swap the pins and rebuild. Replace `_RollbackJournalSaver`/`make_checkpointer` with the `PostgresSaver` version; add the `finally` closes in `run_agent` and `resume`. Remove `agent_db` from `Settings`/`get_settings`, and every `agent_db=` in tests. The cross-process approve test in `test_graph.py` (`subprocess.run([... "-m", "agents.cli.approve", ...])`) must still pass; if it builds its own `env=` dict, include `PG_DB` from `os.environ`.

- [ ] **Step 4: Run the full suite.** `make test 2>&1 | tail -3`. Expected: all pass.

- [ ] **Step 5: Commit.** `git add -A agents pipeline tests pyproject.toml && git commit -m "feat(agents): LangGraph checkpoints in Postgres; drop SQLite checkpointer and Settings.agent_db"`.

---

### Task 4: `make agent-report` reads Postgres

**Files:**
- Modify: `agents/cli/report.py`
- Test: `tests/test_cli.py` (the existing report tests)

**Interfaces:**
- Consumes: `state_db.conninfo`, `StateStoreUnavailable`, `UNAVAILABLE` (Task 2).
- Produces: `collect(settings: Settings) -> dict` (same return shape as today), `render(data) -> str` (unchanged), `main(argv: list[str] | None = None, settings: Settings | None = None) -> int`. The `--db` option is removed; on an unreachable store `main` prints `UNAVAILABLE` to stderr and returns 2.

- [ ] **Step 1: Port the report tests (failing).** Rewrite the existing report tests in `tests/test_cli.py` to fill state through `state_db.connect(agent_settings)` and call `report.collect(agent_settings)` / `report.main([], settings=agent_settings)`, asserting the same numbers as today. Replace `test_report_missing_and_empty_db` with:
```python
def test_report_empty_schema_creates_nothing(agent_settings):
    data = report.collect(agent_settings)
    assert data["agents"]["gold"]["calls"] == 0 and data["classification"]["notes"]["queued"] == 0
    from pipeline.common.db import connect
    c = connect(agent_settings)
    with c, c.cursor() as cur:
        cur.execute("select count(*) from pg_tables where schemaname = 'agent'")
        assert cur.fetchone()[0] == 0
    c.close()
```

- [ ] **Step 2: Run.** `make test-file f=tests/test_cli.py`. Expected: report tests FAIL.

- [ ] **Step 3: Implement.** Open one psycopg 3 connection from `conninfo` with `conn.read_only = True` (never `state_db.connect`, which creates tables). Table presence: `select to_regclass(%s) is not null` with `'agent.<table>'`. `SUM(status='cache_hit')` → `COUNT(*) FILTER (WHERE status = 'cache_hit')`. Cast sums and averages to `float`/`int` before returning.

- [ ] **Step 4: Run.** `make test-file f=tests/test_cli.py`. Expected: PASS.

- [ ] **Step 5: Commit.** `git add agents/cli/report.py tests/test_cli.py && git commit -m "feat(agents): agent-report reads Postgres read-only"`.

---

### Task 5: Migration command

**Files:**
- Create: `agents/cli/migrate_state.py`, `tests/test_migrate_state.py`
- Modify: `Makefile` (target `migrate-agent-state`, added to `.PHONY`)

**Interfaces:**
- Consumes: `state_db.connect`, `StateStoreUnavailable` (Task 2); `classify._QUEUED_DDL` (Task 2).
- Produces in `agents.cli.migrate_state`:
  - `TABLES = ("llm_cache", "llm_calls", "proposals", "category_map", "enrichment", "classify_queued")`
  - `PENDING = ("proposed", "needs_human")`, `ABANDON_REASON` (Global Constraints)
  - `class MigrationRefused(Exception)`
  - `migrate(sqlite_path: Path, settings: Settings, *, abandon_pending: bool = False) -> dict[str, int]`: rows copied per table.
  - `main(argv: list[str] | None = None, settings: Settings | None = None) -> int`: options `--sqlite PATH` (default `settings.state_dir / "agents.db"`) and `--abandon-pending`. Returns 0 and prints `table rows` lines; 1 and prints the refusal on `MigrationRefused`; 2 and prints `UNAVAILABLE` on `StateStoreUnavailable`.
- Makefile: `migrate-agent-state:` → `$(RUN) python -m agents.cli.migrate_state $(if $(abandon),--abandon-pending)`.

Behaviour, in order: refuse if the file is missing; open it with `sqlite3.connect(f"file:{path}?mode=ro", uri=True)`; refuse if any target table has rows; refuse if any proposal status is in `PENDING` and `abandon_pending` is false (message lists their ids); then in one `with conn.transaction():` copy each table that exists in the source (create `classify_queued` with `_QUEUED_DDL` first), with abandoned proposals written as `status='rejected', approved_by='migration', reason=ABANDON_REASON, decided_at=<now ISO>`; insert `llm_calls.id` explicitly, then `select setval(pg_get_serial_sequence('llm_calls','id'), (select coalesce(max(id), 1) from llm_calls))`; compare the target count with the source count per table and raise `MigrationRefused` on a mismatch (rolls the transaction back).

- [ ] **Step 1: Write the failing tests.** `tests/test_migrate_state.py` builds a SQLite file in `tmp_path` with `OLD_SCHEMA`, a string copied verbatim from the pre-change `state_db._SCHEMA` plus the old `classify_queued` DDL, and inserts: 2 `llm_cache` rows, 3 `llm_calls` (ids 5, 6, 9; proposal `p1`; cost 0.25 each), proposals `p1` approved and `p2` rejected, 1 `category_map`, 2 `enrichment` rows (same key, tasks `description` and `notes`), 1 `classify_queued`. Tests, all taking `agent_settings`:
  - `test_migrate_copies_all_rows`: `migrate(...)` returns `{"llm_cache": 2, "llm_calls": 3, "proposals": 2, "category_map": 1, "enrichment": 2, "classify_queued": 1}`; `state_db.cache_get` returns the original dict; `state_db.run_cost(conn, "p1") == 0.75`; `list_proposals` matches the source rows field for field.
  - `test_llm_calls_sequence_advanced`: after migrating, `log_call(...)` gets `id == 10`.
  - `test_refuses_pending_without_flag`: add proposal `p3` with status `proposed` → `MigrationRefused` whose message contains `p3`; `llm_cache` has 0 rows afterwards.
  - `test_abandon_pending_marks_rejected`: same source, `abandon_pending=True` → `p3` is `rejected`, `approved_by == "migration"`, `reason == ABANDON_REASON`, `decided_at` set.
  - `test_refuses_when_target_has_rows`: `cache_put` one row first → `MigrationRefused`.
  - `test_refuses_missing_file`: nonexistent path → `MigrationRefused`.
  - `test_mismatch_rolls_back`: monkeypatch the module's count helper to return a wrong number for `enrichment` → `MigrationRefused`, and every table has 0 rows afterwards.
  - `test_source_file_untouched`: the file's sha256 is the same before and after.
  - `test_main_exit_codes`: `main(["--sqlite", str(src)], settings=agent_settings) == 0`; run again → `1`.

- [ ] **Step 2: Run.** `make test-file f=tests/test_migrate_state.py`. Expected: FAIL (`ModuleNotFoundError: agents.cli.migrate_state`).

- [ ] **Step 3: Implement** `agents/cli/migrate_state.py` and the Makefile target.

- [ ] **Step 4: Run.** `make test-file f=tests/test_migrate_state.py && make test 2>&1 | tail -3`. Expected: all pass.

- [ ] **Step 5: Commit.** `git add agents/cli/migrate_state.py tests/test_migrate_state.py Makefile && git commit -m "feat(agents): one-off migration of agent state from SQLite to Postgres"`.

---

### Task 6: Cut over the real state and open the PR

**Files:**
- Modify: `README.md` (the **Storage** line: agent state now in Postgres schema `agent`; `make migrate-agent-state` once after upgrading)

- [ ] **Step 1: Decide the pending proposals (human decision; ask, don't choose).** As of 2026-12-01, `state/agents.db` holds 1 `proposed` and 4 `needs_human` proposals. Ask the user to either (a) approve/reject them on `main`, whose code still reads SQLite (`make review`, `make approve id=…`, `make reject id=… reason=…`), or (b) migrate with `abandon=1`.

- [ ] **Step 2: Migrate.** Run `make db-init && make migrate-agent-state` (add `abandon=1` only if the user chose (b)). Expected: six `table rows` lines; `llm_cache 129`, `llm_calls 168`, `proposals 21`, `category_map 96`, `enrichment 4649` (unless state changed since this plan was written).

- [ ] **Step 3: Compare the report.** Run `make agent-report > state/report_after.txt && diff state/report_before.txt state/report_after.txt`. Expected: no diff, or with `abandon=1` only the `needs_human`/`proposed` counts moved into `rejected`.

- [ ] **Step 4: Smoke-test the agents.** Run `make review` (lists Postgres proposals) and, if `OPENAI_API_KEY` is set, `make agent name=dq`, followed by `make reject id=<new id> reason="smoke test"`. Expected: a proposal is created and rejected; `make agent-report` shows one more `dq` call (or a cache hit).

- [ ] **Step 5: Update the README, run the full suite, commit, open the PR.** `make test 2>&1 | tail -3` must pass. In the PR body: the upgrade steps (`docker compose build`, `make db-init`, `make migrate-agent-state`), the pending-proposal rule, and that `state/agents.db` is kept as a backup and can be deleted once the user is satisfied.

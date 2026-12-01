# turgon-ai-medallion-pipeline
Agentic Accelerated Data Pipeline

## Pipeline layout

Each folder under `pipeline/` is named after the layer its code writes to.

```
pipeline/
  common/         settings, Spark session, run metadata, lineage trace
  bronze/         raw CSV -> bronze.tickets (Delta, all STRING + lineage columns)
  silver/         bronze -> silver.tickets in Postgres via config-driven Spark rules (+ quarantine)
  gold_dbt/       dbt-postgres project: silver -> gold.* in Postgres (dimensions, facts and marts)
  orchestration/  runs bronze -> silver -> gold -> alerts; starts dbt in-process
```

**Storage:** bronze and run metadata (`meta.*`) live in Delta; silver and gold live in Postgres, and so does LLM-agent state (proposals, call log, cache, LangGraph checkpoints) in the `agent` schema. dbt also runs standalone: `make dbt` (default `build`; `make dbt cmd="test --select fct_tickets"` for another command), which is `docker compose run --rm app dbt build --project-dir pipeline/gold_dbt --profiles-dir pipeline/gold_dbt`. That plain `dbt ...` command works inside the app container only: Postgres is reachable as host `postgres` on the compose network (no port is published), and `profiles.yml` reads the `PG_*` settings from `.env` (or `DBT_PG_*`, which take precedence).

**Upgrading from SQLite agent state:** agent state used to live in `state/agents.db`. After pulling this change, run once:

1. `docker compose --profile dev build` (plain `docker compose build` skips the profile-gated dev service)
2. `make db-init`
3. `make migrate-agent-state`

Run `make migrate-agent-state` BEFORE running any agent on the new code: if agents already wrote rows to the `agent` schema, the migration refuses ("target tables already have rows") and the SQLite history stays only in `state/agents.db` (kept as a backup).

The migration copies the SQLite data into the `agent` schema and refuses to run if any proposal is still `proposed` or `needs_human` (decide them first with `make approve`/`make reject`, or pass `abandon=1` to mark them rejected), or if the `agent` tables already have rows. `state/agents.db` is opened read-only and kept as a backup; delete it once you are satisfied.

**Database roles:** `pipeline` owns silver; `dbt_gold` reads silver and owns gold; `dbt_proposal` reads gold and only the non-PII columns of `silver.tickets` (column grants re-applied on every silver swap; nothing in quarantine) and owns `gold_proposal` (it cannot write gold); the gold agent uses it to validate proposals.

Run the whole pipeline with `make run`, and the tests with `make test`.

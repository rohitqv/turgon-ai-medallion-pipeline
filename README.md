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

**Storage:** bronze and run metadata (`meta.*`) live in Delta; silver and gold live in Postgres. dbt also runs standalone: `make dbt` (default `build`; `make dbt cmd="test --select fct_tickets"` for another command), which is `docker compose run --rm app dbt build --project-dir pipeline/gold_dbt --profiles-dir pipeline/gold_dbt`. That plain `dbt ...` command works inside the app container only: Postgres is reachable as host `postgres` on the compose network (no port is published), and `profiles.yml` reads the `PG_*` settings from `.env` (or `DBT_PG_*`, which take precedence).

**Database roles:** `pipeline` owns silver; `dbt_gold` reads silver and owns gold; `dbt_proposal` reads gold and only the non-PII columns of `silver.tickets` (column grants re-applied on every silver swap; nothing in quarantine) and owns `gold_proposal` (it cannot write gold); the gold agent uses it to validate proposals.

Run the whole pipeline with `make run`, and the tests with `make test`.

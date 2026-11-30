# turgon-ai-medallion-pipeline
Agentic Accelerated Data Pipeline

## Pipeline layout

Each folder under `pipeline/` is named after the layer its code writes to.

```
pipeline/
  common/         settings, Spark session, run metadata, lineage trace
  bronze/         raw CSV -> bronze.tickets (Delta, all STRING + lineage columns)
  silver/         bronze -> silver.tickets via config-driven Spark rules (+ quarantine)
  gold_dbt/       dbt project: silver -> gold.* dimensions, facts and marts
  orchestration/  runs bronze -> silver -> gold -> alerts; starts dbt in-process
```

Run the whole pipeline with `make run`, and the tests with `make test`.

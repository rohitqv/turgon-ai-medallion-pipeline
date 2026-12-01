# Production design notes

[Back to the README](../README.md)

These are proposed changes for daily incremental loads at 1M–10M rows. The current implementation is a local batch pipeline with full silver and gold rebuilds. A platform migration alone would not establish correct update, replay or metric semantics.

## Ingestion and record identity

Keep immutable source files and a durable record of what was processed, including source identity, object version or content hash, ingestion time and run ID. Replace repeated directory scans with checkpointed discovery appropriate to the source. Retain malformed records for investigation.

Define the difference between an event, a repeated extract and an update to a ticket. Today, silver prefers completeness and ingestion time. In production, that policy could let an older but more complete record override a legitimate update that clears a field. Prefer a reliable source version or update timestamp where available; define precedence for missing or conflicting versions explicitly. Keep a deterministic tie-breaker and preserve rejected versions for audit.

## Incremental silver and gold

Process new records and identify affected business keys. Apply approved rules to those keys, then upsert the resulting silver records. A changed reference can alter an incident root, so the affected set may include linked tickets rather than just the arriving ticket.

Gold updates must remove each ticket's old contribution before adding its new one. Changes to building, category, dates or vendor can move a record between groups. Recompute affected groups or partitions, including old groups that become empty. Compare incremental results against periodic full rebuilds before trusting the incremental path.

The current silver/quarantine pair is published atomically; an entire medallion run is not atomic. Production consumers would need an explicit freshness contract, such as a published batch version or a completion marker, to avoid mixing outputs from partially completed runs.

## Late arrivals and backfills

Choose a replay window from observed source lateness and business requirements, and document how records older than that window are handled. Use an explicit backfill path for older corrections. Parameterize processing by source range and rule/model version; isolate backfill output until validation passes, then publish it without double counting.

Replays should reuse accepted classifications and versioned configuration. A retrospective change to a taxonomy, incident definition or cleaning rule needs its own impact review and recomputation plan. Do not silently reclassify history because a prompt or model changed.

## Compute and storage

Measure scan volume, shuffle, skew, publication throughput and query patterns before selecting capacity. Distributed Spark with Delta-backed storage is a possible continuation of the existing processing model. Postgres can remain a serving layer for suitably sized outputs; transferring all detailed silver data to a single database may become the bottleneck.

Replace exact distinct counts and full top-value scans in the profiler with sampled or approximate evidence where appropriate. Record the sampling method so an agent does not mistake a sampled count for a complete count. Choose table layout, clustering or partitioning from measured access patterns, avoiding excessive small partitions.

## Agent cost and scale

Raw row count is a poor proxy for classification cost. Categories may repeat heavily while descriptions may be almost entirely unique. Estimate new distinct values, expected tokens per value, batch overhead, retries and review workload separately. Include an all-unique-description case in capacity planning.

Reuse accepted mappings and cache keys tied to the task, taxonomy and relevant prompt/model versions. Use bounded asynchronous batches with retry and rate-limit handling. Prioritize fields where classification improves a defined downstream decision; permit deferred enrichment when cost or review queues exceed budget. Maintain an audit sample of automatically accepted results, since confidence scores are not calibrated accuracy.

Keep schema, DQ and gold agents on source onboarding or controlled change events. Routine ingestion should continue using approved artifacts, with monitoring triggering review when drift or quality metrics change.

## Orchestration, quality and governance

Use a scheduler with stage dependencies, bounded retries, concurrency control and failure notifications. Define service-level targets for freshness, completeness, quarantine rate, classification coverage and review latency. Keep row conservation, grain checks and metric coverage checks in the published data contract.

Preserve distinct service identities for pipeline writes, gold builds, proposal validation and analyst access. Review free-text data exposure before enabling external LLM calls or tracing. Use approved storage and retention for prompts, checkpoints, proposals and decisions; masking known fields is not complete free-text de-identification.

Agent promotion should require a representative evaluation set and reviewed results, including regression tests for previously rejected destructive rules. Expand schema/DQ evaluation to the live workflow, populate classification labels, and define gold evaluation cases for business grain and metric semantics.

## Possible Databricks deployment

If the organization already operates Databricks, I would evaluate managed Spark ingestion and processing, Delta-backed medallion tables, scheduled task dependencies, a compatible dbt target and centralized catalog permissions. The existing ideas—versioned contracts, quarantine, proposal review and measured coverage—would carry over.

The platform choice would follow workload measurements, governance requirements, team familiarity and cost. This repository does not implement or benchmark that deployment.

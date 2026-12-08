# AI-assisted medallion pipeline

A bronze → silver → gold pipeline for 10,280 messy facilities-maintenance tickets, built for the [data engineering take-home assessment](docs/problem-statement.md). Four agents help propose schemas, data-quality rules, text classifications and analytical models. The pipeline executes committed configuration and mapping seeds.

Schema, DQ and gold proposals require human approval before promotion. Classification uses a human-approved taxonomy, automatically accepts eligible high-confidence results, and queues the rest for review.

## Results at a glance

Verification snapshot: **1 December 2026**, using the supplied dataset and current configuration.

| Evidence | Result |
|---|---|
| Bronze ingestion | 10,280 rows retained with source file, source-row ordinal, hashes and ingestion metadata |
| Silver publication | 10,256 rows kept; 24 quarantined: 22 missing ticket IDs and 2 unparseable opening dates |
| Silver grain | One row per ticket ID; duplicate losers are quarantined |
| Gold build | 86 successful dbt results: 15 table models, 70 data tests and 1 seed |
| Software verification | 375 selected tests passed; final focused regressions and the full-data rebuild also passed |
| Agent development cost | Approximately $4.48 across 191 logged calls; scope explained [below](#cost-and-observability) |
| Routine pipeline execution | No API key required; zero LLM calls |

These are a dated local verification snapshot. Agent accuracy and time savings are separate questions; their measurement limits are described under [validation and limitations](#validation-and-limitations).

## Quick start

Install Docker with Compose support. On macOS, keep the repository in a Docker-shareable folder such as `/Users/...`. From the repository root:

```bash
docker compose up --build --exit-code-from app
```

This builds the app, starts Postgres, initializes roles and schemas, and runs bronze → silver → gold → alerts. For the supplied data the run ends with this summary (run id and duration vary):

```text
── Run summary ─────────────────────────────────
  bronze       10,280 rows
  silver       10,256 rows
  quarantined  24 rows
  alerts       none
────────────────────────────────────────────────
```

No `.env` or API key is needed: defaults are built in, and the configs and mapping seeds are committed. The command exits with the app's status and stops Postgres; its data remains in the Compose volume. `make run` starts it again and reruns the pipeline. Bronze skips unchanged files; silver and gold are rebuilt.

Use `make test` for the full software test suite. For layer commands, SQL queries, agent setup, lineage inspection and Windows guidance, see the [operations guide](docs/operations.md).

## Architecture and design choices

[![Raw CSV to bronze Delta, silver cleansing in Spark, atomic silver publication to Postgres, then dbt gold models and alerts.](docs/images/pipeline-architecture.png)](docs/images/pipeline-architecture.svg)

| Layer | Responsibility | Storage |
|---|---|---|
| Bronze | Ingest raw fields as strings; retain duplicates and ingestion lineage; track file content hashes | Delta |
| Silver | Normalize, type, enrich and validate records; select one record per ticket ID; retain rejected rows with reasons | Postgres `silver` schema |
| Gold | Build dimensions, ticket and incident facts, and business marts with dbt tests | Postgres `gold` schema |

Spark runs locally in the app container. Delta also stores file manifests and pipeline run metadata. Agent call history, proposals and LangGraph checkpoints live in the Postgres `agent` schema.

**Why this stack?** Postgres alone would be sufficient for 10K rows and would reduce operational complexity. Spark and Delta exercise file ingestion and a reusable rule engine; dbt on Postgres makes the analytical outputs easy to query and test. The extra framework adds overhead at this dataset size.

**Reruns and publication.** File SHA-256 hashes prevent unchanged files from being ingested twice. An interrupted bronze append is repaired on rerun before the file is marked complete. Silver checks row conservation and the quarantine threshold before atomically replacing its main and quarantine tables. Gold is rebuilt with dbt. The entire medallion run is not one transaction; failed stages are logged. Run metadata and time-dependent operational snapshots can change between reruns.

**Human-owned scaffolding.** Agents draft artifacts; deterministic validators check them; people own business policy and high-risk promotion decisions. Enrichment joins, incident wiring, source interfaces and the dbt project remain human-owned. Adapting this project to another source would require reviewing that scaffolding as well as its domain context and taxonomy.

## Cleaning rules and data decisions

The [schema contract](config/agent/silver_schema.yml) with its [enrichment and incident wiring](config/human/silver_wiring.yml), [19 approved agent rules](config/agent/silver_rules.yml), a [manual deduplication rule](config/human/silver_rules_manual.yml), [mapping seeds](config/agent/seeds/) and [alert thresholds](config/human/thresholds.yml) define the behavior. Manual rules run after the agent rules; the engine also supplies defaults by semantic type.

| Problem | Action | Reason |
|---|---|---|
| Missing or placeholder ticket ID | Quarantine after null-token normalization | A record without its business key cannot be joined reliably |
| Mixed timestamp formats | Parse configured formats, epoch and spreadsheet serial dates; quarantine unparseable opening-date values | Preserve interpretable dates without guessing; missing dates remain unknown |
| Repeated ticket ID | Prefer completeness of configured source fields, then latest ingestion; break ties by descending hash, file and row ordinal; quarantine losers | Keep ticket grain and retain every bronze record |
| Inconsistent categories, priorities and statuses | Apply mappings and classification seeds; flag unmapped values | Make grouping consistent without inventing a known label |
| Invalid cost | Flag parse failures and disallowed negatives; invalid typed values may become NULL | Preserve source text in bronze and exclude unreliable spend |
| Invalid SLA target | Flag negatives and the `999` sentinel; core SLA outcomes become NULL when ineligible | Unknown targets reduce coverage rather than count as passes or breaches |
| Reversed dates or workflow/date conflicts | Flag for review; exclude invalid timing inputs from core resolution metrics | Avoid fabricating a corrected timeline |
| Notes claiming another ticket is a duplicate | Extract the reference and corroboration tier; retain the ticket | A claim alone does not prove that two reports describe the same incident |

The silver engine enforces `rows_in = rows_kept + rows_quarantined`. Publication stops if quarantine exceeds 5%. Per-rule dry-run counts can overlap and differ from final sequential pipeline counts; the 24-row result above is the published outcome.

The core ticket fact retains typed `cost` and exposes `valid_cost` for spend metrics. `valid_cost` requires an unflagged, finite, nonnegative amount. Resolution timing requires a recognized, unflagged terminal status and finite, unflagged timestamps in order. Core SLA results additionally require an unflagged, finite, nonnegative target; zero-hour targets are valid there.

## Business-ready gold outputs

The primary marts answer questions for operations, vendor management and finance. Their [business context](config/human/domain.md) defines the intended users and metric caveats.

| Model | Grain | Decision supported |
|---|---|---|
| [SLA performance](pipeline/gold_dbt/models/gold/mart_sla_performance.sql) | Category × priority × opening month, using incidents | Find service problems using SLA attainment, median and p90 resolution time, with coverage showing how much data supports the result |
| [Vendor scorecard](pipeline/gold_dbt/models/gold/mart_vendor_scorecard.sql) | Vendor × quarter, using tickets | Support contract reviews with workload, SLA attainment, valid average cost, escalation rate and claimed-duplicate rate |
| [Cost by site](pipeline/gold_dbt/models/gold/mart_cost_by_site.sql) | Building × category × opening month, using tickets | Support budget reviews with known spend, average valid cost and cost coverage |

**Why two fact grains?** [`fct_tickets`](pipeline/gold_dbt/models/gold/fct_tickets.sql) preserves one row per ticket ID. [`fct_incidents`](pipeline/gold_dbt/models/gold/fct_incidents.sql) groups corroborated links and takes timing and status from the root ticket, so several reports do not automatically become several service events. The links remain a rule-based interpretation requiring domain review. Finance retains ticket grain because triage and recorded costs can exist for multiple reports of one incident.

**Coverage is part of the answer.** SLA attainment divides known passes by known outcomes. SLA coverage divides known outcomes by all rows at that grain. Cost coverage measures the fraction with a usable cost. Missing or invalid inputs do not become zeros or automatic breaches. In these three marts, `_pct` values are fractions from 0 to 1.

Additional agent-proposed models provide service-pressure screens, dispatch and reconciliation queues, monthly workflow counts and duplicate-claim review. Their SQL and schema documentation specify screening rules and units. The [operations guide](docs/operations.md#query-the-outputs) includes queries for the primary marts.

## Agent assessment

The strongest use case is drafting repetitive profiling, mapping and model scaffolding. Building the framework for this single file took more work than writing its configs directly. Reuse across sources is a potential benefit; no timed manual baseline or second-source onboarding benchmark was recorded.

### Schema agent

**Input and output.** A deterministic profile of all-string bronze columns becomes a proposed silver contract with types, semantic types, sensitivity tags and parse formats. For example, `created_at` samples such as `2024-10-24 14:32:10`, `28-Feb-2024 17:03` and `02/14/2025 08:16 AM` lead to this contract excerpt:

```yaml
- name: created_at
  type: timestamp
  formats:
    - yyyy-MM-dd'T'HH:mm:ss
    - yyyy-MM-dd HH:mm:ss
    - yyyy-MM-dd
    - MM/dd/yyyy hh:mm a
    - MM/dd/yyyy
    - dd-MMM-yyyy HH:mm
    - MM-dd-yyyy HH:mm:ss
```

**Value and limits.** It helps discover heterogeneous parse formats and proposes contract changes when file shape drifts. Initial typing of obvious columns offers limited value. Early drafts needed test tools and validation; migration proposals still require human approval. [Example proposals](proposals/schema/).

### Data-quality agent

**Input and output.** Profiles, the contract and a catalogue of executable rule types become rules with an action, affected-row evidence and a rationale. A `cost` profile containing `N/A`, `TBD`, `-1`, `error` and currency-prefixed numbers produced this excerpt:

```yaml
- id: parse_ticket_cost
  type: parse_money
  columns: [cost]
  params: {allow_negative: false}
  action: flag
  flag: cost_flag
```

**Value and limits.** It drafts cross-column checks and explanations, then uses dry runs to expose impact before promotion. I rejected suggestions that would have nulled useful values, including a cost rule affecting about 34% of rows. Flagging a problem and deciding whether to remove a value are different policy decisions. The engine's parsing converter still types the column and can clear invalid typed values; the original source remains in bronze. [Proposal and review history](proposals/dq/).

### Semantic-classification agent

**Input and output.** Distinct categories, normalized descriptions and note templates are classified in batches. Examples:

```text
"a/c" → HVAC
"access control" → Security And Access
"Breaker keeps tripping in server room 391. Critical — affects production systems."
  → inferred_category=Electrical, urgency_signal=critical,
    location_area="server room 391"
```

**Value and limits.** The local history covers 96 categories, 4,612 descriptions and 37 note templates. Of 4,745 mappings, 4,491 were accepted automatically and 254 were handled by a person. Accepted mappings are reused; new distinct values drive further LLM work. Automatic acceptance requires confidence of at least 0.9, a valid label, a new mapping and no sanitization that forces review. Other valid results enter a CSV review queue; invalid labels or confidence values are rejected.

That approximately 95% automatic acceptance rate measures workload routing. It is not classification accuracy: the labelled evaluation fixture is still empty. The taxonomy requires human approval; classifications follow this separate policy rather than the shared LangGraph approval flow.

### Gold-design agent

**Input and output.** The silver interface and domain context become proposed dbt models, tests and rationale. For example, duplicate references and the instruction to treat them as unproven claims produced `mart_duplicate_claim_review_queue`: one row per claiming ticket, with states such as `target_not_found`, `self_reference` and `separate_incidents_review`. The supplied dataset produces 823 queue rows.

**Value and limits.** It helps draft joins, grain, coverage columns and tests. Business definitions still need line-by-line review. The AI reviewer raised false positives about a typed cost field and a deliberate undated bucket, so its verdict does not replace domain judgment. I would accept SQL scaffolding after deterministic checks, and override unsupported metric definitions or incident assumptions. [Gold proposals](proposals/gold/).

### Workflow and guardrails

[![Independent schema, DQ and gold runs: generate, validate with retries, AI review, checkpointed human approval and promotion.](docs/images/agent-workflow.png)](docs/images/agent-workflow.svg)

Schema, DQ and gold share a LangGraph workflow: generate → validate → AI review → human approval → promote. Validation can request up to two regenerations. Approval resumes a Postgres checkpoint; rejection is recorded and supplied as feedback to a later proposal. Classification runs separately as described above.

Guardrails are enforced in code:

- Profiling and tool queries use a masked bronze view. Known personal values and recognizable contact details are redacted; free-text masking does not guarantee removal of every sensitive value.
- Schema/DQ tools read data and dry-run proposed operations without publishing changes. Structured outputs must pass the relevant deterministic validator.
- Gold SQL passes a static query/Jinja guard and a sandbox dbt build using a restricted `dbt_proposal` role with a 60-second statement timeout.
- Pipeline, gold, proposal and agent-state roles have separate permissions. A proposal role cannot write production gold.
- Agent runs have a configured cost cap. Schema, DQ and gold promotion requires a named human decision; classification uses its explicit acceptance and review policy.

Prompts live in [`agents/prompts/`](agents/prompts/), and each call records its prompt hash. The [operations guide](docs/operations.md#agent-workflow-details) explains tools, retries, checkpointing and promotion.

## Validation and limitations

**Software behavior.** Tests cover ingestion and crash recovery, idempotent reruns, contract validation, parsing, deduplication, quarantine conservation, atomic silver publication, agent controls and gold metrics. dbt tests check keys, relationships, accepted values and the silver-to-gold grain. The dated 375-test snapshot used:

```bash
docker compose exec -T dev pytest -q \
  tests/test_silver_engine.py tests/test_gold.py tests/test_run_pipeline.py \
  tests/test_rule_types_validation.py tests/test_contracts.py \
  tests/test_interface.py tests/test_gold_agent.py
```

Start the dev container with `make dev-up` first. This command selects a subset; `make test` runs the full suite. Final focused regressions and a rebuild of the supplied dataset verified that flagged `999` targets no longer produce SLA outcomes, invalid costs do not enter core spend metrics, and duplicate losers remain accounted for across reruns.

**Agent quality.** The [evaluation harness](evals/run_evals.py) supports repeated runs, planted DQ issues, schema expectations, format compliance, consistency, cost, latency and canaries. Its present coverage is incomplete:

| Agent | What the LLM evaluation covers | Remaining gap |
|---|---|---|
| Schema and DQ | Generation against fixtures | Excludes the live tool loop, AI review and human decisions; an exploratory local run had schema errors and low DQ recall, so no reliable quality baseline is established |
| Classification | Scoring code exists | No labelled fixture rows; accuracy and confidence calibration are unmeasured |
| Gold | Deterministic SQL guards, sandbox builds and model tests exist | No fixtures evaluating LLM model-design quality |

Passing software tests does not establish agent accuracy or measured productivity gains. Filling a representative classification fixture and investigating schema/DQ evaluation failures would be the next validation work.

**Deployment limits.** This is a local batch implementation with full silver/gold rebuilds. It has no production scheduler or demonstrated concurrent-writer design. File-level idempotency does not define business update ordering across changing extracts. Some input distributions look synthetic, so the marts support business questions without claiming causal insights from this sample. Windows instructions are untested.

## Cost and observability

The 1 December 2026 local call-history snapshot contains **191 calls**, **1,521,509 input tokens** and **584,683 output tokens**, estimated at **$4.48** using [`config/human/llm.yml`](config/human/llm.yml). This includes development iterations and AI reviews. It is accumulated recorded usage, not a per-batch estimate or a provider billing total, and excludes infrastructure costs.

`make agent-report` reports current cost and token totals, average call latency and proposal acceptance counts. A routine pipeline run uses committed artifacts and makes zero LLM calls. New-source cost depends on new distinct text values, batching, cache reuse and proposal retries; it cannot be extrapolated from raw row count alone.

Pipeline stages record run IDs, row counts, statuses and timing in `meta.pipeline_runs`. Threshold checks record alerts; LLM calls and graph checkpoints live in Postgres. `make trace ticket=TICKET_ID` follows a record through its source, silver/quarantine and gold (replace `TICKET_ID` with a real ID). `make lineage table=gold.fct_tickets` shows configured table dependencies; it is not execution history. Details and optional external tracing are in the [operations guide](docs/operations.md).

## What changes at 100× scale

At 1M+ rows with daily incremental loads, I would replace full rebuilds with versioned, incremental processing. At 10M rows, I would also budget explicitly for high-cardinality text and profile scans:

- Track new files through durable ingestion checkpoints; define ticket update ordering before choosing merge behavior.
- Recompute affected keys and gold partitions, with bounded late-arrival windows and explicit backfills; compare incremental outputs with full-rebuild controls.
- Use distributed processing and storage sized by measured bottlenecks; avoid forcing a large silver dataset through a single Postgres publication step.
- Classify new distinct values only, budget worst-case unique descriptions, use bounded asynchronous batches, and route uncertain cases to review. Sample or approximate expensive profiling aggregates.
- Add scheduling, retries, concurrency control, service-level targets, access governance and cost monitoring before unattended production operation.

Databricks would be one deployment option if it fits the operating environment. The [production design notes](docs/production-design.md) describe ingestion, update, replay and governance choices and their tradeoffs; they are proposed changes, not implemented features.

## Repository guide

| Location | Contents |
|---|---|
| [`pipeline/`](pipeline/) | Shared helpers, bronze ingestion, silver rule engine, dbt gold project and orchestration |
| [`agents/`](agents/) | Shared graph/client/state, evidence tools, silver/gold agents, CLI and prompts |
| [`config/human/`](config/human/) | Human-written configuration: thresholds, LLM settings, domain context, manual rules, enrichment/incident wiring and the dbt seed. Agents never write here |
| [`config/agent/`](config/agent/) | Approved agent outputs: schema contract, cleaning rules, taxonomy and mapping seeds. Changed by approving a proposal |
| [`proposals/`](proposals/) | Generated artifacts and review reports; local Postgres stores decision state |
| [`tests/`](tests/) and [`evals/`](evals/) | Software tests and agent evaluation harness/fixtures |
| [`docs/operations.md`](docs/operations.md) | Commands, staged execution, approvals, queries, lineage and platform guidance |
| [`docs/production-design.md`](docs/production-design.md) | Incremental processing, backfills, scaling and governance proposals |

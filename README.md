# turgon-ai-medallion-pipeline
Agentic Accelerated Data Pipeline

A bronze → silver → gold pipeline for facilities maintenance tickets: 10,280 messy CSV rows with mixed date formats, free-text categories, sentinel values and duplicate claims. The pipeline itself is plain, deterministic code driven by config. LLM agents only *propose* that config (schema contract, data-quality rules, label mappings, gold models). A human approves each proposal before it reaches the pipeline.

## How to run

You need Docker (Docker Desktop on macOS: keep the repo under a folder Docker can share, such as `/Users/...`). From a fresh clone:

```bash
docker compose up --build --exit-code-from app
```

That one command builds the image, starts Postgres, creates the database roles and schemas, and runs bronze → silver → gold → alerts. It ends with `Run summary: bronze=10280 silver=10256 quarantined=24`. No `.env` and no API key are needed to run the pipeline: the defaults in `.env.example` are built in.

`--exit-code-from app` makes the command finish on its own once the pipeline is done, and return the pipeline's exit code (0 on success). Without it, Postgres keeps running and `docker compose up` stays attached until you press Ctrl-C. The flag also stops Postgres at the end. Its data stays in the `pgdata` volume, and the `make` commands below start it again on demand.

Day-to-day commands:

| Command | What it does |
|---|---|
| `make run` | Re-run the whole pipeline. Bronze skips a file it has already ingested; silver and gold are rebuilt |
| `make bronze` | Ingest raw CSVs only. Works before the silver schema exists; enforces schema drift checks when it does exist |
| `make silver` | Rebuild silver and quarantine from existing bronze using approved config and seeds; run silver quality alerts |
| `make gold` | Build gold with dbt against existing silver, including seeds and tests |
| `make lineage table=silver.tickets` | Show configured upstream table and file dependencies, including bronze and mapping seeds |
| `make test` | Full test suite, about 7 minutes. Run `make dev-up` once first for faster repeat runs |
| `make dbt cmd="test --select fct_tickets"` | Run dbt on its own against the same Postgres |
| `make agent name=dq` | Run one agent (`schema`, `dq`, `classify`, `gold`); needs `OPENAI_API_KEY` in `.env` |
| `make review` / `make approve id=…` / `make reject id=… reason="…"` | List, approve or reject agent proposals. Approve and reject need `APPROVER` in `.env` (or `--by` when calling `agents.cli.approve` directly) |
| `make agent-report` | LLM cost, token and acceptance totals per agent |
| `make drift-demo` | Run the drift check on a sample file with schema drift, then the schema agent in drift mode |

To use the agents, `cp .env.example .env` and set `OPENAI_API_KEY` (and `APPROVER`, the name recorded on approvals).

**Don't start with `make agents`.** It runs the agents in sequence and skips only those whose latest proposal is approved in *this machine's* agent database. On a fresh machine that database is empty, so it would pay to re-propose configs that are already approved and committed. The pipeline never needs the agents; run one on purpose with `make agent name=…`.

### Run one layer at a time

After `docker compose build app`, each layer can be run independently:

```bash
make bronze
make silver
make gold
```

Each command stops after its selected layer. `make silver` does not ingest pending raw files, and `make gold` does not rebuild silver. Bronze and silver initialize the database roles and schemas automatically. None of these commands calls an LLM. Use `make dbt cmd="build --select fct_tickets"` to select individual gold models.

For an agent-assisted change, run only the affected agent and layer. For example:

```bash
make agent name=dq
make review
# Read the proposal, then approve it using the ID printed above:
make approve id=<proposal-id>
make silver
# Rebuild downstream outputs when needed:
make gold
```

If generated artifacts do not exist yet, start with `make bronze`, then run and approve the schema agent. Supply the human-owned enrichment/incident wiring in `config/silver_schema.yml` and business context in `config/domain.md`. Run classification to create any required mapping seeds before asking the DQ agent for rules that use them. Then run `make silver`, run and approve the gold agent, and run `make gold`. A missing taxonomy can be proposed with `make agent name=classify task=taxonomy` and approved with `make approve-taxonomy id=…`; classification review queues use `make approve-classify file=…`.

Bronze requires no silver schema, rules, seeds or gold project. Silver requires bronze, its schema, rules, thresholds and any referenced seeds. Silver can run before a gold interface is declared; once `pipeline/gold_dbt/models/sources.yml` exists it must satisfy that interface. The schema and DQ agents still require this source declaration as project scaffolding. Gold requires existing silver and a configured dbt project with its referenced models and seeds. These commands provide staged execution; they do not generate the human-owned project configuration. There is no automatic `make bootstrap` command.

Bronze and silver stages are recorded in `meta.pipeline_runs`. Silver-only alerts are recorded in `meta.alerts` without replacing the full-run statistics baseline; gold-only execution uses dbt's logs and results. `make run` retains the full bronze → silver → gold → alerts workflow.

### Table lineage

Run this from the repository root to inspect only silver's upstream dependencies:

```bash
make lineage table=silver.tickets
```

It follows the current schema and rule configuration, including enrichment and rule lookup seeds. It also follows bronze to the raw CSV file set. To show only direct inputs, use `make lineage table=silver.tickets depth=1`. Quarantine has its own target: `make lineage table=silver.tickets_quarantine`.

```bash
# Export a diagram that opens directly in a browser:
make lineage table=silver.tickets format=svg output=state/silver-lineage.svg

# Combine PySpark dependencies with dbt's declared table dependencies:
make lineage table=gold.fct_tickets
make lineage table=silver.tickets direction=downstream
make lineage table=all
```

Silver-only upstream queries need no dbt manifest. Queries involving gold, downstream dependencies, or the full graph read `state/dbt_target/manifest.json`, produced by a dbt build or docs generation. If it is missing, or after changing dbt models, refresh it with `make dbt cmd="parse"`; this parses the project without rebuilding tables. The command reports the manifest's generation time. Tests and unapproved gold proposal models are excluded from the data-flow graph.

Use `direction=both` for a table's ancestors and descendants. `format=json` exports structured nodes and edges; `format=mermaid` exports a Mermaid diagram. With no `table`, the command defaults to the configured silver table. `table=all` selects the complete graph. No lineage query starts Spark, Postgres or an agent; it reads local configuration and artifacts only.

This is **configured table lineage**, not execution history or a guarantee that a table exists. Raw inputs are shown as the configured `data/raw/*.csv` file set, and seed files are listed even when not yet created. Configuration files are recorded as transformation definitions rather than data inputs. Use `make trace ticket=…` for record lineage and `meta.pipeline_runs` for run history. The combined graph is available through this command and its exports; the native dbt docs graph continues to show dbt-managed dependencies only.

**On Windows** (not tested; based on how the repo is built):
- **The one command above works as is** in PowerShell, with Docker Desktop on its WSL 2 backend (the default).
- **The `make` commands need a Linux shell.** Windows has no `make`, and the Makefile also uses `grep`. Use WSL 2: in an Ubuntu shell, run `sudo apt install make git`, and clone the repo inside the Linux filesystem (e.g. `~/code/...`, not `/mnt/c/...`). Cloning there also keeps Spark and the test suite fast, because the repo folder is mounted into the containers.
- **Without WSL 2, call Docker Compose directly**, since each `make` target is a thin wrapper:
  - `docker compose run --rm app python -m pipeline.orchestration.run_pipeline` instead of `make run`
  - Add `--stage bronze` or `--stage silver` to run just that layer; use `docker compose run --rm app dbt build --project-dir pipeline/gold_dbt --profiles-dir pipeline/gold_dbt` for gold only
  - `docker compose run --rm app pytest -v` instead of `make test`

## Architecture

[![Medallion architecture: raw CSV to bronze Delta and silver processing in local Spark; passing batch checks publishes silver and quarantine tables atomically to Postgres, then dbt builds gold. Failed checks stop before publishing.](docs/images/pipeline-architecture.png)](docs/images/pipeline-architecture.svg)

**Pipeline layout.** Each folder under `pipeline/` is named after the layer its code writes to: `common/` (settings, Spark session, run metadata, lineage trace), `bronze/`, `silver/`, `gold_dbt/` (the dbt project) and `orchestration/` (runs bronze → silver → gold → alerts). `agents/` is split the same way: `core/` (the shared generate → validate → review → approve graph, LLM client, state store), `evidence/` (read-only profiler and tools), `silver/` and `gold/` (the agents) and `cli/`.

**Storage.** Bronze and run metadata live in Delta. Silver, gold and agent state live in Postgres. dbt runs standalone with `make dbt`, which is `docker compose run --rm app dbt build --project-dir pipeline/gold_dbt --profiles-dir pipeline/gold_dbt`. That command works inside the app container only: Postgres is reachable as host `postgres` on the compose network (no port is published), and `profiles.yml` reads the `PG_*` settings from `.env` (or `DBT_PG_*`, which take precedence).

**Database roles.** `pipeline` owns silver. `dbt_gold` reads silver and owns gold. `dbt_proposal` reads gold and only the non-PII columns of `silver.tickets`, and owns `gold_proposal`, where the gold agent's LLM-written SQL is validated; it cannot write gold. `agent` owns the agent schema; no other role can read it. Bootstrap refuses to run if any of these schemas is owned by the wrong role.

**Guardrails on the agents.** These are enforced in code, not in prompts:
- Agents see a PII-masked view of bronze and a deterministic profile, never raw rows.
- Their tools are read-only. `test_rule` and `test_cast` dry-run a proposal on the masked view and report counts.
- Every proposal must load against the committed contract before a human sees it.
- LLM-written gold SQL passes a static guard: one `SELECT`, and only `ref()`, `source()` and `dim_key()` as Jinja. It then runs as the `dbt_proposal` role with a 60 s statement timeout.
- Each run has a cost cap (`AGENT_COST_CAP_USD`).
- Nothing an agent produces reaches the pipeline without a human approval, recorded with the approver's name.

### Shared agent flow (schema, DQ and gold)

The **schema, DQ and gold agents each run this workflow independently**, using the shared LangGraph `StateGraph` built in `agents/core/graph.py`. Each agent supplies its own prompt, tools, validator and promote step through an `AgentSpec`. The classification agent uses a separate workflow, described below.

[![Shared workflow for schema, DQ and gold agents, each run independently: generate, validate with up to two retries, AI review, checkpointed human approval, then promote or end without changes. Classification follows a separate workflow.](docs/images/agent-workflow.png)](docs/images/agent-workflow.svg)

- **generate.** A tool loop with the mid-tier model: at most 8 read-only tool calls (`profile_column`, `run_sql`, `test_cast`, `test_rule`), then one structured JSON call that returns the proposal. On a retry it gets the original context, its last proposal and the validation errors. When the agent's previous proposal was rejected, the rejection reason is passed in as feedback.
- **validate.** Plain code. The proposal must load against the committed contract, and gold SQL must pass the static guard and run as `dbt_proposal`. After 2 failed retries the run ends as `needs_human`.
- **ai_review.** A model from a different family, starting from fresh context (profile and proposal only). It may call `test_rule` up to 3 times and returns a verdict with risk flags.
- **human_review.** Calls LangGraph's `interrupt()`. The run stops here, and its state is saved by `PostgresSaver` in the `agent` schema, with the proposal ID as the thread ID. `make approve` / `make reject` resume that thread later, from any process.
- **promote.** Writes the approved artifact into `config/` or `pipeline/gold_dbt/models/`.

The classify agent (`agents/silver/classify.py`) does not use the graph. It calls the LLM client directly. Its taxonomy proposal waits for `make approve-taxonomy id=…`. Its labels are applied automatically when confidence is at least 0.9, the label is in the label set and the value has no mapping yet. All other labels go to a review file, applied with `make approve-classify file=…`.

### Prompt versions, traces and cost

**What's built in:**
- **Prompt versions.** Prompts are versioned files in `agents/prompts/<agent>/*.md`, tracked in git. Every LLM call records the hash of the exact prompt it sent. Eval results are stored per prompt-set hash (`evals/results/<hash>.json`), and `make eval-promote` keeps the last good set as a baseline, so a prompt change can be compared with the version before it.
- **Call log and cost.** Every LLM call is logged in the `agent.llm_calls` table, including cache hits and failures. Each row holds the agent, the proposal, the model, tokens, cost (priced from `config/llm.yml`), latency and status. `make agent-report` totals them per agent, and a cost cap per proposal stops a run that gets too expensive.
- **Run state.** Each LangGraph run is checkpointed in Postgres, so a paused run's state can be inspected and resumed.

**Full tracing with LangSmith (not set up).** LangGraph and LangChain send traces to LangSmith, LangChain's observability platform, when `LANGSMITH_TRACING=true` and `LANGSMITH_API_KEY` are set. The client library is already installed. That would add:
- one trace per agent run, showing each graph step (generate, tool calls, validate, ai_review) with its prompts, outputs and latency;
- token and cost totals per run and per step;
- the prompt hub, for versioned prompts with tags;
- datasets and evaluations, alongside the run that produced them.

The catch is that traces contain the prompts: masked profiles and ticket text. To keep that data in-house, use a self-hosted LangSmith. On Databricks, the native option is **MLflow Tracing**: `mlflow.langchain.autolog()` traces LangGraph runs into Unity Catalog, under the same governance as the data.

## Agent assessment

**Where the saving comes from: reuse.** None of the pipeline code names a ticket column. The silver engine, the rule-type catalogue and the profiler are generic; everything specific to this dataset lives in `config/`. For a new source, a person writes only two short files:
- `config/domain.md`: who uses the data and what they ask (27 lines here);
- `config/labels.yml`: the target taxonomy (45 lines).

The agents propose the rest: the schema contract, the data-quality rules, the label mappings and the gold models. Each proposal is reviewed before it lands. Profiling a new source and writing its contract and rules by hand is the slow, repetitive part of onboarding data, and it's what the schema and DQ agents take over, again on every schema drift. On this single dataset, building the framework took longer than writing these configs by hand would have. The payoff starts with the second source.

Each proposal, with its outcome and the reason for any rejection, is kept in `proposals/<agent>/`.

Every agent also runs an **AI review** step: a different model family checks the proposal against the profile and attaches risk flags. Its flags were sometimes right: it marked the cost rule that would have nulled 34% of rows as high risk. They were sometimes wrong: both gold high-severity flags described below were false positives. Treat it as a second reader that needs a human, not as a gate.

### Schema agent: proposes the silver contract

**What it does.** Reads the profile of the all-STRING bronze table and proposes `config/silver_schema.yml`: each column's type, semantic type, sensitivity (PII), and the date formats to parse. In drift mode it proposes a migration when a new file's columns differ.

**Sample.** Input: the `created_at` profile, with values like `2024-10-24 14:32:10`, `2024-07-25T18:27:44`, `28-Feb-2024 17:03` and `02/14/2025 08:16 AM`. Output:

```yaml
- name: created_at
  type: timestamp
  formats: ["yyyy-MM-dd'T'HH:mm:ss", "yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd",
            "MM/dd/yyyy hh:mm a", "MM/dd/yyyy", "dd-MMM-yyyy HH:mm", "MM-dd-yyyy HH:mm:ss"]
```

**What it replaced.** Profiling 13 all-STRING columns by hand: distinct values, null tokens and sentinels, and spotting seven different timestamp formats in a single column. Then writing the contract with types, semantic types, PII sensitivity and parse formats. In drift mode it repeats that work when a new file changes shape.

**Where it still needed a human.** Its first drafts weren't usable on their own: the read-only test tools and the validator are what turned them into a correct contract. For the obviously typed columns, reviewing its output took about as long as writing them would have.

### DQ agent: proposes silver data-quality rules

**What it does.** Proposes `config/silver_rules.yml` from a fixed catalogue of rule types: key, parse, enum map, range, field order, conditional presence, reference extraction and more. Each rule gets an action (quarantine, fix or flag) and a `why`. Every rule is dry-run on the masked bronze view, and the summed quarantine rate must stay under the 5% circuit breaker.

**Sample.** Input: the `cost` profile, where besides plain numbers the values include `N/A` (494 rows), `TBD` (484), `-1` (192), `error`, `-999` and `$4432.08`. Output, as approved:

```yaml
- id: parse_ticket_cost
  type: parse_money
  columns: [cost]
  params: {allow_negative: false}
  action: flag            # earlier draft: nullify, rejected
  flag: cost_flag
  observed: 207           # 2.0% of 10,280 rows flagged, values kept
```

**What it replaced.** Hunting for data-quality issues column by column and across columns, writing the 17 rules, and dry-running each one to know how many rows it touches. It found cross-column and cross-row checks: date order, status against resolution date, and duplicate claims parsed from notes. Each rule arrives with its dry-run counts and the circuit-breaker arithmetic already done.

**Where it still needed a human.** The policy calls: flag or nullify, quarantine or keep. Its default leans towards destroying data. Both real rejections were for nulling values that should only have been flagged, once for `resolved_at` and once for the cost of 34% of rows. Every approved version needed careful reading.

### Classification agent: maps messy text to labels

**What it does.** Three batched, cached tasks:
- `category`: raw category text → canonical taxonomy.
- `description`: free-text description → inferred category, urgency signal, floor and area.
- `notes`: resolution-note templates → implied status.

Results above a confidence threshold are stored automatically. The rest go to a human queue (CSV). Approved results are exported to `config/seeds/*.csv`, which silver joins. Only distinct values are sent, deduplicated and cached, so only new distinct values ever reach the LLM.

**Sample.**

```
category:     "a/c" → HVAC (0.98)        "asdf" → Uncategorized (0.99)
              "access control" → Security And Access (0.99)
description:  "Breaker keeps tripping in server room 391. Critical — affects production systems."
              → inferred_category=Electrical, urgency_signal=critical, location_area="server room 391"
```

**What it replaced.** Mapping 96 messy categories, 4,612 free-text descriptions and 37 note templates to labels. Nobody would have done the descriptions by hand. About 95% were confident enough to store automatically.

**Where it still needed a human.** The other 5% (254 items) went to a review queue. The eval's labelled set was never filled in, so nobody has measured how often the automatic 95% is wrong.

### Gold agent: proposes dbt models

**What it does.** Reads the silver contract, the gold interface and `config/domain.md`, and proposes new marts as dbt SQL plus `schema.yml` tests. The SQL guard checks them, `dbt build` runs them as `dbt_proposal` in a sandbox schema, and the AI review checks them before a human approves. Approval copies the models into `pipeline/gold_dbt/models/gold/` and never overwrites existing ones.

**Sample.** Input: the silver columns, including the DQ agent's `claimed_duplicate_of` and `duplicate_claim_tier`, and the rule in `config/domain.md`: "'Duplicate of ticket #N' notes are unproven claims. Report them as a claimed-duplicate rate; never drop the tickets." Output: `mart_duplicate_claim_review_queue` (823 rows). It has one row per claiming ticket with a `claim_review_state` (`target_not_found`, `self_reference`, `target_opened_later`, `check_opening_dates`, `already_linked`, `separate_incidents_review`) and per-building coverage, plus `not_null`, `unique` and `relationships` tests.

**What it replaced.** The scaffolding of each mart: grain, joins, coverage columns, `schema.yml` tests and documented screening logic. That's the boring 70% of writing a model.

**Where it still needed a human.** Metric definitions and grain, where the judgment is, so every model was read line by line. The AI review didn't remove that work: its high-severity flags on both recent proposals were false positives. It said `cost` was text when it's `double precision`, and it flagged the model's deliberate "undated" bucket. For a domain already understood, the saving here was modest.

## What changes at 100x scale

At 1M+ rows a day with incremental loads, I'd move the platform to Databricks. The design ideas carry over (medallion layers, rules as config, quarantine, agents that only propose), but most of today's plumbing is built for a full rebuild of one 10K-row file on a laptop.

| Today | On Databricks |
|---|---|
| Spark in local mode inside one container | Jobs compute, or serverless, sized per task |
| `run_pipeline` (plain Python, run by `make run`) | **Lakeflow Jobs**: a task graph of bronze → silver → gold → alerts, with retries, schedules or file-arrival triggers, backfills and failure notifications |
| Bronze reads a folder and skips files by sha256 | **Auto Loader** into a bronze streaming table: it discovers only new files, saves the bad records it can't parse instead of failing, and handles schema evolution. That replaces the file manifest |
| Silver rebuilt in full, then swapped into Postgres | **Lakeflow Declarative Pipelines** (formerly Delta Live Tables) processing each batch incrementally. Updates to existing tickets are upserted with `AUTO CDC` (formerly `APPLY CHANGES`), or `MERGE` on `ticket_id` |
| `silver_rules.yml` actions: quarantine / flag | Pipeline **expectations**: `expect_or_drop` with the dropped rows routed to a quarantine table, plain `expect` for flags. Each run's pass/fail counts are recorded in the pipeline's event log |
| Gold built by dbt in Postgres as full tables | dbt on a **SQL warehouse** (`dbt-databricks`) with incremental models, or materialized views in the same pipeline. Large facts use liquid clustering |
| Postgres roles, column grants, a PII-masked view for agents | **Unity Catalog** (below) |
| Agent state in a Postgres schema | **Lakebase**, Databricks' managed Postgres, under the same governance |
| LLM calls straight to OpenAI | Through **Unity Gateway** (formerly AI Gateway): per-endpoint rate limits, usage tracking and payload logging, and one place to swap models. Bulk classification can run as `ai_query` over only the new distinct values |
| Deployed by `docker compose` and `make` | **Databricks Asset Bundles**: jobs, pipelines and permissions defined in the repo and deployed per environment from CI |

**Unity Catalog and governance.** This is the biggest gain over today's hand-rolled roles:
- **One catalog per environment** (dev, staging, prod), with `bronze`, `silver`, `gold` and `agent` schemas. The grants mirror today's roles: the pipeline's identity writes silver, the dbt identity writes gold, the proposal identity reads gold only, and analysts read gold.
- **PII protection as column masks**, instead of a separate masked view and per-column grants re-applied on every swap. Only `submitted_by` and `assigned_to` are tagged PII today, and the free-text columns may contain PII. The `semantic_type` and `sensitivity` already in `silver_schema.yml` become Unity Catalog **tags**, and masks are applied by tag. The agents then read silver through the same masks as everyone else.
- **Lineage** comes from Unity Catalog automatically, column-level from bronze to the gold marts. That replaces the custom `make trace`.
- **Audit and cost** come from the system tables: who read or changed what, plus the spend per job and per warehouse. Agent approvals could also be logged there.

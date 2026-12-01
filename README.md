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
| `make test` | Full test suite, about 7 minutes. Run `make dev-up` once first for faster repeat runs |
| `make dbt cmd="test --select fct_tickets"` | Run dbt on its own against the same Postgres |
| `make agent name=dq` | Run one agent (`schema`, `dq`, `classify`, `gold`); needs `OPENAI_API_KEY` in `.env` |
| `make review` / `make approve id=…` / `make reject id=… reason="…"` | List, approve or reject agent proposals. Approve and reject need `APPROVER` in `.env` (or `--by` when calling `agents.cli.approve` directly) |
| `make agent-report` | LLM cost, token and acceptance totals per agent |
| `make llm-call [id=…] [proposal=…]` | List logged LLM calls, or show one call's full prompt and output |
| `make drift-demo` | Run the drift check on a sample file with schema drift, then the schema agent in drift mode |

To use the agents, `cp .env.example .env` and set `OPENAI_API_KEY` (and `APPROVER`, the name recorded on approvals).

**Don't start with `make agents`.** It runs the agents in sequence and skips only those whose latest proposal is approved in *this machine's* agent database. On a fresh machine that database is empty, so it would pay to re-propose configs that are already approved and committed. The pipeline never needs the agents; run one on purpose with `make agent name=…`.

**On Windows** (not tested; based on how the repo is built):
- **The one command above works as is** in PowerShell, with Docker Desktop on its WSL 2 backend (the default).
- **The `make` commands need a Linux shell.** Windows has no `make`, and the Makefile also uses `grep`. Use WSL 2: in an Ubuntu shell, run `sudo apt install make git`, and clone the repo inside the Linux filesystem (e.g. `~/code/...`, not `/mnt/c/...`). Cloning there also keeps Spark and the test suite fast, because the repo folder is mounted into the containers.
- **Without WSL 2, call Docker Compose directly**, since each `make` target is a thin wrapper:
  - `docker compose run --rm app python -m pipeline.orchestration.run_pipeline` instead of `make run`
  - `docker compose run --rm app pytest -v` instead of `make test`

## Architecture

```
                         data/raw/raw_tickets.csv
                                    │
  ┌──────────────────────── Spark (local) ────────────────────────────┐
  │                                 ▼                                 │
  │  BRONZE   pipeline/bronze   bronze.tickets (Delta)                │
  │           all STRING + lineage cols; sha256 per file, idempotent  │
  │                                 │                                 │
  │  SILVER   pipeline/silver   parse/cast ◄── config/silver_schema.yml
  │           rules + quarantine         ◄── config/silver_rules.yml  │
  │           enrichment joins           ◄── config/seeds/*.csv       │
  │           circuit breaker, row-conservation check                 │
  └─────────────────────────────────┼─────────────────────────────────┘
                                    │ JDBC to staging tables, swapped
                                    ▼ in atomically (one transaction)
  ┌──────────────────────────── Postgres ─────────────────────────────┐
  │  silver.tickets, silver.tickets_quarantine      (role: pipeline)  │
  │        │                                                          │
  │        ▼  dbt-postgres (pipeline/gold_dbt), standalone            │
  │  GOLD  gold.dim_* · fct_tickets · fct_incidents · mart_*          │
  │                                                 (role: dbt_gold)  │
  │  agent.*  proposals, llm_calls, llm_cache, checkpoints (role: agent)
  └───────────────────────────────────────────────────────────────────┘
          run metadata (meta.pipeline_runs, alerts, manifest): Delta

  AGENTS (agents/, run on demand, never inside the pipeline)
  ┌──────────────────┐   ┌────────────────────────────────────────────┐
  │ PII-masked bronze│──►│ generate ─► validate (code) ─► AI review ─►│
  │ profile + tools  │   │ human approve/reject (paused LangGraph run)│
  └──────────────────┘   └──────────────────────┬─────────────────────┘
                                                ▼ approved output
                 config/silver_schema.yml · silver_rules.yml · seeds/*.csv
                 pipeline/gold_dbt/models/gold/*.sql   (committed to git)
```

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

### Agent flow (LangGraph)

The schema, DQ and gold agents run on one shared LangGraph `StateGraph`, built in `agents/core/graph.py`. Each agent supplies its own prompt, tools, validator and promote step through an `AgentSpec`.

```
  START
    │
    ▼
  generate ──────────► validate (code, no LLM)
    ▲                     │
    │  errors, and        │ no errors
    │  fewer than 2       ▼
    │  retries so far   ai_review ──► human_review ── interrupt() ──┐
    │                     ▲                                         │ run paused,
    └─── errors ──────────┘                                         │ checkpoint saved
         (else → needs_human → END)                                 │
                                       make approve id=…  ──────────┤
                                       make reject id=… reason=…    │
                                                                    ▼
                                                approve → promote → END
                                                reject  → END
```

- **generate.** A tool loop with the mid-tier model: at most 8 read-only tool calls (`profile_column`, `run_sql`, `test_cast`, `test_rule`), then one structured JSON call that returns the proposal. On a retry it gets the original context, its last proposal and the validation errors. When the agent's previous proposal was rejected, the rejection reason is passed in as feedback.
- **validate.** Plain code. The proposal must load against the committed contract, and gold SQL must pass the static guard and run as `dbt_proposal`. After 2 failed retries the run ends as `needs_human`.
- **ai_review.** A model from a different family, starting from fresh context (profile and proposal only). It may call `test_rule` up to 3 times and returns a verdict with risk flags.
- **human_review.** Calls LangGraph's `interrupt()`. The run stops here, and its state is saved by `PostgresSaver` in the `agent` schema, with the proposal ID as the thread ID. `make approve` / `make reject` resume that thread later, from any process.
- **promote.** Writes the approved artifact into `config/` or `pipeline/gold_dbt/models/`.

The classify agent (`agents/silver/classify.py`) does not use the graph. It calls the LLM client directly. Its taxonomy proposal waits for `make approve-taxonomy id=…`. Its labels are applied automatically when confidence is at least 0.9, the label is in the label set and the value has no mapping yet. All other labels go to a review file, applied with `make approve-classify file=…`.

### Seeing LLM prompts and outputs

Every LLM call is logged in the `agent.llm_calls` table, including cache hits and failed calls. Each row stores the full prompt (`input_json`: the list of messages, each with a `type` and `content`) and the full response (`output_json`), plus `agent`, `proposal_id`, `model`, tokens, `cost_usd`, `latency_ms` and `status` (`ok`, `cache_hit`, `failed`, `cost_cap`). Tool-loop calls store the model's reply as `{"content", "tool_calls"}`. The tool results appear as `tool` messages in the next call's input.

To read them:

```bash
make llm-call                                # the 50 most recent calls (limit=N for more)
make llm-call proposal=gold-20261201-6d12    # one proposal's calls, in order
make llm-call id=186                         # one call: every input message, then the output
```

Only the `agent` role can read the schema, and Postgres publishes no port, so the command runs in the app container like the other `make` targets (`docker compose run --rm app python -m agents.cli.llm_call --id 186` without `make`).

Prompts can be large (the gold agent's run to 100 KB), so pipe them to `less` or a file. Use `make agent-report` for totals per agent. Prompt templates live in `agents/prompts/<agent>/`.

## Agent assessment

All numbers come from the agents' own records (`make agent-report`, the `agent.proposals` table and `evals/`), as of 2026-12-01. Total LLM spend for the whole build: **$4.24 over 186 calls**. Approval outcomes and reasons are in `proposals/<agent>/`.

Every agent also runs an **AI review** step: a different model family checks the proposal against the profile and attaches risk flags. Across all agents it cost $1.40, the largest single line. Its flags were sometimes right: it marked the cost rule that would have nulled 34% of rows as high risk. They were sometimes wrong: both gold high-severity flags checked below were false positives. Treat it as a second reader that needs a human, not as a gate.

### Schema agent: proposes the silver contract

**What it does.** Reads the profile of the all-STRING bronze table and proposes `config/silver_schema.yml`: each column's type, semantic type, sensitivity (PII), and the date formats to parse. In drift mode it proposes a migration when a new file's columns differ.

**Sample.** Input: the `created_at` profile, with values like `2024-10-24 14:32:10`, `2024-07-25T18:27:44`, `28-Feb-2024 17:03` and `02/14/2025 08:16 AM`. Output:

```yaml
- name: created_at
  type: timestamp
  formats: ["yyyy-MM-dd'T'HH:mm:ss", "yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd",
            "MM/dd/yyyy hh:mm a", "MM/dd/yyyy", "dd-MMM-yyyy HH:mm", "MM-dd-yyyy HH:mm:ss"]
```

**Record.**
- 1 proposal approved. 2 runs failed before proposing anything, because bronze didn't exist yet.
- $0.08.
- Offline eval of the first draft alone (without its tool loop): 0.82 type accuracy, but 0% format compliance. The test tools and validator are what turned drafts into a usable contract.

**Verdict.** Worth it for the format discovery: seven timestamp formats in one column is exactly the tedious, error-prone part. For typing 13 mostly obvious columns it was roughly break-even with writing the YAML by hand, once the framework existed. The drift mode is the better long-term case for it.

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

**Record.**
- 10 runs; 4 approved. The current rules file holds 17 rules.
- Of the 6 rejected:
  - 2 failed on API or output-format errors.
  - 2 were smoke tests during the Postgres move that hit LLM timeouts.
  - 2 were real rejections, and both for the same reason: the agent chose to **nullify** values a human wanted **flagged**. One was a `resolved_at` parse; the other would have nulled the cost of 34% of rows.
- $1.24 plus review.
- Offline eval of the first draft alone: recall 0.08 against the expected-issue list, 33% judge pass rate.

**Verdict.** Useful drafting, not a time-saver on review. It found cross-column and cross-row checks (date order, status vs resolution date, duplicate claims parsed from notes). Each rule arrives with dry-run counts and the breaker arithmetic already done. But its default leans towards destroying data, and every approved version needed careful reading. The policy calls (flag or nullify, quarantine or keep) stayed human.

### Classification agent: maps messy text to labels

**What it does.** Three batched, cached tasks:
- `category`: raw category text → canonical taxonomy.
- `description`: free-text description → inferred category, urgency signal, floor and area.
- `notes`: resolution-note templates → implied status.

Results above a confidence threshold are stored automatically. The rest go to a human queue (CSV). Approved results are exported to `config/seeds/*.csv`, which silver joins. Only distinct values are sent, deduplicated and cached, so cost scales with new distinct values, not rows.

**Sample.**

```
category:     "a/c" → HVAC (0.98)        "asdf" → Uncategorized (0.99)
              "access control" → Security And Access (0.99)
description:  "Breaker keeps tripping in server room 391. Critical — affects production systems."
              → inferred_category=Electrical, urgency_signal=critical, location_area="server room 391"
```

**Record.**
- 96 categories: 90 auto, 6 human.
- 4,612 descriptions: 4,364 auto, 248 human.
- 37 note templates.
- $0.27 in total.
- No accuracy figure: the eval's labelled set (`evals/fixtures/classify/golden.csv`) was never filled in, so quality rests on spot checks and the human queue.

**Verdict.** The clearest win. Mapping 4,612 free-text descriptions by hand isn't something anyone would have done, and it cost 27 cents. The caveat is real, though: without a labelled set, nobody has measured how often the auto-approved 95% is wrong.

### Gold agent: proposes dbt models

**What it does.** Reads the silver contract, the gold interface and `config/domain.md`, and proposes new marts as dbt SQL plus `schema.yml` tests. The SQL guard checks them, `dbt build` runs them as `dbt_proposal` in a sandbox schema, and the AI review checks them before a human approves. Approval copies the models into `pipeline/gold_dbt/models/gold/` and never overwrites existing ones.

**Sample.** Input: the silver columns, including the DQ agent's `claimed_duplicate_of` and `duplicate_claim_tier`, and the rule in `config/domain.md`: "'Duplicate of ticket #N' notes are unproven claims. Report them as a claimed-duplicate rate; never drop the tickets." Output: `mart_duplicate_claim_review_queue` (823 rows). It has one row per claiming ticket with a `claim_review_state` (`target_not_found`, `self_reference`, `target_opened_later`, `check_opening_dates`, `already_linked`, `separate_incidents_review`) and per-building coverage, plus `not_null`, `unique` and `relationships` tests.

**Record.**
- 5 runs; 3 approved, adding 5 marts.
- 2 were rejected as obsolete when gold moved from Spark to Postgres.
- $1.24 plus review.
- The AI review raised a high-severity flag on each of the last two approved proposals, and both were false positives when checked against the SQL. One claimed `cost` was text when it is `double precision`. The other flagged a NULL month that is the model's deliberate "undated" bucket.
- No offline eval (no gold fixtures).

**Verdict.** Good scaffolding: complete marts with grain, coverage columns, tests and documented screening logic, which is the boring 70%. Every model still had to be read line by line, because metric definitions and grain are where the judgment is. For a domain I already understood, the saving was modest.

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
| LLM calls straight to OpenAI | Through the **AI Gateway**: per-endpoint rate limits, usage tracking and payload logging, and one place to swap models. Bulk classification can run as `ai_query` over only the new distinct values |
| Deployed by `docker compose` and `make` | **Databricks Asset Bundles**: jobs, pipelines and permissions defined in the repo and deployed per environment from CI |

**Unity Catalog and governance.** This is the biggest gain over today's hand-rolled roles:
- **One catalog per environment** (dev, staging, prod), with `bronze`, `silver`, `gold` and `agent` schemas. The grants mirror today's roles: the pipeline's identity writes silver, the dbt identity writes gold, the proposal identity reads gold only, and analysts read gold.
- **PII protection as column masks**, instead of a separate masked view and per-column grants re-applied on every swap. Only `submitted_by` and `assigned_to` are tagged PII today, and the free-text columns may contain PII. The `semantic_type` and `sensitivity` already in `silver_schema.yml` become Unity Catalog **tags**, and masks are applied by tag. The agents then read silver through the same masks as everyone else.
- **Lineage** comes from Unity Catalog automatically, column-level from bronze to the gold marts. That replaces the custom `make trace`.
- **Audit and cost** come from the system tables: who read or changed what, plus the spend per job and per warehouse. Agent approvals could also be logged there.

**What doesn't come for free with the platform:**
- **Cross-row rules need state.** Duplicate detection, duplicate-claim matching and key uniqueness see the whole table today. With batches they need a persistent key table and window-bounded checks, or they silently miss pairs that cross batches.
- **Quarantine and the circuit breaker work per batch.** The 5% breaker should trip on a bad batch, not on history. Quarantined rows need a replay path once a rule is fixed.
- **Seeds become Delta tables.** The classification results are committed CSVs today (4,612 description rows already). They become tables keyed by hash, and only new distinct values are sent to the LLM. Cost already scales with distinct values, not rows.
- **Agents move off the load path.** They run on drift or on a schedule, over a sampled profile that's kept up to date incrementally, not on every load. Approvals become pull requests deployed through the bundle. The per-run cost cap and the human gate stay.

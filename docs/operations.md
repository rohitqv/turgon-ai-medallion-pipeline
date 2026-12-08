# Operating the pipeline and agents

[Back to the README](../README.md)

Run all commands from the repository root. The pipeline uses the committed configs and seeds; agent commands are optional and can incur LLM charges.

## Build and run

```bash
docker compose up --build --exit-code-from app
```

This starts Postgres and runs bronze → silver → gold → alerts. The command exits with the app's status and stops Postgres when the app finishes. Database data remains in the `pgdata` volume; Delta data and local artifacts remain under `state/`. Without `--exit-code-from app`, Compose stays attached to Postgres after the app finishes. The `make` commands start Postgres again when needed. The Makefile assumes the app image has already been built.

## Commands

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
make approve id=PROPOSAL_ID
make silver
# Rebuild downstream outputs when needed:
make gold
```

If generated artifacts do not exist yet, start with `make bronze`, then run and approve the schema agent. Supply the human-owned enrichment/incident wiring in `config/human/silver_wiring.yml` (merged into the contract on load; the schema agent never writes it), business context in `config/human/domain.md`, and any hand-written rules in `config/human/silver_rules_manual.yml`. Run classification to create any required mapping seeds before asking the DQ agent for rules that use them. Then run `make silver`, run and approve the gold agent, and run `make gold`. A missing taxonomy can be proposed with `make agent name=classify task=taxonomy` and approved with `make approve-taxonomy id=…`; classification review queues use `make approve-classify file=…`.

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

## Windows (not tested)

These instructions are expected to work based on the Compose setup; Windows has not been verified.
- **Use the Compose startup command** in PowerShell, with Docker Desktop on its WSL 2 backend (the default).
- **The `make` commands need a Linux shell.** Windows has no `make`, and the Makefile also uses `grep`. Use WSL 2: in an Ubuntu shell, run `sudo apt install make git`, and clone the repo inside the Linux filesystem (e.g. `~/code/...`, not `/mnt/c/...`). Cloning there also keeps Spark and the test suite fast, because the repo folder is mounted into the containers.
- **Without WSL 2, call Docker Compose directly**, since each `make` target is a thin wrapper:
  - `docker compose run --rm app python -m pipeline.orchestration.run_pipeline` instead of `make run`
  - Add `--stage bronze` or `--stage silver` to run just that layer; use `docker compose run --rm app dbt build --project-dir pipeline/gold_dbt --profiles-dir pipeline/gold_dbt` for gold only
  - `docker compose run --rm app pytest -v` instead of `make test`

## Agent workflow details

The **schema, DQ and gold agents each run this workflow independently**, using the shared LangGraph `StateGraph` built in `agents/core/graph.py`. Each agent supplies its own prompt, tools, validator and promote step through an `AgentSpec`. The classification agent uses a separate workflow, described below.

[![Shared workflow for schema, DQ and gold agents, each run independently: generate, validate with up to two retries, AI review, checkpointed human approval, then promote or end without changes. Classification follows a separate workflow.](images/agent-workflow.png)](images/agent-workflow.svg)

- **generate.** A tool loop with the mid-tier model: at most 8 read-only tool calls (`profile_column`, `run_sql`, `test_cast`, `test_rule`), then one structured JSON call that returns the proposal. On a retry it gets the original context, its last proposal and the validation errors. When the agent's previous proposal was rejected, the rejection reason is passed in as feedback.
- **validate.** Plain code. The proposal must load against the committed contract, and gold SQL must pass the static guard and run as `dbt_proposal`. After 2 failed retries the run ends as `needs_human`.
- **ai_review.** A model from a different family, starting from fresh context (profile and proposal only). It may call `test_rule` up to 3 times and returns a verdict with risk flags.
- **human_review.** Calls LangGraph's `interrupt()`. The run stops here, and its state is saved by `PostgresSaver` in the `agent` schema, with the proposal ID as the thread ID. `make approve` / `make reject` resume that thread later, from any process.
- **promote.** Writes the approved artifact into `config/agent/` or `pipeline/gold_dbt/models/`. Agents never write `config/human/`, which holds human-written settings.

The classify agent (`agents/silver/classify.py`) does not use the graph. It calls the LLM client directly. Its taxonomy proposal waits for `make approve-taxonomy id=…`. Valid new mappings are applied automatically when confidence is at least 0.9 and sanitization has not forced review. Other valid results go to a review file, applied with `make approve-classify file=…`; invalid labels and confidence values are rejected.

## Query the outputs

After a successful run, start Postgres and open its SQL shell using the default local credentials:

```bash
docker compose up -d postgres
docker compose exec postgres psql -U postgres -d warehouse
```

Use the database and admin user configured in `.env` if you changed those defaults. Example queries:

```sql
select category, priority, month, incidents, sla_met_pct, sla_coverage_pct
from gold.mart_sla_performance
order by incidents desc
limit 5;

select vendor, quarter, tickets, avg_cost, claimed_duplicate_rate
from gold.mart_vendor_scorecard
order by tickets desc
limit 5;

select building, category, month, total_cost, cost_coverage_pct
from gold.mart_cost_by_site
order by total_cost desc nulls last
limit 5;
```

The three core marts express their `_pct` metrics as fractions from 0 to 1. Use `\q` to leave psql.

## Tests, evaluations and call inspection

```bash
make dev-up
make test
make test-file f=tests/test_gold.py
make agent-report
make llm-call limit=20
```

`make dev-up` creates a persistent container to avoid repeated container startup. Tests use temporary state and a throwaway Postgres database. `make dev-down` removes the dev container.

Real LLM evaluations require `OPENAI_API_KEY` and incur charges:

```bash
make eval agents="schema dq" runs=3
make eval-promote
```

The harness writes results to `evals/results/<prompt_hash>.json`. Promotion checks completeness, canaries, errors, format compliance and regression against an existing baseline. A newly cloned repository has no guaranteed accepted baseline. Classification needs labelled rows in `evals/fixtures/classify/golden.csv`; gold has no LLM-evaluation fixtures. Schema and DQ scores cover generation, excluding the live tool loop, AI review and human decisions.

`make llm-call id=CALL_ID` shows the recorded prompt and output for a call. `make llm-call proposal=PROPOSAL_ID` filters its call history. Replace those placeholders with the IDs from the report. Prompts are tracked under `agents/prompts/`; each call records the prompt hash, model, usage, estimated cost, latency and status in `agent.llm_calls`.

## Optional external tracing

External tracing is not configured for this submission. The existing environment hooks are `LANGSMITH_TRACING=true` and `LANGSMITH_API_KEY`. Exported traces can contain prompts and ticket text, including text that masking did not identify. Deployment would need an approved destination and retention policy. Local Postgres call logs and graph checkpoints are available without external tracing.

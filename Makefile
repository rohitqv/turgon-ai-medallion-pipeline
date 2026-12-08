RUN = docker compose run --rm app

# Long-lived dev container: `make dev-up` starts the `dev` compose service (profile "dev", so plain
# `docker compose up` and `make run` are unchanged). `make test` / `make test-file f=tests/x.py`
# then use `docker compose exec` (no container start-up); without it they fall back to `run --rm`.
# JVM/Spark start-up still happens per pytest process. `make dev-down` removes the container.
DEV_UP = $(shell docker compose ps --status running --services 2>/dev/null | grep -qx dev && echo 1)
PYTEST = $(if $(DEV_UP),docker compose exec dev,docker compose run --rm app) pytest

.PHONY: dev-up dev-down spark-ui spark-ui-down test-file run bronze silver gold test agents agent approve-classify approve-taxonomy review approve reject eval eval-promote trace lineage docs drift-demo agent-report llm-call migrate-agent-state db-init dbt

run:
	$(RUN) python -m pipeline.orchestration.run_pipeline

# Each layer runs independently; upstream data and approved artifacts are reused.
bronze:
	$(RUN) python -m pipeline.orchestration.run_pipeline --stage bronze

silver:
	$(RUN) python -m pipeline.orchestration.run_pipeline --stage silver

gold:
	$(RUN) dbt build --project-dir pipeline/gold_dbt --profiles-dir pipeline/gold_dbt

dev-up:
	docker compose --profile dev up -d dev

dev-down:
	docker compose --profile dev rm -sf dev

# Spark History Server over state/spark-events: inspect finished runs at http://localhost:18080
spark-ui:
	docker compose --profile ui up -d spark-history
	@echo "Spark History Server: http://localhost:18080"

spark-ui-down:
	docker compose --profile ui rm -sf spark-history

test:
	$(PYTEST) -v

test-file:
	$(PYTEST) -v $(f)

agents:
	$(RUN) python -m agents.cli.run run

# make agent name=schema|dq|gold [mode=drift drift_file=PATH]  /  make agent name=classify task=category|description|notes|taxonomy
agent:
	$(RUN) python -m agents.cli.run run --name $(name) $(if $(task),--task $(task)) $(if $(mode),--mode $(mode)) $(if $(drift_file),--drift-file $(drift_file))

approve-taxonomy:
	$(RUN) python -m agents.silver.classify approve-taxonomy $(id)

approve-classify:
	$(RUN) python -m agents.silver.classify apply $(file)

review:
	$(RUN) python -m agents.cli.approve list --status proposed

approve:
	$(RUN) python -m agents.cli.approve approve $(id)

reject:
	$(RUN) python -m agents.cli.approve reject $(id) --reason "$(reason)"

# make eval [agents="dq schema classify gold"] [runs=3]  (needs OPENAI_API_KEY); results in evals/results/<prompt_hash>.json
eval:
	$(RUN) python -m evals.run_evals run $(if $(agents),--agents $(agents)) $(if $(runs),--runs $(runs))

# copies the current prompt hash's results to evals/results/baseline.json only if no canary fails and no score drops > 0.02
eval-promote:
	$(RUN) python -m evals.run_evals promote

trace:
	$(RUN) python -m pipeline.common.trace $(ticket)

# Configured table dependencies; no Spark, Postgres or LLM calls.
# make lineage [table=silver.tickets] [direction=upstream|downstream|both] [depth=1]
#              [format=text|json|mermaid|svg] [output=state/lineage.svg]
lineage:
	@docker compose run --rm --no-deps -T app python -m pipeline.common.lineage $(if $(table),--table "$(table)") --direction $(or $(direction),upstream) $(if $(depth),--depth $(depth)) --format $(or $(format),text) $(if $(output),--output "$(output)")

# make dbt [cmd="test --select fct_tickets"]  (dbt CLI in the app container, as dbt_gold; default: build)
dbt:
	$(RUN) dbt $(or $(cmd),build) --project-dir pipeline/gold_dbt --profiles-dir pipeline/gold_dbt

docs:
	docker compose run --rm -p 8080:8080 app python -m pipeline.orchestration.dbt_runner docs

# Needs config/agent/silver_schema.yml (approve the schema agent's proposal first). Read-only: never writes bronze/meta.
# The agent step runs in the container (key from .env); exit 2 (no key) is reported as skipped.
drift-demo:
	$(RUN) python -m pipeline.silver.drift --file data/samples/drift/raw_tickets_drift_sample.csv --baseline data/raw/raw_tickets.csv
	@$(RUN) python -m agents.cli.run run --name schema --mode drift --drift-file data/samples/drift/raw_tickets_drift_sample.csv; rc=$$?; if [ $$rc -eq 2 ]; then echo "agent step skipped: OPENAI_API_KEY not set"; elif [ $$rc -ne 0 ]; then exit $$rc; fi

agent-report:
	$(RUN) python -m agents.cli.report

# make llm-call [id=186] [proposal=gold-20261201-6d12] [limit=50]: with id, one call's full prompt and output; else a list
llm-call:
	$(RUN) python -m agents.cli.llm_call $(if $(id),--id $(id)) $(if $(proposal),--proposal $(proposal)) $(if $(limit),--limit $(limit))

migrate-agent-state:
	$(RUN) python -m agents.cli.migrate_state $(if $(abandon),--abandon-pending)

db-init:
	$(RUN) python -c "from pipeline.common.settings import get_settings; from pipeline.common.db import bootstrap; bootstrap(get_settings())"

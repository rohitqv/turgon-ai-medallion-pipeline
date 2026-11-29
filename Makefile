RUN = docker compose run --rm app

# Long-lived dev container: `make dev-up` starts the `dev` compose service (profile "dev", so plain
# `docker compose up` and `make run` are unchanged). `make test` / `make test-file f=tests/x.py`
# then use `docker compose exec` (no container start-up); without it they fall back to `run --rm`.
# JVM/Spark start-up still happens per pytest process. `make dev-down` removes the container.
DEV_UP = $(shell docker compose ps --status running --services 2>/dev/null | grep -qx dev && echo 1)
PYTEST = $(if $(DEV_UP),docker compose exec dev,docker compose run --rm app) pytest

.PHONY: dev-up dev-down test-file run test agents agent approve-classify review approve reject eval trace docs drift-demo agent-report

run:
	$(RUN) python -m pipeline.run_pipeline

dev-up:
	docker compose --profile dev up -d dev

dev-down:
	docker compose --profile dev rm -sf dev

test:
	$(PYTEST) -v

test-file:
	$(PYTEST) -v $(f)

agents:
	@echo "not yet implemented"

agent:
	@if [ "$(name)" = "classify" ]; then $(RUN) python -m agents.classify_agent run $(task); else echo "not yet implemented"; fi

approve-classify:
	$(RUN) python -m agents.classify_agent apply $(file)

review:
	$(RUN) python -m agents.approve list --status proposed

approve:
	$(RUN) python -m agents.approve approve $(id)

reject:
	$(RUN) python -m agents.approve reject $(id) --reason "$(reason)"

eval:
	@echo "not yet implemented"

trace:
	$(RUN) python -m pipeline.trace $(ticket)

docs:
	docker compose run --rm -p 8080:8080 app python -m pipeline.gold docs

drift-demo:
	@echo "not yet implemented"

agent-report:
	@echo "not yet implemented"

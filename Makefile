RUN = docker compose run --rm app

.PHONY: run test agents agent approve-classify review approve reject eval trace docs drift-demo agent-report

run:
	$(RUN) python -m pipeline.run_pipeline

test:
	$(RUN) pytest -v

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

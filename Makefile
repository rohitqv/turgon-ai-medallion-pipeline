RUN = docker compose run --rm app

.PHONY: run test agents agent review approve reject eval trace docs drift-demo agent-report

run:
	$(RUN) python -m pipeline.run_pipeline

test:
	$(RUN) pytest -v

agents:
	@echo "not yet implemented"

agent:
	@echo "not yet implemented"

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

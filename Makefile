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
	@echo "not yet implemented"

approve:
	@echo "not yet implemented"

reject:
	@echo "not yet implemented"

eval:
	@echo "not yet implemented"

trace:
	@echo "not yet implemented"

docs:
	@echo "not yet implemented"

drift-demo:
	@echo "not yet implemented"

agent-report:
	@echo "not yet implemented"

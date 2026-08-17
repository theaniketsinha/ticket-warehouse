.PHONY: install seed run agents test eval drift report baseline clean docker

install:
	python3 -m venv .venv && .venv/bin/pip install -q -r requirements.txt

seed:
	.venv/bin/python -m pipeline.main run --layers bronze
	.venv/bin/python scripts/seed_artifacts.py

run:
	.venv/bin/python -m pipeline.main run

agents:
	.venv/bin/python -m pipeline.main agents

test:
	.venv/bin/python -m pytest tests/ -q

eval:
	.venv/bin/python evals/run_eval.py

drift:
	.venv/bin/python -m pipeline.main drift

report:
	.venv/bin/python -m pipeline.main report

baseline:
	.venv/bin/python scripts/rebaseline.py

clean:
	rm -rf warehouse .agent_cache .pytest_cache

docker:
	docker compose up --build

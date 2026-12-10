.PHONY: install fetch-jars kafka-up kafka-down run-generator run-stream dashboard test lint demo clean

VENV ?= .venv
PYTHON ?= $(VENV)/bin/python

install:
	python3 -m venv $(VENV)
	$(VENV)/bin/pip install --upgrade pip
	$(VENV)/bin/pip install -r requirements.txt
	$(VENV)/bin/pip install -r requirements-dev.txt
	$(PYTHON) scripts/fetch_delta_jars.py

fetch-jars:
	$(PYTHON) scripts/fetch_delta_jars.py

kafka-up:
	bash scripts/start_kafka.sh

kafka-down:
	bash scripts/stop_kafka.sh

run-generator:
	$(PYTHON) -m src.generator --count 500 --rate 10 --seed 42

run-stream:
	$(PYTHON) -m src.stream_job

dashboard:
	$(PYTHON) -m src.dashboard

test:
	$(PYTHON) -m pytest -q

lint:
	$(VENV)/bin/ruff check src scripts tests

demo:
	$(PYTHON) -m scripts.run_recovery_demo --fresh --total 500 --rate 10 --seed 42 --source files

clean:
	rm -rf data .pytest_cache .ruff_cache
	find . -name __pycache__ -type d -exec rm -rf {} + 2>/dev/null || true

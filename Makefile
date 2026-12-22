.PHONY: sync lint format typecheck test check airflow-env typecheck-airflow test-airflow

sync:
	uv sync --all-extras

lint:
	uv run ruff format --check
	uv run ruff check

format:
	uv run ruff format
	uv run ruff check --fix

typecheck:
	uv run pyright
	uv run mypy

test:
	uv run pytest --cov --cov-report=term-missing

check: lint typecheck test

AIRFLOW_VERSION := 3.4.1
AIRFLOW_CONSTRAINTS := https://raw.githubusercontent.com/apache/airflow/constraints-$(AIRFLOW_VERSION)/constraints-3.14.txt

airflow-env:
	uv venv --python 3.14 .venv-airflow
	uv pip install --python .venv-airflow/bin/python "apache-airflow==$(AIRFLOW_VERSION)" -e . \
		pytest pytest-cov hypothesis pyright mypy --constraint $(AIRFLOW_CONSTRAINTS)

typecheck-airflow:
	.venv-airflow/bin/pyright --project airflow/pyrightconfig.json

test-airflow:
	.venv-airflow/bin/python -m pytest tests/airflow --no-cov

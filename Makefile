.PHONY: sync lint format typecheck test check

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

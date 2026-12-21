.PHONY: install test lint demo run serve mlflow
PY ?= python3

install: ## install with dev tools
	$(PY) -m pip install -e ".[dev]"

lint:
	ruff check .

test: ## lint, then the pipeline end to end on synthetic data
	ruff check .
	pytest -q

demo: ## the whole pipeline on synthetic data, no network (data in ./demo-data)
	bikedemand --home demo-data demo --results demo-data/results

run: ## the whole pipeline on real data (data in ./data, results in ./results)
	bikedemand run

serve: ## the forecast API on :8000
	uvicorn bikedemand.api:app --port 8000

mlflow: ## the MLflow UI on :5000 (runs, metrics, registered models)
	mlflow ui --backend-store-uri sqlite:///data/mlflow.db --port 5000

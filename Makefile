.PHONY: install lock lint test demo run export serve image loadtest mlflow
PY ?= python3

install: ## install with the pipeline and dev tools, from the lockfile
	$(PY) -m pip install -r requirements/dev.lock && $(PY) -m pip install --no-deps -e .

lock: ## re-resolve the lockfiles after changing pyproject.toml
	for spec in "serve:" "pipeline:--extra pipeline" "dev:--extra dev"; do \
	  name=$${spec%%:*}; extra=$${spec#*:}; \
	  uv pip compile pyproject.toml $$extra --python-version 3.12 --python-platform x86_64-manylinux_2_28 \
	    --generate-hashes --no-header -q -o requirements/$$name.lock; done

lint: ## ruff and mypy
	ruff check .
	mypy

test: lint ## lint, then the pipeline end to end on synthetic data, with coverage
	pytest -q --cov=bikedemand --cov-fail-under=80

demo: ## the whole pipeline on synthetic data, no network (data in ./demo-data)
	bikedemand --home demo-data demo --results demo-data/results

run: ## the whole pipeline on real data (data in ./data, results in ./results)
	bikedemand run

export: ## a serving bundle from the registry's @champion models -> data/serving
	bikedemand export

serve: ## the API on :8000, from data/serving
	BUNDLE_DIR=data/serving uvicorn bikedemand.api:app --port 8000

image: ## the API image with data/serving baked in
	docker build -f docker/serve.Dockerfile --build-context bundle=data/serving -t bike-demand-api .

loadtest: ## 100 req/s for 60 s against localhost:8000
	$(PY) scripts/loadtest.py --rate 100 --duration 60

mlflow: ## the MLflow UI on :5000 (runs, metrics, registered models)
	mlflow ui --backend-store-uri sqlite:///data/mlflow.db --port 5000

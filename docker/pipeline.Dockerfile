# The pipeline image (dbt, MLflow, training); the data folder is a volume. The API has its own image: serve.Dockerfile.
#
#   docker build -f docker/pipeline.Dockerfile -t bike-demand .
#   docker run --rm -v "$PWD/data:/data" bike-demand bikedemand run
#   docker run --rm -v "$PWD/data:/data" -p 8000:8000 -e BUNDLE_DIR=/data/serving bike-demand
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 BIKEDEMAND_HOME=/data
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements/pipeline.lock /tmp/pipeline.lock
RUN pip install --require-hashes -r /tmp/pipeline.lock
COPY pyproject.toml ./
COPY src/ src/
COPY dbt/ dbt/
RUN pip install --no-deps -e . && useradd --create-home --uid 1000 app && mkdir /data && chown app /data
USER 1000
VOLUME /data
EXPOSE 8000
CMD ["uvicorn", "bikedemand.api:app", "--host", "0.0.0.0", "--port", "8000"]

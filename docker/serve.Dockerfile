# The API image: the serving dependencies only (no dbt, no MLflow), and a model bundle baked in.
#
#   docker build -f docker/serve.Dockerfile --build-context bundle=data/serving -t bike-demand-api .
#   docker run --rm -p 8000:8000 bike-demand-api
#
# The image is the deploy unit: one image = one code version + one model bundle.
# To serve a different bundle without rebuilding, mount it: -v "$PWD/bundle:/bundle".

FROM python:3.12-slim AS build
WORKDIR /src
COPY pyproject.toml ./
COPY src/ src/
# the app itself only; its dependencies come from the hashed lockfile below
RUN pip wheel --no-cache-dir --no-deps --wheel-dir /wheels .

FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    BUNDLE_DIR=/bundle \
    # one OpenMP thread per worker: predictable latency, no oversubscription
    OMP_NUM_THREADS=1 \
    WEB_CONCURRENCY=2
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 1000 app
COPY requirements/serve.lock /tmp/serve.lock
RUN pip install --no-cache-dir --require-hashes -r /tmp/serve.lock && rm /tmp/serve.lock
COPY --from=build /wheels /wheels
RUN pip install --no-cache-dir --no-deps /wheels/*.whl && rm -rf /wheels
COPY --from=bundle --chown=1000:1000 . /bundle
USER 1000
EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/healthz', timeout=2)"
CMD ["sh", "-c", "exec uvicorn bikedemand.api:app --host 0.0.0.0 --port 8000 --workers ${WEB_CONCURRENCY} --no-access-log"]

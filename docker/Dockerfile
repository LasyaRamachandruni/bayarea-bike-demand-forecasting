# The pipeline and the API in one image; the data folder is a volume.
#
#   docker build -f docker/Dockerfile -t bike-demand .
#   docker run --rm -v "$PWD/data:/data" bike-demand bikedemand run
#   docker run --rm -v "$PWD/data:/data" -p 8000:8000 bike-demand
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 BIKEDEMAND_HOME=/data
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY pyproject.toml ./
COPY src/ src/
COPY dbt/ dbt/
RUN pip install -e . && useradd --create-home --uid 1000 app && mkdir /data && chown app /data
USER 1000
VOLUME /data
EXPOSE 8000
CMD ["uvicorn", "bikedemand.api:app", "--host", "0.0.0.0", "--port", "8000"]

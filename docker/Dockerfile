# Olist pipeline: Dagster (web UI + daemon) with dbt and Great Expectations.
#
# Builds for linux/amd64 and linux/arm64 (Intel and Apple-silicon Macs,
# Windows with WSL2, Linux). No credentials, .env or data are copied in:
# .dockerignore keeps them out, and docker-compose.yml mounts them at runtime.

# Python 3.11: dbt does not support 3.14, and requirements.txt is pinned for it.
# PYTHON_IMAGE lets a network that blocks Docker Hub pull the same official
# image from a mirror, e.g.
#   public.ecr.aws/docker/library/python:3.11-slim-bookworm
ARG PYTHON_IMAGE=python:3.11-slim-bookworm
FROM ${PYTHON_IMAGE}

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DAGSTER_HOME=/dagster_home \
    DBT_PROFILES_DIR=/app/docker \
    LOCAL_RAW_DIR=data/raw

# git: dbt deps can fetch git packages. curl: healthcheck.
# util-linux (setpriv) is already in the base image and is used to drop root.
RUN apt-get update \
 && apt-get install -y --no-install-recommends git curl \
 && rm -rf /var/lib/apt/lists/*

RUN useradd --create-home --uid 1000 pipeline \
 && mkdir -p /app /dagster_home \
 && chown pipeline:pipeline /app /dagster_home
WORKDIR /app

# Dependencies first, so a code change does not reinstall them.
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY --chown=pipeline:pipeline . .

# Set after `pip install` so changing it does not invalidate that slow layer.
# Packages are installed and the project parsed at build time, and the
# entrypoint parses again at start-up, so Dagster need not re-run
# dbt deps + parse in every process (see orchestration/definitions.py).
ENV OLIST_SKIP_DBT_PREPARE=1

# Bake dbt packages and a parsed manifest into the image. Placeholder values
# are enough: deps and parse never connect to BigQuery.
RUN cd dbt/olist \
 && GCP_PROJECT_ID=build-placeholder DBT_DEV_DATASET=build \
    setpriv --reuid=1000 --regid=1000 --init-groups dbt deps \
 && GCP_PROJECT_ID=build-placeholder DBT_DEV_DATASET=build \
    setpriv --reuid=1000 --regid=1000 --init-groups dbt parse --target dev

# The entrypoint starts as root only to make the mounted folders writable for
# uid 1000 (Linux hosts create missing bind-mount folders as root), then drops
# to the pipeline user before running anything.
RUN chmod 0755 /app/docker/entrypoint.sh
ENTRYPOINT ["/app/docker/entrypoint.sh"]

EXPOSE 3000
HEALTHCHECK --interval=30s --timeout=5s --start-period=180s --retries=3 \
  CMD curl -fsS http://localhost:3000/server_info || exit 1

CMD ["dagster", "dev", "-f", "orchestration/definitions.py", "-h", "0.0.0.0", "-p", "3000"]

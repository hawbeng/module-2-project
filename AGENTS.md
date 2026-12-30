# AGENTS.md

Instructions for coding agents (Claude Code, Gemini CLI, Codex, etc.) working in this repo.
`README.md` is the human guide; read it for setup and architecture.

## What this is

Olist customer value & payments pipeline (NTU SCTP DSAI Module 2 team project):
Kaggle → versioned copy in GCS → Great Expectations gate → Python loader → BigQuery `olist_raw`
→ dbt staging/marts (star schema) + dbt tests → notebooks and Streamlit dashboard. Dagster orchestrates.

## Layout

- `ingestion/` – Kaggle extract and BigQuery loader
- `quality/` – Quality Gate 1 (Great Expectations on the CSVs)
- `dbt/olist/` – dbt project (staging, marts, snapshots, tests)
- `orchestration/` – Dagster definitions, sensor, schedule
- `notebooks/`, `dashboard/` – analysis and Streamlit app
- `tests/` – Python unit tests (no cloud credentials needed)
- `docs/` – diagrams, technical report; `docker/`, `docker-compose.yml` – container build
- `data/` – raw CSVs, gitignored

## Environment

- Python **3.11** only (dbt does not support newer). Conda env: `bd-m2-g2`.
- Google auth is `gcloud auth application-default login`; no key files.
- Config comes from `.env`. **Never read, print or edit `.env`**; use `.env.example` for variable names.

## Commands

- `make unit` – Python unit tests (safe, offline). Run these after code changes.
- `make lint` – lint dbt SQL. `make manifest` / `make gate` – local CSV checks, no cloud writes.
- `make debug` – check the dbt connection (use this, not bare `dbt debug`).
- CI (`.github/workflows/ci.yml`) runs `pytest tests -q` and an offline `dbt parse --target ci`.

## Do not run without asking

`make ingest`, `make build`, `make all`, `dbt build`, `make snapshot`: these write to the shared
BigQuery project `sctp-dsai-514702`. Don't commit or push unless asked.

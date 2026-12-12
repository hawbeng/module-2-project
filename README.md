# Module 2 Project: Olist Customer Value & Payments Pipeline

NTU PaCE SCTP Advanced Professional Certificate in Data Science & AI — Module 2 team project.

**Business question:** Who are Olist's valuable customers, why don't they come back, and do instalment payment options help?
(Themes B — customer value and retention, and D — payments and instalments.)

## Architecture

```
Olist CSVs ──► Meltano (tap-csv → target-bigquery) ──► BigQuery olist_raw
          ──► dbt staging (olist_staging) ──► dbt marts (olist_marts, star schema)
          ──► dbt tests / Great Expectations ──► pandas + SQLAlchemy notebooks
Dagster orchestrates and schedules the pipeline; GitHub Actions runs dbt build on pull requests.
```

## Repository layout

| Folder | Contents |
|---|---|
| `ingestion/` | Meltano project that loads the raw CSVs into BigQuery |
| `dbt/olist/` | dbt project: staging models, star schema marts, tests |
| `orchestration/` | Dagster definitions and schedules |
| `notebooks/` | Analysis notebooks (pandas + SQLAlchemy) |
| `docs/` | Architecture diagrams, report, slide deck |
| `data/` | Raw Olist CSVs (gitignored — see `data/README.md`) |
| `.github/workflows/` | CI (dbt build on pull requests) |

## Setup

The warehouse is BigQuery project `sctp-dsai-514702`. Teammates have **read-only** access to
`olist_raw`, `dbt_bd_staging` and `dbt_bd_marts`, plus permission to run queries: enough for the
tests, the dashboard and the notebooks. Loading data and building models (`make ingest`,
`make build`, `dbt build`, `make all`) write to BigQuery and need write access.

### 1. Install the tools (once)

| | Mac | Windows |
|---|---|---|
| Git | `xcode-select --install`, or git-scm.com | **Git for Windows** from git-scm.com |
| Python 3.11 via conda | **Miniconda** from docs.conda.io | **Miniconda**, then run every step below in the **Anaconda Prompt** |
| Google Cloud CLI | cloud.google.com/sdk/docs/install, or `brew install --cask google-cloud-sdk` | **Google Cloud CLI installer** from cloud.google.com/sdk/docs/install |

Use Python **3.11**: dbt does not support newer versions.

### 2. Get the code and create the environment

```bash
git clone https://github.com/hawbeng/module-2-project.git
cd module-2-project
conda create -y -n bd-m2-g2 python=3.11
conda activate bd-m2-g2
pip install -r requirements.txt
```

Already cloned: `git switch main` and `git pull`. Run `conda activate bd-m2-g2` in every new terminal.

### 3. Sign in to Google (once)

```bash
gcloud auth application-default login
```

Sign in with the Google account that was given access. No key file is used. A warning about
**no quota project** is harmless; do not run `set-quota-project`, which needs more than read access.

### 4. Create `.env` (once)

Copy the example (Mac: `cp .env.example .env`, Windows: `copy .env.example .env`), then set:

```
GCP_PROJECT_ID=sctp-dsai-514702
GCP_LOCATION=US
DBT_TARGET=dev
DBT_DEV_DATASET=dbt_bd
OLIST_SNAPSHOT_DATE=2018-10-17
```

`DBT_DEV_DATASET=dbt_bd` and `DBT_TARGET=dev` point the dashboard and notebooks at
`dbt_bd_marts` and `dbt_bd_staging`, the datasets the current build lives in. Never commit `.env`.

### 5. Run the tests and the dashboard

| | Mac | Windows (no `make`) |
|---|---|---|
| Unit tests (no Google access needed) | `make unit` | `pytest tests -q` |
| Dashboard | `make dashboard` | `streamlit run dashboard/app.py` |

Expect `26 passed`. The dashboard opens at **http://localhost:8501**; the sidebar should show
`sctp-dsai-514702 · marts layer · snapshot 2018-10-17`. Press **Ctrl+C** to stop it.

### 6. Run the full pipeline (write access only)

1. Download the 9 Olist CSVs into `data/raw/` (source: `data/README.md`).
2. In `.env`, also set `GCS_RAW_BUCKET=sctp-dsai-514702-olist-raw`.
3. `cp dbt/olist/profiles.yml.example dbt/olist/profiles.yml`, then `make setup` once.
4. `make all` runs Gate 1, the load, `dbt build` and the unit tests in order. `make help` lists every target.

### Common errors

| Error | Fix |
|---|---|
| **"Not configured yet. GCP_PROJECT_ID is not set"** | `.env` is missing or not at the repo root (next to `README.md`). |
| **"DBT_TARGET is 'dev' but DBT_DEV_DATASET is not set"** | Add `DBT_DEV_DATASET=dbt_bd` to `.env`. |
| **`Not found: Dataset sctp-dsai-514702:dbt_<name>_marts`** or **`...:olist_marts`** | `DBT_DEV_DATASET` is not `dbt_bd`, or `DBT_TARGET` is not `dev`. |
| **`Access Denied ... bigquery.jobs.create`** or **`permission to query table`** | Signed in with a different Google account. Run step 3 again. |
| **`Could not automatically determine credentials`** | Step 3 has not been done. |
| **`No module named 'streamlit'`** (or `'sqlalchemy'`) | Run `conda activate bd-m2-g2`. |
| **`pip install` fails or compiles packages** | Not on Python 3.11. Check `python --version` and recreate the environment. |
| **`'make'`, `'conda'` or `'gcloud'` is not recognized** (Windows) | Use the commands in the Windows column, in the Anaconda Prompt; open a new terminal after installing gcloud. |
| **Port 8501 is already in use** | Stop the other dashboard, or add `--server.port 8502`. |

## Team

| Role | Owner |
|---|---|
| Ingestion & platform | TBC |
| Data modelling | TBC |
| Quality & orchestration | TBC |
| Analysis & storytelling | TBC |

## Working agreement

- `main` is the submission branch; work on feature branches and open pull requests.
- No secrets or raw data in Git.

# Module 2 Project: Olist Customer Value & Payments Pipeline

NTU PaCE SCTP Advanced Professional Certificate in Data Science & AI — Module 2 team project.

**Business question:** Who are Olist's valuable customers, why don't they come back, and do instalment payment options help?
(Themes B — customer value and retention, and D — payments and instalments.)

## Architecture

```
Kaggle API ──► versioned copy in GCS (olist/extract/<date>/<version>/)
          ──► Quality Gate 1: Great Expectations on the CSVs, before anything is loaded
          ──► Python loader (ingestion/load_olist.py) ──► BigQuery olist_raw
          ──► dbt staging ──► dbt marts (star schema)
          ──► Quality Gate 2: dbt tests (dbt build) ──► notebooks and Streamlit dashboard
Dagster runs the pipeline; a sensor starts a run when Kaggle has a new version.
GitHub Actions runs the Python tests and an offline dbt parse on pull requests and main,
and builds and starts the Docker image on amd64 and arm64 when the Docker files change.
```

## Repository layout

| Folder | Contents |
|---|---|
| `ingestion/` | Kaggle extract and the Python loader that loads the CSVs into BigQuery |
| `dbt/olist/` | dbt project: staging models, star schema marts, tests |
| `orchestration/` | Dagster definitions, sensor and schedule |
| `notebooks/` | Analysis notebooks (pandas + SQLAlchemy) |
| `docs/` | Architecture diagrams and the container plan |
| `data/` | Raw Olist CSVs (gitignored — see `data/README.md`) |
| `.github/workflows/` | CI (Python tests and dbt parse) and the Docker image build |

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

Expect `70 passed`. The dashboard opens at **http://localhost:8501**; the sidebar should show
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

## Run with Docker

Runs the whole pipeline (extract, manifest, Gate 1, load, dbt) in one container
with the Dagster UI, on Intel or Apple-silicon Macs, Windows (WSL2) and Linux.
No conda, gcloud or dbt install needed. The container **writes** to BigQuery and
GCS, so it needs a service-account key with write access, not a teammate's
read-only login.

**You need**

- Docker Desktop, Podman (see *Using Podman* below), Rancher Desktop with the
  *dockerd (moby)* engine, or any Docker engine with Compose v2.
- This repo cloned **outside** iCloud, OneDrive or Dropbox. Sync clients create
  conflict copies such as `foo 2.sql` that break dbt.
- `.env` at the repo root (copy `.env.example`; on Windows keep the file name
  exactly `.env`).
- The service-account key, saved as `secrets/gcp-sa.json`. Ask the project
  owner for it. Never commit it or paste it into chat; `secrets/` is git-ignored.
  Every teammate needs this key: a personal gcloud login is not enough, because
  teammates' logins are read-only. (The project owner may instead mount their
  own login through a git-ignored `docker-compose.override.yml` on their own
  machine; that does not work for anyone else.)
- A Kaggle key in `.env` (`KAGGLE_API_TOKEN`, or the legacy `KAGGLE_USERNAME` +
  `KAGGLE_KEY`). The sensor finds new data by asking Kaggle for the dataset's
  current version, so without a key it stops with a config error rather than
  skipping quietly. The first run downloads the data and keeps one versioned copy in
  Cloud Storage (`gs://<GCS_RAW_BUCKET>/olist/extract/<date>/<version>/`).
- To rebuild from a copy already in Cloud Storage instead (a fresh environment, no
  Kaggle account), set `SOURCE_MODE=gcs` in `.env`; it replays the newest
  complete copy, or the one named in `GCS_SOURCE_COPY` (`<date>/<version>`),
  checking each file against its recorded sha256. `SOURCE_MODE=local` (use the
  CSVs in `data/raw/`) is for offline development only.

**Start it**

```bash
docker compose up -d --build
```

The first build takes several minutes. Then open http://localhost:3000.

**What you should see.** `olist_new_data_sensor` is on and checks every
`OLIST_SENSOR_INTERVAL_SECONDS` (6 hours by default; put
`OLIST_SENSOR_INTERVAL_SECONDS=60` in `.env` to watch it):

- **Tick 1:** "1 run requested". The `olist_full_pipeline` run takes about 10
  minutes and ends green (dbt: 194 pass, 5 warn).
- **Tick 2 onwards:** "0 runs requested", with the reason *no new data (source
  version kaggle-v2 already processed)*.

Dagster's history and the sensor's memory live in `docker-data/dagster_home/`,
so they survive `docker compose down` and restarts. Delete that folder to make
the sensor treat the current data as new again.

```bash
docker compose logs -f dagster
```

```bash
docker compose down
```

| Problem | Fix |
|---|---|
| `WARNING: GOOGLE_APPLICATION_CREDENTIALS=... is not a file` | `secrets/gcp-sa.json` is missing. If Docker created a *folder* with that name, delete it and put the key file there. |
| `WARNING: found 0 of 9 Olist CSVs ... no GCS bucket` | Set `GCP_PROJECT_ID` and `GCS_RAW_BUCKET` in `.env` (the CSVs then come from Cloud Storage), copy the CSVs into `data/raw/`, or set the Kaggle key. |
| `No complete dated copy ... under gs://...` | Nobody has run the pipeline with the CSVs yet. Run it once on a machine that has them. |
| `/bin/sh^M: bad interpreter` | The repo was cloned with Windows line endings before `.gitattributes` was added. Re-clone. |
| Build fails at `FROM python:3.11-slim-bookworm` with a timeout | Your network blocks Docker Hub. Build from AWS's mirror of the same official image: `PYTHON_IMAGE=public.ecr.aws/docker/library/python:3.11-slim-bookworm docker compose up -d --build` (PowerShell: set `$env:PYTHON_IMAGE` first). |
| Permission denied writing `docker-data` (Linux) | `sudo chown -R 1000:1000 docker-data data/raw` |

**Using Podman.** Tested on macOS with Podman 5 (`podman machine`, rootless).
Use `podman compose` in place of `docker compose`; it runs the same
`docker-compose.yml`.

```bash
podman machine start
```

```bash
podman compose up -d --build
```

- `podman build` writes OCI images, which drop the `HEALTHCHECK`; nothing
  depends on it. Add `--format docker` to a manual `podman build` to keep it.
- *Linux only, not tested here:* on Fedora/RHEL with SELinux, add `:Z` to each
  bind mount in a git-ignored `docker-compose.override.yml`, or the container
  gets "permission denied". With rootless Podman on Linux, files in
  `docker-data/` belong to a sub-UID on the host; fix ownership with
  `podman unshare chown -R 1000:1000 docker-data data/raw`.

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

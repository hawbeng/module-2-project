# Containerisation plan: Olist Dagster pipeline

Status: **plan only.** Nothing here has been built or run yet. The Dockerfile
and compose file below are drafts to review before they become real files.

## 1. Goal and scope

Run the whole pipeline (extract → manifest → Gate 1 → load → dbt) in one
container on any machine with Docker, without the conda env, without iCloud,
and without anyone's personal gcloud login.

Assumed choices, to confirm (see section 8):

| Choice | Assumed |
|---|---|
| Container layout | One container running the web UI and the daemon (so the sensor ticks). *Built as `dagster-webserver` + `dagster-daemon` under `docker/run-dagster.sh`: `dagster dev` hung at start-up in the container.* |
| Landing zone | Google Cloud Storage stays the landing zone; BigQuery stays the warehouse |
| Local state | Host folders mapped as volumes for the CSVs and for `DAGSTER_HOME` |

Out of scope for now: the Streamlit dashboard, a production Dagster deployment
(separate webserver/daemon/Postgres), pushing an image to a registry, CI builds.

## 2. What the container has to deal with

Each item was observed in the two-tick sensor tests on 2026-12-17 (runs
`a7c01164` and `67ccad63`).

| Finding | Consequence for the container |
|---|---|
| The sensor's cursor lives in `DAGSTER_HOME` | `DAGSTER_HOME` must be a volume. A fresh home means an empty cursor, so the next tick reruns the full pipeline. |
| Every run rewrites tracked files: `ingestion/manifest.json`, `quality/gx/expectations/*`, `quality/gx/validation_definitions/*`, `quality/gx/great_expectations.yml` | The app folder inside the container must be writable. These changes stay inside the container (they are not mounted back over the repo), so they never dirty anyone's git checkout. |
| Each Dagster step process re-runs `dbt parse` and writes to `dbt/olist/target/` | `target/` must be writable; `dbt deps` is baked into the image so packages are never re-downloaded or synced. |
| iCloud created duplicate files (`foo 2.sql`) in `dbt_packages/`, which broke `dbt parse` | Never bind-mount the repo from an iCloud folder into the container. Copy the code into the image instead. |
| `profiles.yml` is git-ignored and personal | The image ships its own secret-free profile (all values from env vars). The `dev` target's `method: oauth` uses Google's default credentials, which honour `GOOGLE_APPLICATION_CREDENTIALS`, so a mounted service-account key works without a personal login. |
| BigQuery/GCS ran on a personal gcloud login on the Mac | The container uses a service-account key file, mounted read-only. |
| `.env` holds config and, later, the Kaggle key | Passed at runtime with `env_file`, never copied into the image. |
| `.env` has an unquoted value with spaces (`OLIST_LICENCE`) | Docker's `env_file` reads it fine (everything after `=` is the value), but quote it anyway so `source .env` in a shell also works. |
| CSVs (~120 MB) are not in git | `data/raw/` is a volume until the Kaggle key exists; with the key, the extract step downloads into the same volume. |
| The sensor hashes ~120 MB per check in local mode | Keep `OLIST_SENSOR_INTERVAL_SECONDS` at 21600 (6 h) normally; 60 only for a demo. |

## 3. Proposed file layout

```
docker/
  Dockerfile
  profiles.yml          # secret-free dbt profile, env vars only (committed)
docker-compose.yml      # committed
.dockerignore           # committed
secrets/                # must be git-ignored: add `secrets/` to .gitignore (see 7)
  gcp-sa.json           # service-account key, provided by Haoming, NEVER committed
```

## 4. Draft files

### 4.1 `.dockerignore`

Keeps secrets, data, build output and sync clutter out of the image.

```
.git
.env
secrets/
keys/
credentials/
*.key.json
*-sa.json
data/
dbt/olist/target/
dbt/olist/dbt_packages/
dbt/olist/logs/
dbt/olist/profiles.yml
orchestration/.dagster_home/
**/__pycache__/
**/* 2.*
.DS_Store
notebooks/
Courses/
docs/evidence/
```

### 4.2 `docker/profiles.yml`

The `dev` target from `dbt/olist/profiles.yml.example`, unchanged in shape. It
holds no secrets: every value comes from the environment.

```yaml
olist_analytics:
  target: dev
  outputs:
    dev:
      type: bigquery
      method: oauth            # google.auth.default(): uses GOOGLE_APPLICATION_CREDENTIALS
      project: "{{ env_var('GCP_PROJECT_ID') }}"
      dataset: "{{ env_var('DBT_DEV_DATASET') }}"
      location: "{{ env_var('GCP_LOCATION', 'US') }}"
      threads: 4
      timeout_seconds: 600
      priority: interactive
```

### 4.3 `docker/Dockerfile`

```dockerfile
# Python 3.11: dbt does not support 3.14, and requirements.txt is pinned for 3.11.
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    APP_HOME=/app \
    DAGSTER_HOME=/dagster_home \
    DBT_PROFILES_DIR=/app/docker \
    LOCAL_RAW_DIR=data/raw

# git: dbt deps can fetch git packages. curl: container healthcheck.
RUN apt-get update \
 && apt-get install -y --no-install-recommends git curl \
 && rm -rf /var/lib/apt/lists/*

# Non-root user that owns the writable app folder.
RUN useradd --create-home --uid 1000 pipeline
WORKDIR /app

# Dependencies first, so code edits don't reinstall them.
COPY requirements.txt .
RUN pip install -r requirements.txt

# Code. .dockerignore keeps out .env, data, secrets and build output.
COPY --chown=pipeline:pipeline . .

USER pipeline

# Bake dbt packages and a parsed manifest into the image. Placeholder env vars
# are enough: deps and parse never connect to BigQuery.
RUN cd dbt/olist \
 && GCP_PROJECT_ID=build-placeholder DBT_DEV_DATASET=build dbt deps \
 && GCP_PROJECT_ID=build-placeholder DBT_DEV_DATASET=build dbt parse --target dev

EXPOSE 3000
HEALTHCHECK --interval=30s --timeout=5s --start-period=120s \
  CMD curl -fsS http://localhost:3000/server_info || exit 1

CMD ["dagster", "dev", "-f", "orchestration/definitions.py", "-h", "0.0.0.0", "-p", "3000"]
```

Notes:
- `/app` stays writable by `pipeline`, so the manifest and Gate 1 files can be
  rewritten during runs. Those writes live in the container layer and vanish
  when the container is recreated, which is fine: they are regenerated on every
  run, and the evidence that matters is in Dagster's run history and BigQuery.
- `dbt parse` at build time also proves the image is consistent; the build fails
  early if packages are broken.
- *As built:* `dagster dev` hung at start-up inside the container, so the
  image runs `dagster-webserver` and `dagster-daemon` directly (the production
  commands) under `docker/run-dagster.sh`, still in one container with SQLite
  storage, which is not a production deployment (see section 8).

### 4.4 `docker-compose.yml`

```yaml
services:
  dagster:
    build:
      context: .
      dockerfile: docker/Dockerfile
    image: olist-pipeline:local
    container_name: olist-dagster
    ports:
      - "3000:3000"
    env_file:
      - .env                       # config + Kaggle key; read at runtime, never baked in
    environment:
      # Overrides that must hold inside the container whatever .env says.
      DAGSTER_HOME: /dagster_home
      DBT_PROFILES_DIR: /app/docker
      LOCAL_RAW_DIR: data/raw
      GOOGLE_APPLICATION_CREDENTIALS: /secrets/gcp-sa.json
      OLIST_SENSOR_INTERVAL_SECONDS: ${OLIST_SENSOR_INTERVAL_SECONDS:-21600}
    volumes:
      - ${OLIST_RAW_DIR:-./data/raw}:/app/data/raw          # CSVs (in/out of extract)
      - ${OLIST_DAGSTER_HOME:-./.docker/dagster_home}:/dagster_home   # runs, logs, sensor cursor
      - ${GCP_SA_KEY_FILE:-./secrets/gcp-sa.json}:/secrets/gcp-sa.json:ro
    restart: unless-stopped
```

Volume notes:
- **`data/raw`**: read in local mode; written by the extract step once a Kaggle
  key is set. Read-write for that reason.
- **`dagster_home`**: holds run history, compute logs and the sensor cursor.
  Deleting it is the way to make the sensor treat the current data as new.
- **Host paths outside iCloud.** If the repo stays in iCloud Drive, set
  `OLIST_RAW_DIR` and `OLIST_DAGSTER_HOME` (in a shell, or in a compose `.env`)
  to folders outside it, for example `~/olist-docker/raw` and
  `~/olist-docker/dagster_home`. Dagster writes to its home constantly, which
  is exactly what produced the iCloud conflict copies.
- The container runs as uid 1000. On macOS Docker Desktop handles bind-mount
  ownership; on Linux, `chown 1000` the two host folders first.

## 5. Build and run

One-time setup on the host:

```bash
git checkout main && git pull
mkdir -p secrets ~/olist-docker/dagster_home
cp /path/to/your/service-account.json secrets/gcp-sa.json
```

Point the volumes outside iCloud and reuse the existing CSVs:

```bash
export OLIST_RAW_DIR="$PWD/data/raw"
```

```bash
export OLIST_DAGSTER_HOME="$HOME/olist-docker/dagster_home"
```

Build:

```bash
docker compose build
```

Run (normal 6-hour sensor interval):

```bash
docker compose up -d
```

Open http://localhost:3000. Stop with:

```bash
docker compose down
```

## 6. Verifying the sensor inside the container

Same test as the local runs, in the container:

1. Start with an empty Dagster home and a short interval:

   ```bash
   rm -rf "$HOME/olist-docker/dagster_home" && mkdir -p "$HOME/olist-docker/dagster_home"
   ```

   ```bash
   OLIST_SENSOR_INTERVAL_SECONDS=60 docker compose up -d
   ```

2. Watch the daemon log for the first two ticks:

   ```bash
   docker compose logs -f dagster | grep -E "olist_new_data_sensor"
   ```

   Expected:
   - Tick 1: `source version local-…, cursor None`, then `Launching run …`.
   - Tick 2 (about 60 s later): `skipped: no new data (source version local-… already processed)`.

3. Wait for the run to finish (about 9-11 minutes in the local tests), then
   confirm it is green and dbt matches the last result:

   ```bash
   docker compose exec dagster sh -c 'ls -td dbt/olist/target/olist_dbt_assets-*/ | head -1'
   ```

   Read `run_results.json` in that folder: expect `pass` 172 + `success` 22
   (PASS=194), `warn` 5, no `error`.

4. Screenshots for the deck evidence: the sensor page (tick list) and the run
   page in the UI at http://localhost:3000, saved to
   `~/module-2-backups/screenshots/` with a `docker_` prefix.

5. Restart test: `docker compose restart`, wait one tick, and confirm it still
   says "no new data". This proves the cursor survives in the volume.

6. Put the interval back:

   ```bash
   docker compose up -d
   ```

## 7. What Haoming needs to provide

- **A GCP service-account key** (JSON) for the project in `GCP_PROJECT_ID`,
  saved as `secrets/gcp-sa.json` on the host. It needs:
  - BigQuery Job User on the project,
  - BigQuery Data Editor on `olist_raw` and the dbt datasets (`DBT_DEV_DATASET`
    and its `_staging` / `_marts` siblings),
  - Storage Object Admin on the `GCS_RAW_BUCKET` bucket (the loader reads
    existing objects and writes `olist/extract/<date>/<version>/`, which BigQuery
    loads from; `olist/raw/v1/` is no longer written).
  - Whoever owns the project creates the key; it must never be committed or
    pasted into chat.
- **A `.gitignore` entry for `secrets/`.** The current `.gitignore` covers
  `*-sa.json`, `keys/` and `credentials/` but not a `secrets/` folder. Add
  `secrets/` to `.gitignore` in the same change as the compose file.
- **`.env`** on the host (already exists). Quote the licence line:
  `OLIST_LICENCE="CC BY-NC-SA 4.0"`. Add `KAGGLE_USERNAME` / `KAGGLE_KEY` when
  the key arrives; no other change is needed for the container to use Kaggle.
- **Docker Desktop** (or another Docker engine) on the machine that runs it.
- **The CSVs** in `data/raw/` (already on the Mac) until the Kaggle key is set.

## 8. Open decisions

1. **Confirm the three assumed choices** in section 1 (single `dagster dev`
   container, GCS as landing zone, host volumes for CSVs and Dagster home).
2. **Where the container runs.** Only on the Mac for the demo, or also on a
   teammate's machine or a VM? A VM changes the volume and key handling (and
   `dagster dev` should then not be exposed beyond localhost).
3. **Which dbt dataset the container writes to.** The `dev` target writes to
   `DBT_DEV_DATASET` (a personal sandbox). A shared container may need its own
   dataset (for example `dbt_docker`) so it never overwrites anyone's dev work.
4. **Sensor on or off by default in the container.** It is RUNNING by default in
   code, so the first `docker compose up` on a machine with an empty Dagster
   home starts a full load into BigQuery. Fine for the demo; for a shared machine
   you may want it off until someone switches it on.
5. **Commit the Dockerfile and compose files**, or keep them as drafts in this
   document until after the deck deadline.
6. **Service-account owner.** Who creates the key and which project it belongs
   to, given the course's shared GCP project.
7. **Later, not now:** a production layout (separate webserver, daemon and
   Postgres for Dagster's storage) and building the image in CI.

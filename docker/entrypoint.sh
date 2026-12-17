#!/bin/sh
# Container entrypoint: check the mounts, fix their ownership, drop root.
set -eu

PIPELINE_UID=1000
PIPELINE_GID=1000

# Make the mounted state folders writable by the pipeline user. A Linux host
# creates a missing bind-mount folder as root; macOS and Windows do not care.
for dir in "$DAGSTER_HOME" /app/data/raw; do
    mkdir -p "$dir"
    if [ "$(stat -c %u "$dir")" != "$PIPELINE_UID" ]; then
        chown "$PIPELINE_UID:$PIPELINE_GID" "$dir" 2>/dev/null || \
            echo "WARNING: could not chown $dir; if runs fail to write there, run: sudo chown -R 1000:1000 <host folder>" >&2
    fi
done

# Google credentials. Without them the UI still starts, but every run fails at
# the GCS upload, so say so loudly instead of letting the run explain it later.
if [ -n "${GOOGLE_APPLICATION_CREDENTIALS:-}" ] && [ ! -f "$GOOGLE_APPLICATION_CREDENTIALS" ]; then
    echo "WARNING: GOOGLE_APPLICATION_CREDENTIALS=$GOOGLE_APPLICATION_CREDENTIALS is not a file." >&2
    echo "         Put the service-account key at ./secrets/gcp-sa.json (see README, Docker quick start)." >&2
    echo "         The UI will start, but pipeline runs cannot reach BigQuery or GCS." >&2
fi

csv_count=$(find /app/data/raw -maxdepth 1 -name '*.csv' | wc -l)
if [ -n "${KAGGLE_API_TOKEN:-}" ] || { [ -n "${KAGGLE_USERNAME:-}" ] && [ -n "${KAGGLE_KEY:-}" ]; }; then
    kaggle_key=yes
else
    kaggle_key=no
fi
case "${SOURCE_MODE:-auto}" in
    local)
        echo "SOURCE_MODE=local: using the $csv_count CSVs in ./data/raw (offline development, not production)." >&2 ;;
    gcs)
        echo "SOURCE_MODE=gcs: runs replay ${GCS_SOURCE_COPY:-the newest versioned copy} from gs://${GCS_RAW_BUCKET:-<GCS_RAW_BUCKET>}." >&2 ;;
    *)
        if [ "$kaggle_key" = no ]; then
            echo "WARNING: no Kaggle key, so the sensor and extract step will fail with a config error." >&2
            echo "         Set KAGGLE_API_TOKEN in .env (or SOURCE_MODE=gcs to replay a copy in Cloud Storage)." >&2
        fi ;;
esac

# setpriv changes the user but not HOME; tools that write to ~ (Dagster's
# telemetry id, dbt) would otherwise try /root and fail.
export HOME=/home/pipeline

# Dagster instance settings. Only written if absent, so a teammate's own
# dagster.yaml in docker-data/dagster_home is kept. Telemetry is off so the
# container makes no calls home (which can also stall on restricted networks).
if [ ! -f "$DAGSTER_HOME/dagster.yaml" ]; then
    printf 'telemetry:\n  enabled: false\n' > "$DAGSTER_HOME/dagster.yaml"
    chown "$PIPELINE_UID:$PIPELINE_GID" "$DAGSTER_HOME/dagster.yaml" 2>/dev/null || true
fi

# Parse the dbt project once, with the real settings, so the manifest Dagster
# loads names the real GCP project. Packages are already in the image, so
# this needs no network. (OLIST_SKIP_DBT_PREPARE stops every Dagster process
# from re-running dbt deps + parse; see orchestration/definitions.py.)
echo "Parsing the dbt project..."
if ! (cd /app/dbt/olist && setpriv --reuid="$PIPELINE_UID" --regid="$PIPELINE_GID" --init-groups \
        dbt parse --quiet --target "${DBT_TARGET:-dev}"); then
    echo "ERROR: dbt parse failed. Check GCP_PROJECT_ID and DBT_DEV_DATASET in .env." >&2
    exit 1
fi

exec setpriv --reuid="$PIPELINE_UID" --regid="$PIPELINE_GID" --init-groups "$@"

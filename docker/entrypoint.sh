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
if [ "$csv_count" -lt 9 ] && { [ -z "${KAGGLE_USERNAME:-}" ] || [ -z "${KAGGLE_KEY:-}" ]; }; then
    echo "WARNING: found $csv_count of 9 Olist CSVs in ./data/raw and no Kaggle key." >&2
    echo "         Copy the Kaggle export into ./data/raw, or set KAGGLE_USERNAME and KAGGLE_KEY in .env." >&2
fi

exec setpriv --reuid="$PIPELINE_UID" --regid="$PIPELINE_GID" --init-groups "$@"

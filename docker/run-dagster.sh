#!/bin/sh
# Run the Dagster UI and the daemon (which ticks the sensor and launches runs)
# as two processes. `dagster dev` is for laptops and hung at start-up inside
# the container, so the image runs the two production commands instead.
# If either process stops, stop the other and exit non-zero, so Docker's
# restart policy brings the container back.
set -eu

DEFS="-f orchestration/definitions.py -d /app"

dagster-daemon run $DEFS &
daemon_pid=$!
dagster-webserver $DEFS -h 0.0.0.0 -p "${DAGSTER_PORT:-3000}" &
web_pid=$!

stop() {
    kill -TERM "$daemon_pid" "$web_pid" 2>/dev/null || true
    wait "$daemon_pid" 2>/dev/null || true
    wait "$web_pid" 2>/dev/null || true
}
trap 'stop; exit 0' TERM INT

while kill -0 "$daemon_pid" 2>/dev/null && kill -0 "$web_pid" 2>/dev/null; do
    sleep 5
done
echo "A Dagster process stopped; shutting down so the container restarts." >&2
stop
exit 1

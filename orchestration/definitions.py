"""Dagster orchestration for the Olist customer value and instalments pipeline.

Why an orchestrator at all, when a Makefile already runs the steps: a Makefile
runs commands in order and stops on the first non-zero exit. An orchestrator
models the DATA, records what was materialised and when, retries only the steps
that are safe to retry, and -- the part that matters here -- refuses to build
downstream assets when an upstream quality gate fails. A cron job that runs
everything regardless of failure is scheduling, not orchestration.

The asset graph:

    olist_source_extract         Kaggle API download + a versioned copy in GCS
            |                    (SOURCE_MODE=gcs replays a copy instead)
    olist_source_manifest        checksums and row counts of the local CSVs
            |
    raw_file_quality_gate        GREAT EXPECTATIONS -- blocks everything below
            |
    olist_raw_tables             GCS upload + BigQuery load + reconciliation
            |
    dbt assets (via dagster-dbt) stg_* -> int_* -> dim_*/fct_*/agg_*
                                 each dbt test is an asset check

What starts a run:
    olist_new_data_sensor        checks the source version (Kaggle version
                                 number, or the CSV checksums) against its
                                 cursor; a new version starts the full job,
                                 the same version is skipped with "no new data"
    olist_daily_refresh          02:00 schedule, kept but STOPPED by default

Run locally:
    export DAGSTER_HOME=$PWD/orchestration/.dagster_home
    dagster dev -f orchestration/definitions.py
"""

# NOTE: deliberately no `from __future__ import annotations` here. Dagster
# resolves the `context` parameter's type hint at decoration time, and
# stringified annotations make AssetExecutionContext unresolvable.

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any, Mapping, Optional

from dagster import (
    AssetExecutionContext,
    AssetSpec,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Definitions,
    Failure,
    MetadataValue,
    RetryPolicy,
    ScheduleDefinition,
    SensorEvaluationContext,
    define_asset_job,
    asset,
    sensor,
)
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "ingestion"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import extract_olist  # noqa: E402
from sensor_logic import VERSION_TAG, new_data_decision  # noqa: E402
DBT_PROJECT_DIR = REPO_ROOT / "dbt" / "olist"

# profiles.yml deliberately does NOT live inside dbt_project/ -- it is
# git-ignored precisely so nobody's personal dev dataset name gets committed,
# and it lives at ~/.dbt/profiles.yml instead (see Step E of the Runbook).
# DbtProject.prepare_if_dev() below runs eagerly at import time and builds its
# own internal DbtCliResource to do so; that internal resource does NOT fall
# back to DBT_PROFILES_DIR or ~/.dbt the way the `dbt` CLI does -- if
# profiles_dir is not passed to DbtProject itself, it defaults to project_dir
# and the import fails with a pydantic ValidationError before a single asset
# is even defined ("dbt_project does not contain a profiles.yml file").
# Passing it here, once, is what the later `resources={"dbt": ...}` block
# further down also reads from -- both must agree.
DBT_PROFILES_DIR = os.environ.get("DBT_PROFILES_DIR", str(Path.home() / ".dbt"))

dbt_project = DbtProject(
    project_dir=DBT_PROJECT_DIR,
    profiles_dir=DBT_PROFILES_DIR,
    target=os.environ.get("DBT_TARGET", "dev"),
)

# Under `dagster dev`, prepare_if_dev() runs `dbt deps` AND `dbt parse` in
# EVERY process that imports this file: the code server and each run step.
# `dbt deps` re-downloads the packages every time, which on a slow network
# makes the code server miss its 180 s start-up limit, and when several step
# processes reinstall dbt_packages/ at once inside a synced folder (iCloud)
# the sync client leaves conflict copies ("foo 2.sql") that break dbt.
# The container image installs the packages at build time and parses once at
# start-up, so it sets OLIST_SKIP_DBT_PREPARE=1 to skip this step.
if os.environ.get("OLIST_SKIP_DBT_PREPARE", "").lower() in ("1", "true", "yes"):
    if not dbt_project.manifest_path.exists():
        raise FileNotFoundError(
            f"OLIST_SKIP_DBT_PREPARE is set but {dbt_project.manifest_path} does not "
            "exist. Run `dbt deps` and `dbt parse` in dbt/olist first, or unset it."
        )
else:
    dbt_project.prepare_if_dev()


def _run(context: AssetExecutionContext, args: list[str]) -> subprocess.CompletedProcess:
    """Run a pipeline step and stream its output into the Dagster run log."""
    context.log.info("$ %s", " ".join(args))
    result = subprocess.run(
        args, cwd=REPO_ROOT, capture_output=True, text=True, check=False
    )
    for line in (result.stdout or "").splitlines():
        context.log.info(line)
    for line in (result.stderr or "").splitlines():
        context.log.warning(line)
    return result


# --------------------------------------------------------------------------- #
# 0. Extract
# --------------------------------------------------------------------------- #
@asset(
    group_name="ingestion",
    description=(
        "Fetches the Olist export into data/raw/: downloaded with the Kaggle "
        "API (a Kaggle key is required; without one it fails with a config "
        "error). SOURCE_MODE=gcs replays a copy already in Cloud Storage and "
        "SOURCE_MODE=local uses the CSVs in data/raw/, both opt-in. The files go to gs://<GCS_RAW_BUCKET>/<GCS_EXTRACT_PREFIX>/"
        "<date>/<version>/, the one copy BigQuery loads from, so every "
        "processed version can be traced to its exact files."
    ),
    compute_kind="kaggle",
    # A download or upload can fail on a network blip, and both overwrite
    # files with the same content when repeated, so retrying is safe.
    retry_policy=RetryPolicy(max_retries=2, delay=30),
)
def olist_source_extract(context: AssetExecutionContext) -> None:
    result = extract_olist.extract(upload=True)
    requested = context.run.tags.get(VERSION_TAG)
    if requested and requested != result.version:
        # The source moved on between the sensor tick and this run. The run
        # processes what it actually extracted; the next tick will see the
        # newer version and skip, so say so plainly in the log.
        context.log.warning(
            "Sensor requested %s but extracted %s.", requested, result.version
        )
    context.log.info("Extracted %s from %s", result.version, result.source)
    context.add_output_metadata(
        {
            "source_version": result.version,
            "source": result.source,
            "raw_dir": str(result.raw_dir.relative_to(REPO_ROOT)),
            "dated_gcs_copy": result.gcs_uri or "skipped (GCS not configured)",
            "files": MetadataValue.json(result.files),
        }
    )


# --------------------------------------------------------------------------- #
# 1. Source manifest
# --------------------------------------------------------------------------- #
@asset(
    deps=[olist_source_extract],
    group_name="ingestion",
    description=(
        "Checksums, byte sizes and true CSV record counts for the nine Olist "
        "source files. This is the reference every later reconciliation "
        "compares against."
    ),
    compute_kind="python",
)
def olist_source_manifest(context: AssetExecutionContext) -> None:
    result = _run(context, [sys.executable, "ingestion/load_olist.py", "--manifest-only"])
    if result.returncode != 0:
        raise Failure("Manifest generation failed. Are the CSVs in data/raw/?")

    manifest = json.loads((REPO_ROOT / "ingestion" / "manifest.json").read_text())
    rows = {f["table"]: f["rows"] for f in manifest["files"]}
    context.add_output_metadata(
        {
            "batch_id": manifest["batch_id"],
            "files": len(manifest["files"]),
            "total_rows": MetadataValue.int(sum(rows.values())),
            "row_counts": MetadataValue.json(rows),
            "snapshot_date": manifest.get("snapshot_date", ""),
        }
    )


# --------------------------------------------------------------------------- #
# 2. Quality Gate 1 -- the one that makes this orchestration rather than cron
# --------------------------------------------------------------------------- #
@asset(
    deps=[olist_source_manifest],
    group_name="quality",
    description=(
        "QUALITY GATE 1. Validates the CSV files with Great Expectations BEFORE "
        "they reach BigQuery: column set, row count against the manifest, "
        "non-null keys, money ranges and categorical domains. Raising here "
        "stops every downstream asset, so a bad export cannot reach the "
        "warehouse at all -- which is something dbt tests structurally cannot "
        "do, because they only run on data that has already been loaded."
    ),
    compute_kind="great_expectations",
)
def raw_file_quality_gate(context: AssetExecutionContext) -> None:
    result = _run(context, [sys.executable, "quality/run_raw_gate.py"])
    if result.returncode != 0:
        raise Failure(
            description=(
                "Raw file validation FAILED. The BigQuery load and every "
                "downstream model have been blocked deliberately. Inspect the "
                "logged expectation failures, fix the source data, and rerun."
            ),
            metadata={"stdout": MetadataValue.md(f"```\n{result.stdout[-4000:]}\n```")},
        )
    context.add_output_metadata({"gate": "PASS", "blocks_downstream_on_failure": True})


# --------------------------------------------------------------------------- #
# 3. Load
# --------------------------------------------------------------------------- #
@asset(
    deps=[raw_file_quality_gate],
    group_name="ingestion",
    description=(
        "Loads the run's dated copy in GCS (checked against the manifest's "
        "sha256s) into the olist_raw BigQuery dataset with explicit schemas, "
        "with no second upload, then reconciles "
        "BigQuery row counts against the manifest. Uses WRITE_TRUNCATE, so it "
        "is idempotent and safe to retry."
    ),
    compute_kind="bigquery",
    # Retried because the load is genuinely idempotent: a transient GCS or
    # BigQuery error should not fail the run. Transformation steps below are
    # NOT retried, because a failing model is a code defect and repeating it
    # just hides the signal.
    retry_policy=RetryPolicy(max_retries=2, delay=30),
)
def olist_raw_tables(context: AssetExecutionContext) -> None:
    result = _run(context, [sys.executable, "ingestion/load_olist.py"])
    if result.returncode != 0:
        raise Failure("BigQuery load or row-count reconciliation failed.")
    context.add_output_metadata(
        {"reconciliation": "PASS", "stdout": MetadataValue.md(f"```\n{result.stdout[-4000:]}\n```")}
    )


# --------------------------------------------------------------------------- #
# 4. dbt -- every model an asset, every dbt test an asset check
# --------------------------------------------------------------------------- #
class OlistDbtTranslator(DagsterDbtTranslator):
    """Wire dbt's raw sources to the load asset, so the gate really gates dbt.

    By default dagster-dbt gives every dbt source its own external asset key
    (["olist_raw", "orders"], ...), which nothing in this file produces. The
    staging models then depend only on those keys, NOT on olist_raw_tables,
    and Dagster starts `dbt build` in parallel with the manifest step --
    before Quality Gate 1 has even run. Adding olist_raw_tables as an extra
    dependency of every dbt node that reads an olist_raw source makes the
    chain explicit:
        manifest -> gate -> load -> dbt
    so a failed gate skips the load AND every dbt model. (Mapping the sources
    themselves onto olist_raw_tables is not an option: dagster-dbt rejects
    several dbt resources sharing one asset key.)
    """

    def get_asset_spec(
        self,
        manifest: Mapping[str, Any],
        unique_id: str,
        project: Optional[DbtProject],
    ) -> AssetSpec:
        spec = super().get_asset_spec(manifest, unique_id, project)
        node = manifest.get("nodes", {}).get(unique_id, {})
        upstream = node.get("depends_on", {}).get("nodes", [])
        if any(u.startswith("source.olist.olist_raw.") for u in upstream):
            spec = spec.merge_attributes(deps=[olist_raw_tables.key])
        return spec


@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=OlistDbtTranslator(),
)
def olist_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    """staging -> intermediate -> marts, with every dbt test as an asset check."""
    # `build` rather than `run`: it interleaves tests with models in dependency
    # order, so a failing test stops its own downstream models rather than
    # being discovered after everything has already been published.
    yield from dbt.cli(["build"], context=context).stream()


# --------------------------------------------------------------------------- #
# Jobs and schedules
# --------------------------------------------------------------------------- #
full_pipeline_job = define_asset_job(
    name="olist_full_pipeline",
    description=(
        "Extract -> manifest -> quality gate -> load -> dbt build. The whole pipeline."
    ),
    selection="*",
)

daily_schedule = ScheduleDefinition(
    name="olist_daily_refresh",
    job=full_pipeline_job,
    # 02:00 local. The source is a static export, so this schedule exists to
    # prove the pipeline reruns cleanly and to catch drift, not because new
    # data arrives overnight. That is stated plainly rather than implied.
    cron_schedule="0 2 * * *",
    execution_timezone="Asia/Singapore",
    # Off by default: the sensor below is what starts runs now. The schedule
    # stays defined (and can be switched on in the UI) so a fixed nightly
    # rerun is one click away.
    default_status=DefaultScheduleStatus.STOPPED,
)

# How often the sensor checks. Six hours by default: Kaggle versions of this
# dataset change rarely, and each check in SOURCE_MODE=local hashes ~120 MB of CSVs.
# Set OLIST_SENSOR_INTERVAL_SECONDS lower to watch it tick during a demo.
SENSOR_INTERVAL_SECONDS = int(os.environ.get("OLIST_SENSOR_INTERVAL_SECONDS", 6 * 60 * 60))


@sensor(
    name="olist_new_data_sensor",
    job=full_pipeline_job,
    minimum_interval_seconds=SENSOR_INTERVAL_SECONDS,
    default_status=DefaultSensorStatus.RUNNING,
    description=(
        "Starts olist_full_pipeline when the source version changes: the Kaggle "
        "dataset version (a Kaggle key is required; without one the tick fails "
        "with a config error). With SOURCE_MODE=gcs or local it is a fingerprint "
        "of that copy's or those CSVs' sha256 checksums. The version is the run_key and the "
        "cursor, so one version is processed once."
    ),
)
def olist_new_data_sensor(context: SensorEvaluationContext):
    version = extract_olist.current_version()
    context.log.info("source version %s, cursor %s", version, context.cursor)
    return new_data_decision(context.cursor, version)

defs = Definitions(
    assets=[
        olist_source_extract,
        olist_source_manifest,
        raw_file_quality_gate,
        olist_raw_tables,
        olist_dbt_assets,
    ],
    jobs=[full_pipeline_job],
    schedules=[daily_schedule],
    sensors=[olist_new_data_sensor],
    resources={
        "dbt": DbtCliResource(
            project_dir=dbt_project,
            # Same DBT_PROFILES_DIR resolved once at the top of this file, so
            # the eager prepare_if_dev() call above and this resource can never
            # disagree about where profiles.yml lives.
            profiles_dir=DBT_PROFILES_DIR,
            target=os.environ.get("DBT_TARGET", "dev"),
        )
    },
)

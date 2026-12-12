# Orchestration (Dagster)

`definitions.py` runs the whole pipeline as one Dagster asset graph, with
dagster-dbt turning every dbt test into an asset check.

```
olist_source_manifest     checksums and row counts of the local CSVs
        |
raw_file_quality_gate     QUALITY GATE 1 (Great Expectations); a failure stops everything below
        |
olist_raw_tables          GCS upload, BigQuery load, row-count reconciliation
        |
dbt assets                stg_* -> int_* -> dim_* / fct_* / agg_*  (QUALITY GATE 2: dbt build)
```

- **Job:** `olist_full_pipeline` materialises every asset in order.
- **Schedule:** `olist_daily_refresh` runs it at 02:00 Asia/Singapore. Olist is a
  static export, so the schedule exists to prove the pipeline reruns cleanly and
  to catch drift, not because new data arrives overnight.
- **Failure:** if Gate 1 fails, the asset raises a Dagster `Failure` and the load
  and every dbt model are skipped.
- **Retries:** `olist_raw_tables` retries twice, 30 seconds apart, because a
  network error is worth another try and the load replaces each table
  (WRITE_TRUNCATE), so repeating it is safe. dbt is not retried: a failing model
  or test is a code or data defect that a rerun will not fix.

## Run locally

From the repo root, with the project's Python environment active:

```bash
export DAGSTER_HOME=$PWD/orchestration/.dagster_home
dagster dev -f orchestration/definitions.py
```

Then open the Dagster UI, select `olist_full_pipeline` and materialise all.

Without Dagster, `make all` runs the same steps in order (gate, ingest, build,
unit tests), and `make evidence` copies the test artifacts into `docs/evidence/`.

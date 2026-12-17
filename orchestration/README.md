# Orchestration (Dagster)

`definitions.py` runs the whole pipeline as one Dagster asset graph, with
dagster-dbt turning every dbt test into an asset check.

```
olist_source_extract      Kaggle API download, else the last GCS copy (SOURCE_MODE=local: CSVs, dev only)
        |
olist_source_manifest     checksums and row counts of the local CSVs
        |
raw_file_quality_gate     QUALITY GATE 1 (Great Expectations); a failure stops everything below
        |
olist_raw_tables          GCS upload, BigQuery load, row-count reconciliation
        |
dbt assets                stg_* -> int_* -> dim_* / fct_* / agg_*  (QUALITY GATE 2: dbt build)
```

- **Job:** `olist_full_pipeline` materialises every asset in order.
- **Sensor:** `olist_new_data_sensor` (on by default) checks the source version
  every `OLIST_SENSOR_INTERVAL_SECONDS` (default 6 hours). With a Kaggle key
  (`KAGGLE_API_TOKEN`, or `KAGGLE_USERNAME` + `KAGGLE_KEY`) set, the version is the Kaggle dataset version (`kaggle-v2`);
  without them it is a fingerprint of the sha256 checksums in the newest
  versioned copy's `_extract.json` in Cloud Storage (`local-1129b4e27ab2`),
  read without downloading the files, so it matches what the extract then
  downloads. With neither a key nor a bucket the sensor errors; only
  `SOURCE_MODE=local` (offline development) fingerprints the CSVs in
  `data/raw/` instead. A version the
  cursor has not seen starts `olist_full_pipeline` with `run_key` set to the
  version; the same version is skipped with "no new data".
- **Schedule:** `olist_daily_refresh` runs it at 02:00 Asia/Singapore. It is
  defined but **stopped by default**, since the sensor now starts runs; switch
  it on in the UI for a fixed nightly rerun. Olist is a static export, so the
  schedule exists to prove the pipeline reruns cleanly and to catch drift, not
  because new data arrives overnight.
- **Extract:** `olist_source_extract` downloads the dataset with the Kaggle API
  when a key is set and copies it to
  `gs://<GCS_RAW_BUCKET>/<GCS_EXTRACT_PREFIX>/<YYYY-MM-DD>/<version>/`
  with an `_extract.json` naming the version and each file's sha256. A file
  already there is skipped only if its sha256 matches. This versioned copy is
  the only copy in Cloud Storage; `data/raw/_extract.json` records where it is.
  With no Kaggle key it falls back, with a logged warning, to the newest
  complete versioned copy: it downloads the nine files (unless `data/raw/`
  already matches), rejects any whose sha256 does not match, and makes no new
  copy. CSVs in `data/raw/` are used on their own only with `SOURCE_MODE=local`.
- **Load:** `olist_raw_tables` loads BigQuery straight from that dated copy, so
  `_source_uri` in every raw table points at the exact versioned files. It
  first checks that the copy's sha256s match the manifest, so BigQuery never
  loads bytes Gate 1 did not validate; if none matches (for example
  `make ingest` with no extract), it makes the copy itself. Nothing is written
  to the old `olist/raw/v1/` landing folder any more.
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

Then open the Dagster UI, select `olist_full_pipeline` and materialise all, or
let the sensor start it. To watch the sensor tick during a demo:

```bash
export OLIST_SENSOR_INTERVAL_SECONDS=60
```

If `profiles.yml` lives in `dbt/olist/` rather than `~/.dbt/`, also
`export DBT_PROFILES_DIR=$PWD/dbt/olist`.

**Do not run Dagster from a folder synced by iCloud Drive (or a similar sync
client).** Every Dagster step re-parses the dbt project, and the sync client
creates conflict copies such as `dbt_packages/dbt_utils/.../foo 2.sql`, which
dbt then rejects as duplicate macros. Use a clone outside the synced folder.

Without Dagster, `make all` runs the same steps in order (gate, ingest, build,
unit tests), and `make evidence` copies the test artifacts into `docs/evidence/`.

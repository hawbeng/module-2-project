# Ingestion

Two Python scripts load the 9 Olist CSVs into BigQuery dataset `olist_raw`.

- `extract_olist.py` downloads the dataset with the Kaggle API and keeps one
  versioned copy in Cloud Storage
  (`gs://<GCS_RAW_BUCKET>/<GCS_EXTRACT_PREFIX>/<YYYY-MM-DD>/<version>/`).
  `SOURCE_MODE=gcs` replays a copy already there; `SOURCE_MODE=local` uses the
  CSVs in `data/raw/` for offline development.
- `load_olist.py` writes the manifest (sha256, bytes, rows), loads each table
  from that copy with the explicit schema in `schemas/`, adds `_batch_id`,
  `_loaded_at` and `_source_uri`, and reconciles row counts against the
  manifest. Every load uses WRITE_TRUNCATE, so a rerun gives the same tables.

Quality Gate 1 (`quality/run_raw_gate.py`) runs on the CSVs before the load.
Dagster runs all three steps in order; `make ingest` runs them by hand.

# Olist customer value and instalments: technical report

**Module 2 group project · NTU PaCE SCTP DSAI, Big Data Engineering Essentials**
**Authors: Group 2**
**Version 1.0 · 19 December 2026 · Code: `hawbeng/module-2-project`, tag `v1.0-presentation` (main at `09ed0c0`)**

| Role | Owner |
|---|---|
| Ingestion and platform | Lawz |
| Data modelling and products | Hyung |
| Quality, orchestration and risks | Haoming |
| Analysis and findings | Alan |
| Storytelling and report | John |

---

## 1. Executive summary

About 97% of Olist's customers buy once and never return. We built a tested, re-runnable ELT pipeline on Google Cloud that turns the public Olist dataset into a star schema in BigQuery, and used it to answer who the valuable customers are, why so few come back, and whether instalment payments help (themes B and D of the brief).

Across the analysis window (September 2016 to October 2018) the business took **98,207 orders worth R$ 13.49M** in item revenue (freight excluded). Only **3.04% of 94,990 customers** ever bought twice.

### Three insights

1. **Value comes from one large first order, not from loyal regulars.** The top 10% of customers hold 41.1% of revenue on 1.11 orders each. Their average first order is R$ 559, against R$ 91 for everyone else.
2. **Late delivery hurts reviews, not retention.** A late first delivery halves the review score (2.27 against 4.29 on time) but barely moves the repeat rate (2.64% against 3.12%). Delivery speed is the wrong lever for retention.
3. **Instalments go with bigger baskets and slightly higher return rates.** Card orders paid in 7 or more instalments average R$ 302 against R$ 83 for a single payment (about 3.7×), with 1.23 items against 1.10. Customers whose first order used 7+ instalments repeat at 4.12% against 2.53%, and instalment users repeat more in 4 of 5 first-order price bands. This is association, not cause.

### Three actions

1. **A 30-day second-purchase programme.** The median gap to a second order is 28 days, so the nudge should land inside the first month.
2. **A personal win-back offer for "At risk, high value" customers.** They are 15.5% of people but 30.6% of revenue, so target them before any broad campaign.
3. **A randomised checkout test of longer instalment plans**, measuring order value, conversion and 90-day repeat rate, before any rollout.

### Can the numbers be trusted?

Yes. Bad data is stopped twice: **Gate 1** checks every raw file before it reaches the warehouse, and **Gate 2** (`dbt build`, 177 tests) checks every model before analysts read it. The latest full run gave **194 pass (172 tests and 22 models), 5 warnings, 0 errors**. Four reconciliation tests tie the marts back to staging on every build, revenue exact to the cent.

---

## 2. Data and methods

### 2.1 Source

- **Dataset:** Brazilian E-Commerce Public Dataset by Olist (Kaggle, CC BY-NC-SA 4.0). About 99k orders from September 2016 to October 2018 in 9 related CSV files.
- **Extraction:** pulled through the Kaggle API, which also gives the dataset version used to start runs.
- **All 9 files** are extracted, checksummed, validated and loaded. The analysis uses orders, order items, payments, reviews, customers and sellers. Geolocation is deduplicated in staging. Products and the category translation are loaded and joined directly for the top-products question (section 6.1).

### 2.2 Business questions

| # | Question | Theme | Answered in |
|---|---|---|---|
| Q1 | What are monthly revenue and order trends, and is there seasonality? | Baseline | `agg_monthly_sales`, notebook 03 §1 |
| Q2 | How do customers split into RFM segments, and how much revenue does each bring in? | B | `agg_customer_rfm`, notebook 02 §1 |
| Q3 | What share of customers buy more than once, and how long is the gap between orders? | B | `agg_customer_cohort`, notebook 02 §2 |
| Q4 | Does average order value rise with instalment count, and does it vary by payment type? | D | `agg_installment_basket`, notebook 02 §3 |
| Q5 | Are customers whose first order used instalments more likely to come back, or worth more? | B + D | `agg_customer_clv`, notebook 02 §4 |
| Q6 | Which product categories sell best? | Baseline | Notebook 03 §2, raw products joined to the category translation |

### 2.3 Definitions and methods

- **Revenue** means item price, freight excluded, everywhere.
- **Kept orders:** 98,207 of the 99,441 raw orders. The 1,234 canceled or unavailable orders are excluded from revenue.
- **Customer:** a person, keyed on `customer_unique_id` (96,096 people). Olist issues a new `customer_id` for every order, so keying on it would make every customer a one-time buyer. 94,990 people have at least one kept order.
- **Snapshot date:** recency and CLV are measured against a fixed date, 17 October 2018 (dbt var `olist_snapshot_date`), so results are reproducible.
- **Analysis window:** 1 September 2016 to 31 October 2018.
- **Segmentation:** RFM (recency, frequency, monetary) at person grain.
- **Late delivery:** an order is late when it reached the customer after the promised date. `is_late` is empty for orders not delivered. Across delivered orders the late rate is 6.77% (6,535 late).
- **Instalment analysis:** compares card customers by instalment count, holding first-order price band constant. Income, category and seller are not controlled, so results are stated as association.
- **Access:** all notebooks and the dashboard read the marts only, through one shared `warehouse.py` (pandas and SQLAlchemy). No notebook opens a CSV or queries raw tables.

### 2.4 Out of scope

Predictive CLV (too little repeat behaviour to fit a model), external enrichment (holidays, FX, census data) and real-time ingestion.

### 2.5 Limitations

- **Thin months at both ends.** September to December 2016 hold only a few hundred orders, September 2018 holds one kept order and October 2018 none. Trend charts and the notebook 03 trend card leave the partial months out.
- **Observational data.** Every finding is an association. Nothing in the data assigns customers to a treatment, so no finding proves cause.
- **Small repeat base.** Only 2,888 people bought twice, so repeat rates for small segments rest on small counts.
- **Fixed snapshot.** Recency, CLV and the "At risk" label are measured against 17 October 2018.
- **No product dimension.** Product questions (Q6) join the raw products table to the category translation in notebook 03; `dim_product` is planned (section 8).
- **Public release.** The Kaggle data is an anonymised public release, so absolute totals describe this dataset, not Olist's whole business today.

---

## 3. Architecture

```mermaid
flowchart LR
  S[Dagster sensor<br/>new Kaggle version?] --> E[Extract<br/>Kaggle API, 9 CSVs]
  E --> G[(Cloud Storage<br/>dated, versioned copy)]
  E --> M[Manifest<br/>sha256, size, rows]
  M --> Q1{Gate 1<br/>5 file checks}
  Q1 -- fail --> X1[Run stops<br/>nothing loads]
  Q1 -- pass --> L[Python loader<br/>typed schemas, WRITE_TRUNCATE]
  G --> L
  L --> R[(BigQuery<br/>olist_raw)]
  R --> D[dbt build<br/>staging, intermediate, marts]
  D --> Q2{Gate 2<br/>177 tests}
  Q2 -- error --> X2[Downstream skipped<br/>run fails]
  Q2 -- pass or warn --> K[(Marts<br/>dbt_bd_marts)]
  K --> N[Notebooks<br/>pandas + SQLAlchemy]
  K --> B[Streamlit dashboard]
```

*Figure 1. The pipeline at tag v1.0-presentation. It runs from make targets, from Dagster, or inside one container with docker-compose.*

### 3.1 Steps

1. **Sensor.** `olist_new_data_sensor` checks Kaggle for a new dataset version every 6 hours by default (`OLIST_SENSOR_INTERVAL_SECONDS`). It uses the version as the run key and keeps the last version in its cursor, so the same version never runs twice. The old 02:00 schedule (`olist_daily_refresh`) stays in code, switched off.
2. **Extract.** `ingestion/extract_olist.py` downloads the 9 CSVs and uploads one dated, versioned copy to Cloud Storage (`olist/extract/<date>/<version>/`). `SOURCE_MODE=gcs` replays a saved copy on purpose; `SOURCE_MODE=local` uses local CSVs for offline work. With no Kaggle key, the default mode stops with a clear error rather than loading stale data.
3. **Manifest.** sha256, size and row count for each file, so the file loaded is provably the file checked.
4. **Gate 1.** Five checks on the files (section 5.1). A failure prints "Load is BLOCKED" and nothing loads.
5. **Load.** `ingestion/load_olist.py` loads `olist_raw` from the stored copy (checked against the manifest checksums) with explicit schemas and `WRITE_TRUNCATE`, then reconciles BigQuery row counts with the manifest.
6. **Transform and Gate 2.** `dbt build` runs models and tests in dependency order. A test error skips everything downstream of it and fails the run.
7. **Serve.** Notebooks and the Streamlit dashboard read the marts.

### 3.2 Tool choices

| Layer | Tool | Why | Alternative considered |
|---|---|---|---|
| Extract | Kaggle API | Gives the dataset version, so a new version can start a run | Manual download |
| Landing | Cloud Storage, one dated copy per version | Cheap, durable raw zone; any version can be replayed, audited or rolled back | Load straight from local disk |
| Ingestion | Python loader | Runs Gate 1 before loading, typed schemas, manifest checksums, row-count reconciliation, idempotent reruns | Meltano tap-csv to target-bigquery (every column lands as text, no reconciliation, Gate 1 outside the load) |
| Warehouse | BigQuery | Serverless and columnar, shared by the team through IAM, partitioning and clustering | DuckDB (free and fast at this size, but a single-user file) |
| Transformation | dbt-core 1.11 + dbt-bigquery | SQL models with lineage, docs and tests in one place | Python transforms in notebooks |
| Quality | Great Expectations 1.22 gate on raw files + dbt tests, dbt_utils 1.3.3, dbt_expectations 0.10.10 | Gate 1 stops a bad file; dbt tests check logic after modelling | dbt tests alone |
| Orchestration | Dagster + dagster-dbt, sensor-driven | Data as assets; a failed gate blocks downstream assets; retries only where safe | Cron or a scheduled GitHub Action |
| Packaging | Docker or Podman | One container with the Dagster UI and daemon, so the sensor ticks; same image on amd64 and arm64 | Each teammate's own conda env |
| CI | GitHub Actions | pytest and offline `dbt parse` on every pull request and push to main; image built and started on amd64 and arm64 | Checks run by hand |
| Analysis | pandas + SQLAlchemy via `warehouse.py` | One connection definition, so notebooks and dashboard read the same data | A client per notebook |
| Presentation | Streamlit | Live filters on segments and instalments | Static charts only |

### 3.3 Orchestration and retries

Dagster asset graph: `olist_source_extract` → `olist_source_manifest` → `raw_file_quality_gate` → `olist_raw_tables` → dbt assets (every model an asset). Job: `olist_full_pipeline`. In the team's Dagster runs, 145 of the 177 dbt tests appear as Dagster asset checks; the other 32 (26 on raw sources, 6 spanning several models) have no single asset to attach to, and `dbt build` still runs all 177.

The extract and the load retry twice, 30 seconds apart (`RetryPolicy(max_retries=2, delay=30)`), because both are safe to repeat: the load truncates and reloads. dbt steps never retry, because a failing model or test is a defect to fix, not a glitch.

### 3.4 Rerunability

- **Load is idempotent.** `WRITE_TRUNCATE` empties each raw table and reloads it, so a retry or a second run gives the same tables, never duplicates.
- **One run per dataset version.** The sensor uses the Kaggle version as its run key and cursor, so a version that already ran is skipped ("already processed").
- **Any version can be replayed.** Each version keeps one dated copy in Cloud Storage; `SOURCE_MODE=gcs` reloads it after checking every file against its recorded sha256.
- **dbt models are rebuilt from raw on every run,** so there is no hidden state between runs.

### 3.5 Location and cost

- **Location:** every dataset is in the BigQuery `US` multi-region (`GCP_LOCATION=US`). The loader checks the raw dataset's location first and stops if it differs, because BigQuery cannot join across locations.
- **Storage:** one raw copy is about 120 MB of CSVs, so keeping several versions in Cloud Storage costs little. Raw geolocation (1,000,163 rows) is collapsed to 19,015 zip prefixes in staging.
- **Query cost:** `fct_orders` and `fct_order_items` are partitioned by month of purchase and clustered on the columns used in filters; `fct_payments` is clustered on payment type and order. Notebooks and the dashboard read marts only, and the dashboard caches each query for 15 minutes (`ttl=900`).
- **Run time:** a full run (extract to marts) took 8 min 48 s to 8 min 57 s in recorded runs (section 5.7).

### 3.6 Container and security

`docker compose up` runs one container with the Dagster web UI and daemon. It mounts the raw data folder and the Dagster home (runs, logs, sensor cursor) as volumes, and reads the service-account key from a read-only mount; keys are never built into the image. `.env`, `profiles.yml` and `secrets/` are gitignored. The repository is public, so CI holds no secrets and never touches BigQuery.

---

## 4. Data model

```mermaid
erDiagram
  dim_customer ||--o{ fct_orders : places
  dim_customer ||--o{ fct_order_items : buys
  dim_seller ||--o{ fct_order_items : sells
  dim_seller ||--o{ fct_orders : fulfils
  dim_date ||--o{ fct_orders : dated
  dim_date ||--o{ fct_order_items : dated
  dim_date ||--o{ fct_payments : dated
  fct_orders ||--o{ fct_order_items : order_key
  fct_orders ||--o{ fct_payments : order_key
```

*Figure 2. Star schema in `dbt_bd_marts`. `dim_product` is a planned future dimension.*

### 4.1 Layers

dbt builds **22 models** (BigQuery row counts read on 18 to 19 December):

- **Staging (7 views):** one model per source table, renamed and typed at the same grain, almost no joins. Geolocation (1,000,163 raw rows for 19,015 zip prefixes) is collapsed to one row per zip prefix.
- **Intermediate (4 views):** reusable building blocks at order grain, such as `int_order_delivery`, `int_order_payments` and `int_order_reviews` (where duplicate reviews are removed). Not shown to users.
- **Marts (11 tables):** 3 facts, 3 dimensions and 5 aggregates.

| Table | Grain | Rows |
|---|---|---|
| `fct_order_items` | one row per order item; partitioned by month, clustered on product, seller and customer | 112,650 |
| `fct_orders` | one row per order: revenue, payments, delivery milestones, review (accumulating snapshot) | 99,441 |
| `fct_payments` | one row per payment record: type and instalments | 103,886 |
| `dim_customer` | one row per person (`customer_unique_id`), SCD type 1 | 96,096 |
| `dim_seller` | one row per seller: state, region | 3,095 |
| `dim_date` | one row per day, 2016 to 2018 | 1,096 |
| `agg_monthly_sales` | per month (Q1) | 24 |
| `agg_customer_rfm` | per person (Q2) | 94,990 |
| `agg_customer_cohort` | cohort × month (Q3) | 301 |
| `agg_installment_basket` | payment type × instalments (Q4) | 37 |
| `agg_customer_clv` | per person (Q5) | 94,990 |

### 4.2 Design decisions

- **Customer keyed on the person**, not the order, or RFM breaks. Guarded by `assert_rfm_uses_person_grain`.
- **Payments in their own fact.** One order can have several payment rows (for example a voucher plus a card). Joining them to item lines would multiply revenue, so the instalment mart is built from `fct_orders`, where payments are collapsed to one row per order. Guarded by `assert_no_payment_fanout`.
- **Lateness on `fct_orders`, not items.** Lateness belongs to a shipment; averaging across item lines would over-weight multi-item orders.
- **Partitioning and clustering** on the facts keep scans, and cost, small (section 3.5).
- **Fan-out protection in tests.** Revenue in the marts must equal staging to the cent, so any join that repeats rows fails the build.

---

## 5. Data quality

### 5.1 Gate 1: five checks on the raw files, before load

1. Exact columns in the expected order, against `ingestion/schemas` (BigQuery maps CSV columns by position, so order matters).
2. Row count against the manifest and the published count.
3. Non-null keys.
4. Non-negative, plausible money values.
5. Known order statuses and payment types.

The loader then reconciles BigQuery row counts against the manifest, so a partial load is caught.

### 5.2 Gate 2: dbt build, after load

177 tests: generic tests (unique, not_null, relationships, accepted_values, accepted_range) plus **11 singular tests** aimed at Olist's known traps. The rule: a test is an **error** when the result is impossible, and a **warn** when it is a documented source quirk, reported with its row count but not blocking.

### 5.3 Test matrix: Olist traps

| Known trap | How it is caught | Severity |
|---|---|---|
| `customer_id` changes every order | `assert_rfm_uses_person_grain` | error |
| Payment rows multiply revenue | `assert_no_payment_fanout` | error |
| Revenue drifts between layers | `assert_revenue_reconciles_staging_to_mart` (exact to the cent) | error |
| Order count, customer value or cohort totals drift | `assert_order_count_reconciles`, `assert_customer_value_reconciles`, `assert_cohort_reconciles` | error |
| Dates outside the export window | `assert_purchase_dates_within_window` | error |
| Milestones in an impossible order | `assert_delivery_milestones_in_order` | error |
| Payment total differs from price plus freight (vouchers excluded, 1-cent tolerance) | `assert_payment_total_matches_order_value` (296 orders) | warn |
| Delivered with no date, or canceled after delivery | `assert_delivered_orders_have_delivery_date` (14 orders) | warn |
| Handed to carrier before payment approval | `assert_milestone_recording_order` (1,359 orders, 1.37%) | warn |
| Zip prefixes geocoded outside Brazil | `accepted_range` on `stg_geolocation` latitude (5 prefixes) and longitude (6 prefixes) | warn |
| Duplicate reviews | Deduplicated in `int_order_reviews` | n/a |
| About 1M geolocation rows | Deduplicated in `stg_geolocation` | n/a |

### 5.4 The five warnings

Each is a known quirk of the source, kept as warn so it is tracked every run without blocking:

1. **Latitude range** (-35 to 6) on `stg_geolocation`: 5 of 19,015 zip prefixes are geocoded outside Brazil.
2. **Longitude range** (-75 to -32) on `stg_geolocation`: 6 prefixes, the same cause.
3. **`assert_delivered_orders_have_delivery_date`:** 14 orders, 8 delivered with no delivery date and 6 canceled after delivery (returns).
4. **`assert_milestone_recording_order`:** 1,359 orders (1.37%) handed to the carrier before payment approval was recorded, because boleto (bank-slip) payments settle in 1 to 3 days.
5. **`assert_payment_total_matches_order_value`:** 296 orders where payments differ from items plus freight by more than a cent, even with vouchers left out (instalment interest and rounding).

### 5.5 Reconciliation

| Check | Where | What it proves |
|---|---|---|
| Manifest checksums | Load step | The file loaded is the file Gate 1 checked |
| Row counts, manifest vs BigQuery | Load step | No partial load |
| Revenue, staging vs mart, to the cent | dbt test | No revenue lost or duplicated in modelling |
| Order count, customer value, cohort totals | dbt tests | Marts agree with staging on every build |
| Notebook reconciliation cells | Analysis | Notebook 02: RFM, CLV and cohort marts all hold 94,990 people and R$ 13,494,400.74. Notebook 03: staging revenue R$ 13,591,643.70 (all statuses) equals `fct_order_items` and `fct_orders`, and both hold 99,441 orders |

### 5.6 Failure demo

To prove Gate 1 works, we cut 20 rows from the sellers file on purpose: **3,075 of 3,095 rows** (screenshots in deck v2.7).

- `make gate`: sellers failed the row-count check, 8 of 9 tables passed, and the load was **blocked**.
- In Dagster, the same broken file failed `raw_file_quality_gate`, so the load and every dbt asset **did not run**, and BigQuery kept its last good data.
- After restoring the file, all 9 tables passed Gate 1 and the full pipeline ran green.

The unit tests repeat this on every pull request with small broken CSVs: a renamed column, reordered columns, a truncated file, an unknown payment type and a missing expected row count each fail Gate 1.

A failing Gate 2 was not captured. Its behaviour is dbt's built-in one: models downstream of a failed test are skipped and the run is marked failed.

### 5.7 Run evidence

| Run | Result |
|---|---|
| Dagster run `67ccad63`, started by the sensor from main after PR #8, local CSVs | Success, 8 min 57 s; dbt 194 pass (172 tests, 22 models), 5 warn, 0 errors; next sensor tick skipped |
| Container run `b63ea2d4` on arm64, started by the sensor on Kaggle version `kaggle-v2`, BigQuery loaded from the dated Cloud Storage copy | Success, 8 min 48 s; 194 pass, 5 warn, 0 errors; next tick skipped |
| Final merged code (PR #9: no-key error, `SOURCE_MODE` options) | Unit tests and CI only; no full end-to-end run on this exact commit |
| CI (GitHub Actions) on main | 70 pytest unit tests and `dbt parse` green; image built and started on amd64 and arm64 |

Screenshots of the red and green Gate 1 runs and the Dagster runs are on deck slides 8 and 18 (deck v2.7).

### 5.8 Unit tests and CI

70 pytest unit tests cover the extract, ingestion and Gate 1 code, including fault-injection tests that feed Gate 1 small broken CSVs. They need no cloud credentials, so they run in CI on every pull request and push to main, together with an offline `dbt parse`. CI does not run `dbt build` against BigQuery, because the repository is public and holds no keys; the full build runs locally or in Dagster.

---

## 6. Analysis

### 6.1 Baseline (Q1, Q6)

- **Trend:** 98,207 orders worth R$ 13.49M across the window. The peak month was **November 2017 (Black Friday): 7,423 orders and R$ 1.00M**. From January to August 2018, revenue held between R$ 0.84M (February) and R$ 0.99M (April) a month. The export stops after August 2018.
- **Busy months and lateness:** the late rate rose to 12.4% in November 2017 and 19.0% in March 2018, against 6.77% overall. Monthly order count and late rate correlate at r = 0.52, but that rests on about 20 monthly points and does not show that volume causes lateness.
- **Top categories by revenue:** health_beauty (R$ 1.26M), watches_gifts (R$ 1.20M), bed_bath_table (R$ 1.04M).
- **Rankings depend on the measure:** computers is 17th on revenue but 47th on units, because each sale is large (about R$ 1,098 on average).
- **Delivery and satisfaction by category:** office_furniture has an 18.7-day median delivery and a 3.62 average review.

Note: notebook 03's trend card quotes R$ 13.45M across 97,910 orders because it leaves the partial first and last months out of the trend. The full-window total is R$ 13.49M across 98,207 orders.

### 6.2 Who is valuable (Q2)

| Measure | Value |
|---|---|
| Top 10% share of revenue | 41.1% |
| Orders per top-10% customer | 1.11 |
| Average first order, top 10% vs rest | R$ 559 vs R$ 91 |
| "At risk, high value": share of people, share of revenue | 15.5%, 30.6% |

Value comes from one large first order, not from loyalty.

### 6.3 Why so few return (Q3)

| Measure | On-time first delivery | Late first delivery |
|---|---|---|
| First review score | 4.29 | 2.27 |
| Repeat rate | 3.12% | 2.64% |

Only 3.04% of 94,990 people (2,888) buy twice, and the median gap to a second order is 28 days. A late delivery halves the review but barely changes whether the customer comes back.

### 6.4 Instalments and basket size (Q4)

| Card payment | Average order | Items per order |
|---|---|---|
| 7+ instalments | R$ 302 | 1.23 |
| Single payment | R$ 83 | 1.10 |

Instalment orders are bigger because the items are dearer, not because people buy more items. Expensive items drive the choice of instalments at least as much as the reverse.

### 6.5 First payment and retention (Q5)

Card customers whose first order used 7+ instalments repeat at **4.12%**, against **2.53%** for a single payment. Instalment users repeat more in 4 of 5 first-order price bands. Price is controlled; income, category and seller are not.

### 6.6 Caveats

- **Association, not cause.** Every insight card in the notebooks states its caveat. The same holds for busy months and late deliveries (r = 0.52): holiday season, carrier capacity or weather could drive both. That is why the instalment action is a randomised test, not a rollout.
- **Small repeat base.** With about 3% of customers repeating, segment-level repeat rates rest on small counts.
- **Fixed snapshot.** Recency and CLV are measured against 17 October 2018, not today.

---

## 7. Risks

| Risk | Mitigation |
|---|---|
| Reading correlation as causation in the instalment story | Caveats on every insight card; recommend a randomised test |
| Teammates reading different datasets | One `warehouse.py`; the team reads the shared `dbt_bd_staging` and `dbt_bd_marts` |
| BigQuery cost overruns | Partitioning and clustering; marts-only reads |
| Credentials leaking into Git | `.env`, `profiles.yml` and `secrets/` gitignored; read-only key mount; no keys in CI |
| Kaggle unavailable, or no Kaggle key | Extract stops with a clear error; `SOURCE_MODE=gcs` replays a saved version on purpose |
| A bad file or a broken model reaching analysts | Gate 1 blocks the load; a Gate 2 error skips downstream models and fails the run |
| Gate 2 failure path not shown live | Relies on dbt's built-in skip; a deliberate red Gate 2 run is listed in section 8 |
| Container not run end to end on amd64 | CI builds and starts the image on amd64 and arm64; a full amd64 run is listed in section 8 |
| CI cannot catch a model that breaks only in BigQuery | Full `dbt build` runs locally or in Dagster; `dbt build` in CI through Workload Identity Federation is in section 8 |

---

## 8. Conclusion and next steps

The pipeline answers all six questions from tested marts, and the numbers reconcile from raw files to the notebooks. The business story is that Olist earns from one-off buyers: a few large first orders carry the revenue, almost nobody returns, and instalments travel with dearer baskets. The next step is to test, not to roll out.

### 8.1 Business experiments

Owners and dates are for the team to fill in.

| Experiment | Design | KPI and baseline | Owner | Start and length |
|---|---|---|---|---|
| 30-day second-purchase programme | Randomly hold out part of new first-time buyers; send the rest a nudge inside 30 days | Repeat rate (baseline 3.04%); share of repeaters who return within 30 days (baseline 50.9%) | [team to fill] | [team to fill] |
| Win-back for "At risk, high value" | Personal offer to a random half of the 14,744 people in the segment, other half as control | Reactivation rate and revenue per person; notebook 02 estimates about R$ 195k if 5% return | [team to fill] | [team to fill] |
| Longer instalment plans at checkout | A/B test of instalment options shown at checkout | Average order value (single-payment card baseline R$ 82.60), conversion, 90-day repeat rate | [team to fill] | [team to fill] |

### 8.2 Engineering next steps

1. **Incremental loading when real data arrives.** Load only new or changed rows using a watermark such as purchase timestamp, into date-partitioned raw tables. Use dbt incremental models with `unique_key = order_id` and merge, because an order's status changes over time. To keep retries safe, replace the whole batch partition (delete, then insert) rather than appending.
2. **Gate 1 growth rules.** Replace exact row counts with per-batch checks: schema, keys unique and not null, dates after the last watermark and not in the future, child rows matching existing orders, and batch size within a normal range. Send bad rows to quarantine.
3. **Product dimension.** Add `stg_products` (fixing the source's misspelt column names), `dim_product` and `agg_product_performance`, with a relationships test from `fct_order_items`.
4. **`dbt build` in CI without stored keys**, using Workload Identity Federation between GitHub Actions and Google Cloud.
5. **Storage lifecycle rule** on the raw zone: keep the last N versions, or move older copies to Coldline.
6. **Dashboard as a second docker-compose service**, using the same image and credentials; it already reads the marts directly.
7. **A full container run on amd64** (CI already builds and starts the image there).
8. **A deliberate red Gate 2 run,** captured as evidence, alongside the existing red Gate 1 run.
9. **A metric dictionary** at `docs/metric_dictionary.md`, which notebook 03 already links to.

---

## Appendix A. How to reproduce

```bash
git clone https://github.com/hawbeng/module-2-project.git
cd module-2-project
git checkout v1.0-presentation
conda create -y -n bd-m2-g2 python=3.11 && conda activate bd-m2-g2
pip install -r requirements.txt
gcloud auth application-default login
cp .env.example .env          # set the GCP project, bucket and Kaggle key
make unit                     # 70 unit tests, no Google access needed
make all                      # Gate 1, load, dbt build, unit tests (needs write access)
# or, in a container (needs a service-account key at secrets/gcp-sa.json):
docker compose up -d --build  # Dagster UI at http://localhost:3000; the sensor starts a run on a new version
```

Teammates have read-only access to the three datasets, which is enough for the unit tests, notebooks and dashboard. Loading and building need write access.

BigQuery project `sctp-dsai-514702`: raw data in `olist_raw`; shared models in `dbt_bd_staging` and `dbt_bd_marts`.

## Appendix B. Decision log

| Date | Decision |
|---|---|
| 14 Nov | Dataset: Olist |
| 16 Nov | Themes B + D; architecture option 1 (Cloud Storage, BigQuery, dbt, Great Expectations-style gate, Dagster, SQLAlchemy) |
| 18 Nov | Python loader instead of Meltano (typed schemas and reconciliation) |
| 28 Nov | Notebook 04 (delivery theme) dropped (PR #2) |
| 12 Dec | Gate 1 extended to five checks (PR #3); GitHub Actions CI (PR #5); README setup (PR #6) |
| 14 Dec | A failed quality gate in Dagster blocks the dbt assets (PR #7) |
| 17 Dec | Kaggle extract and new-data sensor; 02:00 schedule switched off (PR #8) |
| 18 Dec | Container and one dated, versioned Cloud Storage copy that BigQuery loads from; no automatic fallback without a Kaggle key (PR #9) |
| 18 Dec | `dim_product` kept as a planned future dimension; Q6 answered from the raw join (PR #10). Repo frozen at tag `v1.0-presentation` after the README (PR #13) and insight cards (PR #14) |

## Appendix C. Glossary

| Term | Meaning |
|---|---|
| Sensor | A Dagster check that starts a run when something changes, here a new Kaggle version |
| Asset / asset check | A table or file Dagster builds and tracks / a test attached to it |
| Idempotent | Running it twice gives the same result as running it once |
| `WRITE_TRUNCATE` | BigQuery load mode that empties the table and reloads it |
| Manifest | Checksum, size and row count for each file, taken before loading |
| Reconciliation test | Checks that a total in a mart equals the same total in staging |
| Fan-out | A join that repeats rows and inflates totals |
| Grain | What one row means, such as one row per order |
| Boleto | Brazilian bank-slip payment, paid later, which explains many odd milestone times |

## Appendix D. Where each headline number comes from

| Number | Source |
|---|---|
| 99,441 raw orders; 112,650 items; 103,886 payments | `ingestion/manifest.json`; BigQuery `olist_raw` and marts row counts |
| 98,207 kept orders; R$ 13,494,400.74 revenue | BigQuery `fct_orders` (status not canceled or unavailable); notebook 02 reconciliation |
| 96,096 people; 94,990 with a kept order; 2,888 repeaters (3.04%) | BigQuery `dim_customer` and `agg_customer_rfm`; notebook 02 |
| Top 10% hold 41.1%; first order R$ 559 vs R$ 91; 1.11 orders | Notebook 02 outputs |
| On time vs late first delivery: review 4.29 vs 2.27, repeat 3.12% vs 2.64% | Notebook 02 outputs |
| Card 7+ instalments R$ 301.72 vs single R$ 82.60; 1.23 vs 1.10 items | Notebook 02 outputs |
| First order 7+ instalments repeat 4.12% vs 2.53% | Notebook 02 outputs |
| Median 28 days to second order; 50.9% within 30 days | Notebook 02 outputs |
| At risk, high value: 14,744 people, 30.6% of revenue | Notebook 03 RFM output |
| Peak November 2017, 7,423 orders, R$ 1,003,862; late rate 12.4%, March 2018 19.0%; r = 0.52 | BigQuery `agg_monthly_sales`; notebook 03 outputs |
| Late rate 6.77% of delivered orders | BigQuery `fct_orders` |
| Categories, computers 17th vs 47th, office_furniture 18.7 days and 3.62 | Notebook 03 section 2 outputs |
| Warning counts: 1,359; 8 + 6; 296; 5 and 6 | BigQuery queries matching each test's logic |
| 194 pass, 5 warn, 0 errors; 8 min 48 s to 8 min 57 s | Recorded Dagster runs `67ccad63` and `b63ea2d4` |
| 70 unit tests | README and CI on main |

# Telecom GCP Analytics Platform — Full Project Walkthrough

## What this project does

This platform ingests telecom CSV data from Google Cloud Storage, validates and masks PII
using Apache Beam on Dataflow, loads it into BigQuery, and transforms it through three
layers (raw → staging → mart) orchestrated by Apache Airflow on Cloud Composer.

---

## Architecture

```
GCS (raw-data bucket)
  └── CSV files: customers, devices, sim_cards, cdr, recharge
        │
        ▼
  Dataflow Batch Jobs (one per dataset, Apache Beam)
        │  ┌─ validate ─┐
        │  │            └── invalid → GCS dead-letter bucket (JSONL)
        │  └─ mask PII ─────────────────────────────────────────────┐
        │                                                           ▼
        └──────────────────────────────────────────> BigQuery: telecom_raw
                                                          │
                                                          ▼
                                                  BigQuery: telecom_staging
                                                          │
                                                          ▼
                                              BigQuery: telecom_mart
                                           (dim_customer, dim_device,
                                            dim_sim_card, fact_cdr,
                                            fact_recharge)
```

Airflow (Cloud Composer) orchestrates all of this as a single DAG with four sequential
task groups: `ingest_raw → staging → dimensions → facts`.

---

## Repository structure

```
telecom-gcp-analytics/
├── dags/
│   └── telecom_batch_pipeline.py     ← Airflow DAG (the conductor)
│
├── dataflow/batch/
│   ├── customers/                    ← one folder per dataset
│   │   ├── main.py                   ← Beam pipeline entrypoint
│   │   ├── masking.py                ← PII masking functions
│   │   ├── schemas.py                ← BigQuery table schema
│   │   └── validators.py             ← record validation rules
│   ├── devices/   (same 4 files)
│   ├── sim_cards/ (same 4 files)
│   ├── cdr/       (same 4 files)
│   └── recharge/  (same 4 files)
│
├── sql/
│   ├── staging/    stg_customers.sql, stg_devices.sql, stg_sim_cards.sql,
│   │               stg_cdr.sql, stg_recharge.sql
│   ├── dimensions/ dim_customer.sql, dim_device.sql, dim_sim_card.sql
│   └── facts/      fact_cdr.sql, fact_recharge.sql
│
├── terraform/
│   ├── main.tf        ← provider + GCS remote backend
│   ├── apis.tf        ← enables required GCP APIs
│   ├── variables.tf
│   ├── storage.tf     ← GCS buckets (raw, dead-letter, temp, tf-state)
│   ├── bigquery.tf    ← three BQ datasets
│   ├── iam.tf         ← service accounts + role bindings
│   ├── pubsub.tf      ← Pub/Sub topics + subscriptions
│   ├── composer.tf    ← Cloud Composer environment
│   └── outputs.tf
│
├── data/
│   └── generate_telecom_data.py    ← script to create sample CSVs
│
├── .github/workflows/
│   ├── ci.yml          ← PR checks: lint, scan, terraform validate
│   └── deploy.yml      ← deploy on merge to main
│
└── CLAUDE.md           ← project guidance for AI assistant
```

---

## The Dataflow pipeline (how each dataset is processed)

Every dataset follows the same five-step Beam pipeline:

### Step 1 — ParseCsvFile
Reads the CSV file from GCS using `MatchFiles` + `ReadMatches`. Each row becomes a
Python dict. A `source_file` key is added so every BigQuery record knows which file it
came from.

### Step 2 — ValidateAndTagRecord
Calls the dataset-specific `validate_*_record()` function. Returns one of two Beam tags:
- `valid` — record passes all checks, continues to masking
- `invalid` — record fails, gets wrapped with an error message and timestamp, goes to dead-letter

**What each validator checks:**

| Dataset | Structural check | Business rules |
|---|---|---|
| customers | 13 required columns present | customer_id, email, phone_number, signup_date non-empty |
| devices | 6 required columns | IMEI exactly 15 digits; activation_date is YYYY-MM-DD |
| sim_cards | 5 required columns | ICCID 18–19 digits; status in ACTIVE/INACTIVE/BLOCKED |
| cdr | 8 required columns | call_start_time parses as datetime; call_type in VOICE/SMS/DATA; cost ≥ 0 |
| recharge | 6 required columns | amount positive float; status in SUCCESS/FAILED/PENDING; payment_method in known set |

### Step 3 — Mask PII
Applies dataset-specific masking before writing to BigQuery. All masking returns
`None` for empty/missing input (stored as NULL in BigQuery NULLABLE fields).

| Dataset | What gets masked |
|---|---|
| customers | email → `j***@domain.com`; phone → `555****234`; SSN → SHA-256 hash; address → `REDACTED_ADDRESS` |
| devices | IMEI → SHA-256 hash (field renamed `imei_hash`, original `imei` dropped) |
| sim_cards | ICCID → SHA-256 hash (field renamed `iccid_hash`, original `iccid` dropped) |
| cdr | caller_number and receiver_number → `555****234` format |
| recharge | No PII fields — masking is a passthrough (function exists for pipeline consistency) |

### Step 4 — AddMetadata
Stamps `ingestion_ts` (UTC ISO timestamp) onto every valid, masked record.

### Step 5 — Write to BigQuery / Dead-letter
- Valid records → `WriteToBigQuery` with `WRITE_APPEND` + `CREATE_IF_NEEDED`
- Invalid records → `WriteToText` as JSONL to `gs://{project}-dead-letter/batch/invalid_{dataset}-*.jsonl`

---

## The Airflow DAG (how the pipeline is orchestrated)

**File:** `dags/telecom_batch_pipeline.py`  
**Schedule:** `0 2 * * *` (daily at 02:00 UTC)  
**DAG ID:** `telecom_batch_pipeline`

### Task groups and dependencies

```
ingest_raw (parallel)          staging (parallel)      dimensions (parallel)    facts (parallel)
  ├─ ingest_customers    ──►   ├─ stg_customers   ──►  ├─ dim_customer    ──►  ├─ fact_cdr
  ├─ ingest_devices             ├─ stg_devices           ├─ dim_device            └─ fact_recharge
  ├─ ingest_sim_cards           ├─ stg_sim_cards          └─ dim_sim_card
  ├─ ingest_cdr                 ├─ stg_cdr
  └─ ingest_recharge            └─ stg_recharge
```

All five ingest jobs run in parallel. Once ALL complete, all five staging jobs run in
parallel. Once ALL staging completes, dimensions run. Once dimensions complete, facts run.

### ingest_raw tasks (BashOperator)
Each task runs the Beam pipeline as a subprocess:

```bash
python /home/airflow/gcs/dags/dataflow/batch/{dataset}/main.py \
  --input_pattern=gs://{project}-raw-data/{dataset}/{dataset}.csv \
  --output_table={project}:telecom_raw.raw_{dataset} \
  --dead_letter_path=gs://{project}-dead-letter/batch \
  --runner=DataflowRunner \
  --project=telecom-analytics-platform \
  --region=us-central1 \
  --temp_location=gs://{project}-dataflow-temp/temp \
  --staging_location=gs://{project}-dataflow-temp/staging \
  --job_name={dataset}-{ds_nodash}
```

`{ds_nodash}` is an Airflow template that resolves to the logical date (e.g. `20260424`),
making each Dataflow job name unique per run to prevent conflicts on retries.

`execution_timeout=timedelta(hours=3)` — if a Dataflow job hangs, the task fails
rather than blocking the DAG indefinitely.

### staging / dimensions / facts tasks (BigQueryInsertJobOperator)
Each task runs a `CREATE OR REPLACE TABLE ... AS SELECT ...` SQL statement against
BigQuery. The SQL is inlined in the DAG (not read from files at runtime) to avoid
file I/O during Airflow DAG parse.

---

## BigQuery layers

### telecom_raw (written by Dataflow)
Raw records with masked PII. Column names match the CSV input schema (same field names,
masked values). `ingestion_ts` and `source_file` added by the pipeline.

### telecom_staging (written by SQL)
Deduplication + normalisation. Uses `ROW_NUMBER() OVER (PARTITION BY <pk> ORDER BY ingestion_ts DESC)` 
to keep only the latest record per primary key. Applies `UPPER/TRIM` for consistency.
Renames columns to semantic names (e.g. `phone_number` → `phone_masked`).

### telecom_mart (written by SQL)
**Dimensions:**
- `dim_customer` — adds `FARM_FINGERPRINT(customer_id)` as surrogate key, computes
  `tenure_months` and `tenure_segment` (New/Established/Loyal), `is_active` flag
- `dim_device` — adds device age in months and `device_age_segment`
- `dim_sim_card` — adds activation age and activation segment; boolean flags `is_active/inactive/blocked`

**Facts:**
- `fact_cdr` — joins CDR records to `dim_customer` on masked phone numbers to resolve
  caller and receiver keys; adds `time_of_day` and `call_duration_minutes`
- `fact_recharge` — joins to `dim_customer` on `FARM_FINGERPRINT(customer_id)`;
  adds `time_of_day`, `amount_band` (Low/Medium/High/Premium), pulls `plan_type` and
  `tenure_segment` from dim for denormalised analytics access

---

## Terraform (infrastructure as code)

All GCP resources are defined in `terraform/` so the entire platform can be reproduced
with `terraform apply`.

| File | Resources managed |
|---|---|
| `main.tf` | Google provider; GCS remote backend for Terraform state |
| `apis.tf` | 7 required GCP APIs with `disable_on_destroy=false` |
| `storage.tf` | raw-data bucket (versioned); dead-letter (30-day lifecycle); dataflow-temp (3-day lifecycle); tf-state bucket |
| `bigquery.tf` | telecom_raw, telecom_staging, telecom_mart datasets |
| `iam.tf` | Creates telecom-dataflow-sa and telecom-composer-sa; binds least-privilege roles |
| `pubsub.tf` | 3 topics + 3 subscriptions with 24h message retention |
| `composer.tf` | Full Cloud Composer environment (matches live config) |
| `outputs.tf` | Composer URI, DAG GCS prefix, dataset IDs, SA emails |

**IAM roles — least-privilege:**

| Service account | Roles |
|---|---|
| telecom-dataflow-sa | `dataflow.worker`, `storage.objectAdmin`, `bigquery.dataEditor`, `bigquery.jobUser`, `pubsub.subscriber` |
| telecom-composer-sa | `composer.worker`, `dataflow.admin`, `storage.objectAdmin`, `bigquery.dataEditor`, `bigquery.jobUser`, `iam.serviceAccountUser` |

**Bootstrap (first time only):**
```bash
gsutil mb -l us-central1 gs://telecom-analytics-platform-tf-state
cd terraform
terraform init
terraform apply
```

---

## CI/CD (GitHub Actions)

### ci.yml — runs on every pull request

| Job | What it does |
|---|---|
| secret-scan | Blocks CSV files and credential JSON files from being merged |
| python-lint | `flake8` on `dags/` and `dataflow/`; AST syntax check on all DAG files |
| terraform | `fmt -check` (enforces consistent formatting) + `validate` |

### deploy.yml — runs on merge to main (path-filtered)

| Job | Trigger path | What it does |
|---|---|---|
| deploy-dags | `dags/**` or `dataflow/**` | Resolves live Composer GCS bucket, rsyncs files (no pycache), verifies DAG appears in Airflow |
| terraform-plan | `terraform/**` | Runs `terraform plan`, uploads plan as artifact (7-day retention) — apply is a manual step |

**Authentication:** Workload Identity Federation (keyless — no service account JSON key
stored in GitHub secrets). Two secrets required in GitHub:

| Secret | Value |
|---|---|
| `WIF_PROVIDER` | `projects/256465805214/locations/global/workloadIdentityPools/github-pool/providers/github-provider` |
| `DEPLOYER_SA` | `telecom-cicd-sa@telecom-analytics-platform.iam.gserviceaccount.com` |

---

## Session history — what was fixed and why

### Bug: DAG manual run failing (Day 1)
**Problem:** The `BashOperator` command for each ingest task constructed the script path as:
```python
f"/home/airflow/gcs/dags/{job['module'].replace('.', '/')}/main.py"
```
For module `dataflow.batch.customers.main` this produced:
`dataflow/batch/customers/main/main.py` ← wrong (`main` duplicated)

**Fix:** Changed suffix from `/main.py` to `.py`:
```python
f"/home/airflow/gcs/dags/{job['module'].replace('.', '/')}.py"
```
Now produces: `dataflow/batch/customers/main.py` ← correct

---

### Refactor: customers folder restructure
**Problem:** `dataflow/batch/main.py`, `masking.py`, `schemas.py`, `validators.py` lived
at the root of `batch/`, inconsistent with all other datasets which had their own subfolders.

**Fix:** Moved all four files into `dataflow/batch/customers/` and updated the DAG
`INGEST_JOBS` module reference from `"dataflow.batch.main"` to `"dataflow.batch.customers.main"`.

---

### Bug: recharge pipeline missing masking
**Problem:** `recharge/main.py` had no import of masking and no masking step.
Valid records went directly from validation to `AddMetadata`, skipping the
`"Mask sensitive fields"` step present in all other four pipelines.

**Fix:** Created `recharge/masking.py` with a `mask_recharge_record` passthrough
function (recharge has no direct PII fields), added the import to `recharge/main.py`,
and inserted the masking step in the pipeline between validation and metadata.

---

### Bug: import inside try block (devices, sim_cards validators)
**Problem:**
```python
try:
    from datetime import date        # ← import inside try block
    date.fromisoformat(activation_date)
except ValueError:
    ...
```
Python re-executes the import statement on every call. On millions of rows, this
adds unnecessary overhead. Imports must be at module level.

**Fix:** Moved `from datetime import date` to the top of both `devices/validators.py`
and `sim_cards/validators.py`.

---

### Bug: inconsistent null handling in masking
**Problem:** `customers/masking.py` returned `""` (empty string) for missing/empty
input values. `devices/masking.py` and `sim_cards/masking.py` returned `None`.
BigQuery stores `""` as empty string and `None` as NULL — semantically different.
For nullable derived fields (hashes, masked values), NULL is more correct than empty string.

**Fix:** Updated all four helper functions in `customers/masking.py` to return `None`
and added `str | None` return type annotations, matching the convention in other pipelines.

---

### Bug: Airflow DAG health issues
Multiple issues that would cause problems at scale:

| Issue | Fix |
|---|---|
| `schedule_interval` deprecated in Airflow 2.4+ | Changed to `schedule` |
| `start_date` timezone-naive | Added `tzinfo=timezone.utc` |
| `dag=dag` passed to operators — deprecated in Airflow 2.x | Removed from all operators; Airflow auto-assigns from `with DAG() as dag:` context |
| No `--job_name` on Dataflow commands | Added `--job_name={dataset}-{{ ds_nodash }}` for unique names per run |
| No `execution_timeout` on BashOperator | Added `timedelta(hours=3)` — hung jobs no longer block forever |
| `do_xcom_push` not disabled | Added `do_xcom_push=False` — prevents large Dataflow stdout filling XCom DB |
| Dead list variables (`ingest_tasks`, etc.) | Removed — never used |

---

### Incident: Composer environment permanently errored
**What happened:** The Cloud Composer API (`composer.googleapis.com`) was deactivated
while the environment was running. GCP permanently errors the environment when this
happens — it cannot be repaired.

**Recovery steps:**
1. Re-enabled `composer.googleapis.com` via `gcloud services enable`
2. Synced all latest pipeline files to the old GCS bucket (preservation)
3. Deleted the errored environment (`gcloud composer environments delete`)
4. Recreated `telecom-composer` (~25 min) with the same image version and SA
5. Deployed DAG + 20 pipeline files to the new bucket (pycache excluded)
6. Waited for scheduler to parse the DAG, then triggered manually
7. DAG ran successfully — state: `running`

**Prevention:** `terraform/apis.tf` now manages all required APIs with
`disable_on_destroy = false`, meaning `terraform destroy` will not disable the APIs
that keep the environment alive.

---

### Terraform hardening
The original Terraform was a skeleton (provider, 3 buckets, 3 BQ datasets, 4 IAM bindings,
3 Pub/Sub topics) with local state and no API management. Key gaps filled:

- **Remote state** — GCS backend added; state is now safe and shareable
- **API management** — all 7 APIs tracked in Terraform; `disable_on_destroy=false`
- **Composer in Terraform** — environment fully reproducible
- **Service accounts as resources** — previously referenced by email but never created by Terraform
- **Least-privilege IAM** — replaced `bigquery.admin`, `storage.admin`, `dataflow.admin`
  with minimal role sets
- **Storage lifecycle rules** — 3-day auto-delete on temp; 30-day on dead-letter
- **`force_destroy=false`** — raw and dead-letter buckets cannot be accidentally destroyed

---

## GCP resources created

| Resource | Name |
|---|---|
| GCS bucket (raw data) | `telecom-analytics-platform-raw-data` |
| GCS bucket (dead-letter) | `telecom-analytics-platform-dead-letter` |
| GCS bucket (Dataflow temp) | `telecom-analytics-platform-dataflow-temp` |
| GCS bucket (Terraform state) | `telecom-analytics-platform-tf-state` |
| BigQuery dataset | `telecom_raw`, `telecom_staging`, `telecom_mart` |
| Pub/Sub topics | `telecom-usage-events`, `telecom-sms-events`, `telecom-recharge-events` |
| Composer environment | `telecom-composer` (us-central1, composer-2.16.11-airflow-2.11.1) |
| Service accounts | `telecom-dataflow-sa`, `telecom-composer-sa`, `telecom-cicd-sa` |
| WIF Pool | `github-pool` (for keyless GitHub Actions auth) |

---

## Common commands

```bash
# Generate sample data
cd data && python generate_telecom_data.py

# Run a single pipeline locally (DirectRunner)
cd dataflow/batch/customers
python main.py \
  --input_pattern=../../data/sample_batch/customers.csv \
  --output_table=telecom-analytics-platform:telecom_raw.raw_customers \
  --dead_letter_path=gs://telecom-analytics-platform-dead-letter/batch \
  --runner=DirectRunner \
  --project=telecom-analytics-platform \
  --temp_location=gs://telecom-analytics-platform-dataflow-temp/temp \
  --staging_location=gs://telecom-analytics-platform-dataflow-temp/staging

# Deploy pipeline files to Composer manually
gsutil -m rsync -r -x ".*__pycache__.*|.*\.pyc$" \
  dataflow/ gs://<composer-bucket>/dags/dataflow/
gsutil cp dags/telecom_batch_pipeline.py gs://<composer-bucket>/dags/

# Trigger DAG manually
gcloud composer environments run telecom-composer \
  --location=us-central1 --project=telecom-analytics-platform \
  dags trigger -- telecom_batch_pipeline

# Terraform (first time)
gsutil mb -l us-central1 gs://telecom-analytics-platform-tf-state
cd terraform && terraform init && terraform apply

# Check DAG run status
gcloud composer environments run telecom-composer \
  --location=us-central1 --project=telecom-analytics-platform \
  dags list-runs -- -d telecom_batch_pipeline
```

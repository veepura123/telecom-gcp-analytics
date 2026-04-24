# Customer Validator — Walkthrough & Project Context

## What is this file?

**File:** `dataflow/batch/customers/validators.py`  
**Role:** Gate-keeper for customer records inside the Dataflow pipeline. Every row read from the CSV passes through this file before anything else happens to it.

---

## Where it fits in the pipeline

```
GCS (customers.csv)
        │
        ▼
  ParseCsvFile          ← reads CSV rows into Python dicts
        │
        ▼
ValidateAndTagRecord    ← calls validate_customer_record() from THIS file
        │
   ┌────┴────┐
valid      invalid
  │            │
  ▼            ▼
Masking    Dead-letter bucket (JSONL)
  │
  ▼
AddMetadata  (adds ingestion_ts)
  │
  ▼
BigQuery → telecom_raw.raw_customers
```

The validator sits at step 2. A record that fails here is immediately routed to the dead-letter GCS bucket and never reaches BigQuery. A record that passes continues to masking.

---

## The file, line by line

### Lines 1–15 — Required columns set

```python
REQUIRED_COLUMNS = {
    "customer_id",
    "first_name",
    "last_name",
    "email",
    "phone_number",
    "ssn",
    "address",
    "city",
    "state",
    "zip_code",
    "signup_date",
    "plan_type",
    "status",
}
```

This is a Python **set** (not a list). Sets have O(1) lookup, so checking whether a column exists is fast even when millions of rows are processed.

Every field name here must be a column header in the source CSV. If the CSV schema changes (column renamed, column dropped), this set is the first place to update.

---

### Lines 18–34 — The validator function

```python
def validate_customer_record(record: dict) -> tuple[bool, str]:
```

- **Input:** a single CSV row as a Python dict — e.g. `{"customer_id": "C001", "email": "a@b.com", ...}`
- **Output:** a 2-tuple:
  - `(True, "")` — record is valid, empty string means no error
  - `(False, "some error message")` — record is invalid, the string explains why

The error message ends up in the dead-letter JSONL file so you can diagnose what went wrong without re-running the whole pipeline.

---

#### Check 1 — Structural check (lines 19–21)

```python
missing = [col for col in REQUIRED_COLUMNS if col not in record]
if missing:
    return False, f"Missing columns: {', '.join(sorted(missing))}"
```

Checks that every column in `REQUIRED_COLUMNS` actually exists as a **key** in the dict. This catches:
- CSV files with wrong headers
- CSV files missing entire columns
- Schema drift — upstream changed the file format

`sorted(missing)` makes the error message alphabetically consistent, which helps when comparing error logs across runs.

---

#### Check 2 — Business rules (lines 23–33)

```python
if not record.get("customer_id"):
    return False, "customer_id is required"

if not record.get("email"):
    return False, "email is required"

if not record.get("phone_number"):
    return False, "phone_number is required"

if not record.get("signup_date"):
    return False, "signup_date is required"
```

These checks go beyond structure — a column can exist but still be empty (`""`), `None`, or `"null"`. Python's `not` treats all of those as falsy, so these four checks reject rows where the critical fields are blank even though the column header is present.

Why only these four?

| Field | Reason it's required |
|---|---|
| `customer_id` | Primary key — without it the row cannot be deduplicated in staging |
| `email` | Needed for masking and downstream customer identification |
| `phone_number` | Used in CDR joins via `dim_customer.phone_masked` |
| `signup_date` | Used to calculate `tenure_months` in `dim_customer` |

The other columns (`city`, `state`, `ssn`, etc.) are structurally required (must exist) but allowed to be empty — they are `NULLABLE` in the BigQuery schema.

---

#### Check 3 — Pass (line 35)

```python
return True, ""
```

Only reached if all checks above passed. The empty string is the "no error" signal back to `ValidateAndTagRecord`.

---

## How the result is used in main.py

```python
class ValidateAndTagRecord(beam.DoFn):
    def process(self, record):
        is_valid, error_message = validate_customer_record(record)
        if is_valid:
            yield beam.pvalue.TaggedOutput("valid", record)
        else:
            error_record = {
                "record": record,
                "error_message": error_message,
                "error_ts": datetime.now(timezone.utc).isoformat(),
            }
            yield beam.pvalue.TaggedOutput("invalid", error_record)
```

Beam's `TaggedOutput` splits the stream into two branches. The `valid` branch goes to masking; the `invalid` branch (which now carries the original record + the error message from this file + a timestamp) is written as JSONL to the dead-letter GCS bucket.

---

## How the other 4 pipelines compare

Each dataset has its own `validators.py` following the same pattern:

| Pipeline | Key extra validations |
|---|---|
| **customers** | 4 required non-empty fields (this file) |
| **devices** | IMEI must be exactly 15 digits; `activation_date` must be `YYYY-MM-DD` |
| **sim_cards** | ICCID must be 18–19 digits; `status` must be one of `ACTIVE/INACTIVE/BLOCKED` |
| **cdr** | `call_start_time` must parse as ISO datetime; `call_type` in `VOICE/SMS/DATA`; cost ≥ 0 |
| **recharge** | `amount` must be positive float; `status` in `SUCCESS/FAILED/PENDING`; `payment_method` in known set |

---

## What was fixed in this session

| Problem | Fix |
|---|---|
| `devices/validators.py` and `sim_cards/validators.py` had `from datetime import date` **inside** the `try` block | Moved to module-level import — Python was re-importing the standard library on every single record validation call |
| `customers/masking.py` returned `""` on empty/invalid inputs; `devices` and `sim_cards` returned `None` | Standardised all masking functions to return `None` — cleaner for BigQuery `NULLABLE STRING` fields |

---

## Project timeline — how everything happened

### Day 1 (2026-04-22)
- Initial project scaffolded (`git commit 8b7fbb2`)
- Composer environment `telecom-composer` created manually via gcloud

### Day 2 (2026-04-23)
**DAG debugging**
- Found and fixed script path bug: `replace('.', '/') + '/main.py'` produced `main/main.py`; fixed to `.py`
- Removed deprecated `dag=dag` from all operators (Airflow 2.x deprecation)
- Added explicit `gcp_conn_id="google_cloud_default"` to `BigQueryInsertJobOperator`

**Customer folder restructure**
- Moved `dataflow/batch/{main,masking,schemas,validators}.py` → `dataflow/batch/customers/`
- Updated DAG module reference from `dataflow.batch.main` → `dataflow.batch.customers.main`

### Day 3 (2026-04-24)
**Pipeline consistency fixes**
- Created `recharge/masking.py` (was completely missing) and wired masking into `recharge/main.py`
- Fixed misplaced `from datetime import date` imports in `devices` and `sim_cards` validators
- Standardised `None` return types across all masking functions

**DAG health fixes**
- `schedule_interval` → `schedule` (Airflow 2.4+)
- Timezone-aware `start_date` using `timezone.utc`
- Added `--job_name={{ ds_nodash }}` to Dataflow commands (prevents retry conflicts)
- Added `execution_timeout=timedelta(hours=3)` to BashOperator
- Added `do_xcom_push=False` to BashOperator (prevents large Dataflow output hitting XCom DB)
- Removed unused `ingest_tasks`, `staging_tasks`, `dim_tasks`, `fact_tasks` variables

**Composer incident recovery**
- Composer API had been deactivated → environment permanently errored
- Re-enabled `composer.googleapis.com`
- Synced all files to GCS, deleted errored environment, recreated it
- Deployed all 20 pipeline files cleanly (no pycache), triggered DAG successfully

**Git commit** — 42 files, 1,958 insertions

**Terraform hardening**
- Added GCS remote backend (`terraform/main.tf`)
- Added `apis.tf` — manages all 7 required APIs with `disable_on_destroy=false` (prevents recurrence of the Composer incident)
- Added `composer.tf` — Composer environment now fully reproducible
- `iam.tf` — created both service accounts as resources; replaced `*admin` roles with least-privilege sets
- `storage.tf` — lifecycle rules, versioning, `force_destroy=false` on persistent buckets
- `bigquery.tf` — descriptions, `delete_contents_on_destroy=false`
- `pubsub.tf` — message retention + subscriptions
- `outputs.tf` — Composer URI, DAG GCS prefix, SA emails

**CI/CD — GitHub Actions**
- `ci.yml`: secret/PII scan, Python lint (flake8 + AST check), Terraform fmt+validate
- `deploy.yml`: deploy-on-merge to Composer bucket (path-filtered, pycache excluded), Terraform plan with artifact upload
- Workload Identity Federation configured (keyless auth — no SA JSON keys)
- Two GitHub secrets to add: `WIF_PROVIDER`, `DEPLOYER_SA`

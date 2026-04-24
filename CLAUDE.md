
# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Telecom analytics platform on GCP. Ingests CSV data from GCS, validates and masks PII via Apache Beam (Dataflow), and loads into BigQuery. Infrastructure is managed with Terraform.

- **GCP Project ID**: `telecom-analytics-platform`
- **Region**: `us-central1`

## Architecture

```
GCS (raw-data bucket)
  └── CSV files (customers, CDR, recharge, SIM, devices)
        └── Dataflow batch pipeline (Apache Beam)
              ├── Valid records → BigQuery (telecom_raw → telecom_staging → telecom_mart)
              └── Invalid records → GCS dead-letter bucket (JSONL)
```

**Beam pipeline flow** (`dataflow/batch/customers/main.py`):
1. `ParseCsvFile` — reads CSV from GCS, attaches `source_file`
2. `ValidateAndTagRecord` — tags records as `valid` or `invalid` using `validators.py`
3. Valid path: `mask_customer_record` (masks email/phone/address, SHA-256 hashes SSN) → `AddMetadata` (adds `ingestion_ts`) → BigQuery
4. Invalid path: serialized as JSON → GCS dead-letter

**BigQuery datasets**: `telecom_raw`, `telecom_staging`, `telecom_mart`

**Pub/Sub topics** (for future streaming): `telecom-usage-events`, `telecom-sms-events`, `telecom-recharge-events`

## Common Commands

### Generate sample data
```bash
cd data
pip install pandas faker
python generate_telecom_data.py
```

### Run Beam pipeline locally (DirectRunner)
```bash
cd dataflow/batch
pip install apache-beam[gcp]
python main.py \
  --input_pattern="../../data/sample_batch/customers.csv" \
  --output_table="telecom-analytics-platform:telecom_raw.raw_customers" \
  --dead_letter_path="gs://telecom-analytics-platform-dead-letter/batch" \
  --runner=DirectRunner \
  --project=telecom-analytics-platform \
  --temp_location="gs://telecom-analytics-platform-dataflow-temp/temp" \
  --staging_location="gs://telecom-analytics-platform-dataflow-temp/staging"
```

### Run pipeline on Dataflow
Same as above but with `--runner=DataflowRunner`.

### Terraform
```bash
cd terraform
terraform init
terraform plan
terraform apply
```

## Key Design Decisions

- **PII masking** happens in the pipeline before writing to BigQuery. SSN is SHA-256 hashed (irreversible); email/phone/address are masked but not hashed.
- **Dead-letter pattern**: invalid records (failed validation) are written as JSONL to GCS for later reprocessing or inspection, never dropped silently.
- **Schema** is defined in `dataflow/batch/schemas.py` as a Python dict (not a JSON file) and passed directly to `WriteToBigQuery`.
- Terraform state files (`*.tfstate`) are gitignored — store them remotely (GCS backend) for team use.

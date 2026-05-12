
# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Telecom analytics platform on GCP. Ingests CSV data from GCS, validates and masks PII via Apache Beam (Dataflow), and loads into BigQuery. Infrastructure is managed with Terraform.

- **GCP Project ID**: `telecom-analytics-platform`
- **Region**: `us-central1`

## Architecture

```
┌─ BATCH ──────────────────────────────────────────────────────────────────┐
│ GCS (raw-data bucket)                                                    │
│   └── CSV files (customers, CDR, recharge, SIM, devices)                │
│         └── Dataflow batch pipeline (Apache Beam)           [daily 02:00]│
│               ├── Valid records → BigQuery                               │
│               │     telecom_raw → telecom_staging → telecom_mart         │
│               │     └── mart_views (5 BQ views refreshed after facts)   │
│               └── Invalid records → GCS dead-letter bucket (JSONL)      │
└──────────────────────────────────────────────────────────────────────────┘

┌─ STREAMING ──────────────────────────────────────────────────────────────┐
│ simulator/recharge_publisher.py → telecom-recharge-events               │
│   └── dataflow/streaming/recharge/main.py          [always on]          │
│         ├── streaming_recharge_raw  (valid events, partitioned by day)  │
│         ├── streaming_recharge_agg  (5-min windows by payment_method)   │
│         └── telecom-recharge-dead-letter  (invalid events)              │
│                                                                          │
│ simulator/cdr_publisher.py → telecom-usage-events                       │
│   └── dataflow/streaming/cdr/main.py               [always on]          │
│         ├── streaming_cdr_raw  (valid events, phone-masked)             │
│         ├── streaming_cdr_agg  (5-min windows by call_type + tower)     │
│         └── telecom-cdr-dead-letter  (invalid events)                   │
│                                                                          │
│ simulator/sms_publisher.py → telecom-sms-events                         │
│   └── dataflow/streaming/sms/main.py               [always on]          │
│         ├── streaming_sms_raw  (valid events, phone-masked)             │
│         ├── streaming_sms_agg  (5-min windows by sms_type)              │
│         └── telecom-sms-dead-letter  (invalid events)                   │
└──────────────────────────────────────────────────────────────────────────┘
```

**Batch Beam pipeline flow** (`dataflow/batch/customers/main.py`):
1. `ParseCsvFile` — reads CSV from GCS, attaches `source_file`
2. `ValidateAndTagRecord` — tags records as `valid` or `invalid` using `validators.py`
3. Valid path: `mask_customer_record` (masks email/phone/address, SHA-256 hashes SSN) → `AddMetadata` (adds `ingestion_ts`) → BigQuery
4. Invalid path: serialized as JSON → GCS dead-letter

**Streaming Beam pipeline flow** (`dataflow/streaming/recharge/main.py`):
1. `ReadFromPubSub` — reads JSON messages from `telecom-recharge-events-sub`
2. `ParsePubSubMessage` — deserialises JSON bytes
3. `ValidateAndTag` — tags records as `valid` or `invalid`
4. Valid path: `EnrichRecord` (adds `ingestion_ts`, normalises fields) → `streaming_recharge_raw` (STORAGE_WRITE_API, exactly-once)
5. Windowed path: 5-min `FixedWindows` keyed by `payment_method` → `streaming_recharge_agg`
6. Invalid path: published to `telecom-recharge-dead-letter` Pub/Sub topic

**BigQuery datasets**: `telecom_raw`, `telecom_staging`, `telecom_mart`, `telecom_streaming`

**Mart views** (`telecom_mart`): `vw_customer_360`, `vw_cdr_daily_summary`, `vw_recharge_trends`, `vw_churn_signals`, `vw_network_hotspots`

**Pub/Sub topics**: `telecom-recharge-events`, `telecom-usage-events`, `telecom-sms-events`
**Dead-letter topics**: `telecom-recharge-dead-letter`, `telecom-cdr-dead-letter`, `telecom-sms-dead-letter`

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

### Run recharge event simulator
```bash
# Dry-run (print events to stdout)
python simulator/recharge_publisher.py --project telecom-analytics-platform --dry-run

# Publish at 1 event/sec for 60 seconds
python simulator/recharge_publisher.py --project telecom-analytics-platform --rate 1 --duration 60
```

### Run streaming pipelines on Dataflow
```bash
cd dataflow/streaming
pip install apache-beam[gcp] google-cloud-pubsub

# Recharge
python recharge/main.py \
  --input_subscription=projects/telecom-analytics-platform/subscriptions/telecom-recharge-events-sub \
  --output_table=telecom-analytics-platform:telecom_streaming.streaming_recharge_raw \
  --agg_table=telecom-analytics-platform:telecom_streaming.streaming_recharge_agg \
  --dead_letter_topic=projects/telecom-analytics-platform/topics/telecom-recharge-dead-letter \
  --runner=DataflowRunner --project=telecom-analytics-platform --region=us-central1 \
  --temp_location=gs://telecom-analytics-platform-dataflow-temp/temp \
  --staging_location=gs://telecom-analytics-platform-dataflow-temp/staging \
  --streaming

# CDR
python cdr/main.py \
  --input_subscription=projects/telecom-analytics-platform/subscriptions/telecom-usage-events-sub \
  --output_table=telecom-analytics-platform:telecom_streaming.streaming_cdr_raw \
  --agg_table=telecom-analytics-platform:telecom_streaming.streaming_cdr_agg \
  --dead_letter_topic=projects/telecom-analytics-platform/topics/telecom-cdr-dead-letter \
  --runner=DataflowRunner --project=telecom-analytics-platform --region=us-central1 \
  --temp_location=gs://telecom-analytics-platform-dataflow-temp/temp \
  --staging_location=gs://telecom-analytics-platform-dataflow-temp/staging \
  --streaming

# SMS
python sms/main.py \
  --input_subscription=projects/telecom-analytics-platform/subscriptions/telecom-sms-events-sub \
  --output_table=telecom-analytics-platform:telecom_streaming.streaming_sms_raw \
  --agg_table=telecom-analytics-platform:telecom_streaming.streaming_sms_agg \
  --dead_letter_topic=projects/telecom-analytics-platform/topics/telecom-sms-dead-letter \
  --runner=DataflowRunner --project=telecom-analytics-platform --region=us-central1 \
  --temp_location=gs://telecom-analytics-platform-dataflow-temp/temp \
  --staging_location=gs://telecom-analytics-platform-dataflow-temp/staging \
  --streaming
```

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

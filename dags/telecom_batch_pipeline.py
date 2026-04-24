from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.utils.task_group import TaskGroup

PROJECT  = "telecom-analytics-platform"
REGION   = "us-central1"
RAW_BKT  = f"gs://{PROJECT}-raw-data"
DL_BKT   = f"gs://{PROJECT}-dead-letter/batch"
TEMP     = f"gs://{PROJECT}-dataflow-temp/temp"
STAGING  = f"gs://{PROJECT}-dataflow-temp/staging"

INGEST_JOBS = [
    {"name": "customers",  "input": f"{RAW_BKT}/customers/customers.csv",   "table": f"{PROJECT}:telecom_raw.raw_customers",  "module": "dataflow.batch.customers.main"},
    {"name": "devices",    "input": f"{RAW_BKT}/devices/devices.csv",       "table": f"{PROJECT}:telecom_raw.raw_devices",    "module": "dataflow.batch.devices.main"},
    {"name": "sim_cards",  "input": f"{RAW_BKT}/sim_cards/sim_cards.csv",   "table": f"{PROJECT}:telecom_raw.raw_sim_cards",  "module": "dataflow.batch.sim_cards.main"},
    {"name": "cdr",        "input": f"{RAW_BKT}/cdr/cdr.csv",               "table": f"{PROJECT}:telecom_raw.raw_cdr",        "module": "dataflow.batch.cdr.main"},
    {"name": "recharge",   "input": f"{RAW_BKT}/recharge/recharge.csv",     "table": f"{PROJECT}:telecom_raw.raw_recharge",   "module": "dataflow.batch.recharge.main"},
]

STAGING_SQL = {
    "stg_customers": """
        CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_staging.stg_customers` AS
        WITH deduped AS (
          SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY ingestion_ts DESC) AS row_num
          FROM `telecom-analytics-platform.telecom_raw.raw_customers`
          WHERE ingestion_ts IS NOT NULL
        )
        SELECT
          customer_id,
          TRIM(first_name) AS first_name,
          TRIM(last_name) AS last_name,
          NULLIF(TRIM(CONCAT(COALESCE(TRIM(first_name), ''), ' ', COALESCE(TRIM(last_name), ''))), '') AS full_name,
          LOWER(TRIM(email)) AS email_masked,
          phone_number AS phone_masked,
          ssn AS ssn_hash,
          address AS address_masked,
          TRIM(city) AS city,
          UPPER(TRIM(state)) AS state,
          TRIM(zip_code) AS zip_code,
          signup_date,
          UPPER(TRIM(plan_type)) AS plan_type,
          UPPER(TRIM(status)) AS status,
          ingestion_ts, source_file
        FROM deduped WHERE row_num = 1
    """,
    "stg_devices": """
        CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_staging.stg_devices` AS
        WITH deduped AS (
          SELECT *, ROW_NUMBER() OVER (PARTITION BY device_id ORDER BY ingestion_ts DESC) AS row_num
          FROM `telecom-analytics-platform.telecom_raw.raw_devices`
          WHERE ingestion_ts IS NOT NULL
        )
        SELECT
          device_id, customer_id, imei_hash,
          UPPER(TRIM(device_model)) AS device_model,
          UPPER(TRIM(manufacturer)) AS manufacturer,
          activation_date, ingestion_ts, source_file
        FROM deduped WHERE row_num = 1
    """,
    "stg_sim_cards": """
        CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_staging.stg_sim_cards` AS
        WITH deduped AS (
          SELECT *, ROW_NUMBER() OVER (PARTITION BY sim_id ORDER BY ingestion_ts DESC) AS row_num
          FROM `telecom-analytics-platform.telecom_raw.raw_sim_cards`
          WHERE ingestion_ts IS NOT NULL
        )
        SELECT
          sim_id, customer_id, iccid_hash, activation_date,
          UPPER(TRIM(status)) AS status,
          ingestion_ts, source_file
        FROM deduped WHERE row_num = 1
    """,
    "stg_cdr": """
        CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_staging.stg_cdr` AS
        WITH deduped AS (
          SELECT *, ROW_NUMBER() OVER (PARTITION BY cdr_id ORDER BY ingestion_ts DESC) AS row_num
          FROM `telecom-analytics-platform.telecom_raw.raw_cdr`
          WHERE ingestion_ts IS NOT NULL
        )
        SELECT
          cdr_id, caller_number, receiver_number,
          TIMESTAMP(call_start_time) AS call_start_time,
          DATE(call_start_time) AS call_date,
          EXTRACT(HOUR FROM call_start_time) AS call_hour,
          UPPER(TRIM(call_type)) AS call_type,
          CAST(call_duration_seconds AS INT64) AS call_duration_seconds,
          ROUND(CAST(call_cost AS FLOAT64), 2) AS call_cost,
          TRIM(cell_tower_id) AS cell_tower_id,
          ingestion_ts, source_file
        FROM deduped WHERE row_num = 1
    """,
    "stg_recharge": """
        CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_staging.stg_recharge` AS
        WITH deduped AS (
          SELECT *, ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY ingestion_ts DESC) AS row_num
          FROM `telecom-analytics-platform.telecom_raw.raw_recharge`
          WHERE ingestion_ts IS NOT NULL
        )
        SELECT
          transaction_id, customer_id,
          ROUND(CAST(amount AS FLOAT64), 2) AS amount,
          UPPER(TRIM(payment_method)) AS payment_method,
          TIMESTAMP(recharge_date) AS recharge_date,
          DATE(recharge_date) AS recharge_day,
          EXTRACT(HOUR FROM recharge_date) AS recharge_hour,
          UPPER(TRIM(status)) AS status,
          UPPER(TRIM(status)) = 'SUCCESS' AS is_success,
          ingestion_ts, source_file
        FROM deduped WHERE row_num = 1
    """,
}

DIMENSION_SQL = {
    "dim_customer": """
        CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_mart.dim_customer` AS
        SELECT
          FARM_FINGERPRINT(customer_id) AS customer_key,
          customer_id, full_name, first_name, last_name,
          email_masked, phone_masked, ssn_hash, address_masked,
          city, state, zip_code, plan_type, status, signup_date,
          DATE_DIFF(CURRENT_DATE(), signup_date, MONTH) AS tenure_months,
          CASE
            WHEN signup_date IS NULL THEN NULL
            WHEN DATE_DIFF(CURRENT_DATE(), signup_date, MONTH) < 6  THEN 'New'
            WHEN DATE_DIFF(CURRENT_DATE(), signup_date, MONTH) < 24 THEN 'Established'
            ELSE 'Loyal'
          END AS tenure_segment,
          status = 'ACTIVE' AS is_active,
          ingestion_ts,
          CURRENT_TIMESTAMP() AS dim_created_ts
        FROM `telecom-analytics-platform.telecom_staging.stg_customers`
    """,
    "dim_device": """
        CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_mart.dim_device` AS
        WITH base AS (
          SELECT *, DATE_DIFF(CURRENT_DATE(), activation_date, MONTH) AS device_age_months
          FROM `telecom-analytics-platform.telecom_staging.stg_devices`
        )
        SELECT
          FARM_FINGERPRINT(device_id) AS device_key,
          device_id, customer_id,
          FARM_FINGERPRINT(customer_id) AS customer_key,
          imei_hash, device_model, manufacturer, activation_date,
          device_age_months,
          CASE
            WHEN activation_date IS NULL     THEN NULL
            WHEN device_age_months < 12      THEN 'New'
            WHEN device_age_months < 36      THEN 'Mid-life'
            ELSE 'Aging'
          END AS device_age_segment,
          ingestion_ts,
          CURRENT_TIMESTAMP() AS dim_created_ts
        FROM base
    """,
    "dim_sim_card": """
        CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_mart.dim_sim_card` AS
        WITH base AS (
          SELECT *, DATE_DIFF(CURRENT_DATE(), activation_date, MONTH) AS activation_age_months
          FROM `telecom-analytics-platform.telecom_staging.stg_sim_cards`
        )
        SELECT
          FARM_FINGERPRINT(sim_id) AS sim_key,
          sim_id, customer_id,
          FARM_FINGERPRINT(customer_id) AS customer_key,
          iccid_hash, status, activation_date,
          status = 'ACTIVE'   AS is_active,
          status = 'INACTIVE' AS is_inactive,
          status = 'BLOCKED'  AS is_blocked,
          activation_age_months,
          CASE
            WHEN activation_date IS NULL          THEN NULL
            WHEN activation_age_months < 6        THEN 'New'
            WHEN activation_age_months < 24       THEN 'Established'
            ELSE 'Aged'
          END AS activation_segment,
          ingestion_ts,
          CURRENT_TIMESTAMP() AS dim_created_ts
        FROM base
    """,
}

FACT_SQL = {
    "fact_cdr": """
        CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_mart.fact_cdr` AS
        WITH caller   AS (SELECT customer_key, phone_masked FROM `telecom-analytics-platform.telecom_mart.dim_customer`),
             receiver AS (SELECT customer_key, phone_masked FROM `telecom-analytics-platform.telecom_mart.dim_customer`)
        SELECT
          FARM_FINGERPRINT(cdr.cdr_id) AS cdr_key,
          cdr.cdr_id,
          caller.customer_key   AS caller_customer_key,
          receiver.customer_key AS receiver_customer_key,
          cdr.caller_number, cdr.receiver_number,
          cdr.call_start_time, cdr.call_date, cdr.call_hour,
          cdr.call_type, cdr.call_duration_seconds,
          ROUND(cdr.call_duration_seconds / 60.0, 2) AS call_duration_minutes,
          cdr.call_cost, cdr.cell_tower_id,
          CASE
            WHEN cdr.call_hour BETWEEN 6  AND 11 THEN 'Morning'
            WHEN cdr.call_hour BETWEEN 12 AND 17 THEN 'Afternoon'
            WHEN cdr.call_hour BETWEEN 18 AND 21 THEN 'Evening'
            ELSE 'Night'
          END AS time_of_day,
          cdr.ingestion_ts
        FROM `telecom-analytics-platform.telecom_staging.stg_cdr` AS cdr
        LEFT JOIN caller   ON cdr.caller_number   = caller.phone_masked
        LEFT JOIN receiver ON cdr.receiver_number = receiver.phone_masked
    """,
    "fact_recharge": """
        CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_mart.fact_recharge` AS
        SELECT
          FARM_FINGERPRINT(r.transaction_id) AS recharge_key,
          r.transaction_id, r.customer_id,
          FARM_FINGERPRINT(r.customer_id) AS customer_key,
          r.amount, r.payment_method, r.recharge_date, r.recharge_day,
          r.recharge_hour, r.status, r.is_success,
          CASE
            WHEN r.recharge_hour BETWEEN 6  AND 11 THEN 'Morning'
            WHEN r.recharge_hour BETWEEN 12 AND 17 THEN 'Afternoon'
            WHEN r.recharge_hour BETWEEN 18 AND 21 THEN 'Evening'
            ELSE 'Night'
          END AS time_of_day,
          CASE
            WHEN r.amount < 20  THEN 'Low'
            WHEN r.amount < 50  THEN 'Medium'
            WHEN r.amount < 100 THEN 'High'
            ELSE 'Premium'
          END AS amount_band,
          c.plan_type, c.status AS customer_status, c.tenure_segment,
          r.ingestion_ts
        FROM `telecom-analytics-platform.telecom_staging.stg_recharge` AS r
        LEFT JOIN `telecom-analytics-platform.telecom_mart.dim_customer` AS c
          ON FARM_FINGERPRINT(r.customer_id) = c.customer_key
    """,
}


def bq_op(task_id: str, sql: str) -> BigQueryInsertJobOperator:
    return BigQueryInsertJobOperator(
        task_id=task_id,
        configuration={"query": {"query": sql, "useLegacySql": False}},
        project_id=PROJECT,
        location=REGION,
        gcp_conn_id="google_cloud_default",
    )


default_args = {
    "owner": "telecom-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="telecom_batch_pipeline",
    description="End-to-end telecom batch ingestion: raw -> staging -> mart",
    schedule="0 2 * * *",
    start_date=datetime(2026, 4, 22, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["telecom", "batch"],
) as dag:

    with TaskGroup("ingest_raw") as ingest_raw:
        for job in INGEST_JOBS:
            cmd = (
                f"python /home/airflow/gcs/dags/{job['module'].replace('.', '/')}.py"
                f" --input_pattern={job['input']}"
                f" --output_table={job['table']}"
                f" --dead_letter_path={DL_BKT}"
                f" --runner=DataflowRunner"
                f" --project={PROJECT}"
                f" --region={REGION}"
                f" --temp_location={TEMP}"
                f" --staging_location={STAGING}"
                f" --job_name={job['name']}-{{{{ ds_nodash }}}}"
            )
            BashOperator(
                task_id=f"ingest_{job['name']}",
                bash_command=cmd,
                execution_timeout=timedelta(hours=3),
                do_xcom_push=False,
            )

    with TaskGroup("staging") as staging:
        for tid, sql in STAGING_SQL.items():
            bq_op(tid, sql)

    with TaskGroup("dimensions") as dimensions:
        for tid, sql in DIMENSION_SQL.items():
            bq_op(tid, sql)

    with TaskGroup("facts") as facts:
        for tid, sql in FACT_SQL.items():
            bq_op(tid, sql)

    ingest_raw >> staging >> dimensions >> facts

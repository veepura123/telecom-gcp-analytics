CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_staging.stg_cdr` AS

WITH deduped AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY cdr_id ORDER BY ingestion_ts DESC) AS row_num
  FROM `telecom-analytics-platform.telecom_raw.raw_cdr`
  WHERE ingestion_ts IS NOT NULL
)

SELECT
  cdr_id,
  caller_number,
  receiver_number,
  TIMESTAMP(call_start_time)          AS call_start_time,
  DATE(call_start_time)               AS call_date,
  EXTRACT(HOUR FROM call_start_time)  AS call_hour,
  UPPER(TRIM(call_type))              AS call_type,
  CAST(call_duration_seconds AS INT64) AS call_duration_seconds,
  ROUND(CAST(call_cost AS FLOAT64), 2) AS call_cost,
  TRIM(cell_tower_id)                 AS cell_tower_id,
  ingestion_ts,
  source_file
FROM deduped
WHERE row_num = 1

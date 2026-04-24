CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_mart.fact_cdr` AS

WITH caller AS (
  SELECT customer_key, phone_masked
  FROM `telecom-analytics-platform.telecom_mart.dim_customer`
),

receiver AS (
  SELECT customer_key, phone_masked
  FROM `telecom-analytics-platform.telecom_mart.dim_customer`
)

SELECT
  -- surrogate key
  FARM_FINGERPRINT(cdr.cdr_id)            AS cdr_key,

  -- natural key
  cdr.cdr_id,

  -- foreign keys
  caller.customer_key                     AS caller_customer_key,
  receiver.customer_key                   AS receiver_customer_key,

  -- masked identifiers
  cdr.caller_number,
  cdr.receiver_number,

  -- call attributes
  cdr.call_start_time,
  cdr.call_date,
  cdr.call_hour,
  cdr.call_type,
  cdr.call_duration_seconds,
  ROUND(cdr.call_duration_seconds / 60.0, 2) AS call_duration_minutes,
  cdr.call_cost,
  cdr.cell_tower_id,

  -- time of day band
  CASE
    WHEN cdr.call_hour BETWEEN 6  AND 11 THEN 'Morning'
    WHEN cdr.call_hour BETWEEN 12 AND 17 THEN 'Afternoon'
    WHEN cdr.call_hour BETWEEN 18 AND 21 THEN 'Evening'
    ELSE 'Night'
  END                                     AS time_of_day,

  -- metadata
  cdr.ingestion_ts

FROM `telecom-analytics-platform.telecom_staging.stg_cdr` AS cdr
LEFT JOIN caller   ON cdr.caller_number   = caller.phone_masked
LEFT JOIN receiver ON cdr.receiver_number = receiver.phone_masked

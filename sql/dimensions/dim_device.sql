CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_mart.dim_device` AS

WITH base AS (
  SELECT
    *,
    DATE_DIFF(CURRENT_DATE(), activation_date, MONTH) AS device_age_months
  FROM `telecom-analytics-platform.telecom_staging.stg_devices`
)

SELECT
  -- surrogate key
  FARM_FINGERPRINT(device_id)                        AS device_key,

  -- natural keys
  device_id,
  customer_id,
  FARM_FINGERPRINT(customer_id)                      AS customer_key,

  -- identity (masked)
  imei_hash,

  -- device attributes
  device_model,
  manufacturer,
  activation_date,

  -- age bands
  device_age_months,
  CASE
    WHEN activation_date IS NULL        THEN NULL
    WHEN device_age_months < 12         THEN 'New'
    WHEN device_age_months < 36         THEN 'Mid-life'
    ELSE 'Aging'
  END                                                AS device_age_segment,

  -- metadata
  ingestion_ts,
  CURRENT_TIMESTAMP()                                AS dim_created_ts

FROM base

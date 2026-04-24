CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_staging.stg_devices` AS

WITH deduped AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY device_id ORDER BY ingestion_ts DESC) AS row_num
  FROM `telecom-analytics-platform.telecom_raw.raw_devices`
  WHERE ingestion_ts IS NOT NULL
)

SELECT
  device_id,
  customer_id,
  imei_hash,
  UPPER(TRIM(device_model))  AS device_model,
  UPPER(TRIM(manufacturer))  AS manufacturer,
  activation_date,
  ingestion_ts,
  source_file
FROM deduped
WHERE row_num = 1

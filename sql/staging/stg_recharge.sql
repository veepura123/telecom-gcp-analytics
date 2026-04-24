CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_staging.stg_recharge` AS

WITH deduped AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY ingestion_ts DESC) AS row_num
  FROM `telecom-analytics-platform.telecom_raw.raw_recharge`
  WHERE ingestion_ts IS NOT NULL
)

SELECT
  transaction_id,
  customer_id,
  ROUND(CAST(amount AS FLOAT64), 2)    AS amount,
  UPPER(TRIM(payment_method))          AS payment_method,
  TIMESTAMP(recharge_date)             AS recharge_date,
  DATE(recharge_date)                  AS recharge_day,
  EXTRACT(HOUR FROM recharge_date)     AS recharge_hour,
  UPPER(TRIM(status))                  AS status,
  UPPER(TRIM(status)) = 'SUCCESS'      AS is_success,
  ingestion_ts,
  source_file
FROM deduped
WHERE row_num = 1

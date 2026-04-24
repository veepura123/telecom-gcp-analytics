CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_staging.stg_sim_cards` AS

WITH deduped AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY sim_id ORDER BY ingestion_ts DESC) AS row_num
  FROM `telecom-analytics-platform.telecom_raw.raw_sim_cards`
  WHERE ingestion_ts IS NOT NULL
)

SELECT
  sim_id,
  customer_id,
  iccid_hash,
  activation_date,
  UPPER(TRIM(status))     AS status,
  ingestion_ts,
  source_file
FROM deduped
WHERE row_num = 1

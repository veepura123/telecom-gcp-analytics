CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_mart.dim_sim_card` AS

WITH base AS (
  SELECT
    *,
    DATE_DIFF(CURRENT_DATE(), activation_date, MONTH) AS activation_age_months
  FROM `telecom-analytics-platform.telecom_staging.stg_sim_cards`
)

SELECT
  -- surrogate key
  FARM_FINGERPRINT(sim_id)                           AS sim_key,

  -- natural keys
  sim_id,
  customer_id,
  FARM_FINGERPRINT(customer_id)                      AS customer_key,

  -- identity (masked)
  iccid_hash,

  -- sim attributes
  status,
  activation_date,

  -- status flags (valid statuses: ACTIVE, INACTIVE, BLOCKED)
  status = 'ACTIVE'                                  AS is_active,
  status = 'INACTIVE'                                AS is_inactive,
  status = 'BLOCKED'                                 AS is_blocked,

  -- activation age bands
  activation_age_months,
  CASE
    WHEN activation_date IS NULL             THEN NULL
    WHEN activation_age_months < 6           THEN 'New'
    WHEN activation_age_months < 24          THEN 'Established'
    ELSE 'Aged'
  END                                                AS activation_segment,

  -- metadata
  ingestion_ts,
  CURRENT_TIMESTAMP()                                AS dim_created_ts

FROM base

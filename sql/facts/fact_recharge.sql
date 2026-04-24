CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_mart.fact_recharge` AS

SELECT
  -- surrogate key
  FARM_FINGERPRINT(r.transaction_id)         AS recharge_key,

  -- natural keys
  r.transaction_id,
  r.customer_id,
  FARM_FINGERPRINT(r.customer_id)            AS customer_key,

  -- recharge attributes
  r.amount,
  r.payment_method,
  r.recharge_date,
  r.recharge_day,
  r.recharge_hour,
  r.status,
  r.is_success,

  -- time of day band
  CASE
    WHEN r.recharge_hour BETWEEN 6  AND 11 THEN 'Morning'
    WHEN r.recharge_hour BETWEEN 12 AND 17 THEN 'Afternoon'
    WHEN r.recharge_hour BETWEEN 18 AND 21 THEN 'Evening'
    ELSE 'Night'
  END                                        AS time_of_day,

  -- amount band
  CASE
    WHEN r.amount < 20  THEN 'Low'
    WHEN r.amount < 50  THEN 'Medium'
    WHEN r.amount < 100 THEN 'High'
    ELSE 'Premium'
  END                                        AS amount_band,

  -- customer dimension attributes
  c.plan_type,
  c.status                                   AS customer_status,
  c.tenure_segment,

  -- metadata
  r.ingestion_ts

FROM `telecom-analytics-platform.telecom_staging.stg_recharge` AS r
LEFT JOIN `telecom-analytics-platform.telecom_mart.dim_customer` AS c
  ON FARM_FINGERPRINT(r.customer_id) = c.customer_key

CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_mart.dim_customer` AS

SELECT
  -- surrogate key
  FARM_FINGERPRINT(customer_id)   AS customer_key,

  -- natural key
  customer_id,

  -- identity (masked)
  full_name,
  first_name,
  last_name,
  email_masked,
  phone_masked,
  ssn_hash,

  -- location
  address_masked,
  city,
  state,
  zip_code,

  -- plan attributes
  plan_type,
  status,
  signup_date,

  -- tenure bands
  DATE_DIFF(CURRENT_DATE(), signup_date, MONTH)  AS tenure_months,
  CASE
    WHEN signup_date IS NULL                                         THEN NULL
    WHEN DATE_DIFF(CURRENT_DATE(), signup_date, MONTH) < 6          THEN 'New'
    WHEN DATE_DIFF(CURRENT_DATE(), signup_date, MONTH) < 24         THEN 'Established'
    ELSE 'Loyal'
  END                                            AS tenure_segment,

  -- active flag
  status = 'ACTIVE'                              AS is_active,

  -- metadata
  ingestion_ts,
  CURRENT_TIMESTAMP()                            AS dim_created_ts

FROM `telecom-analytics-platform.telecom_staging.stg_customers`

CREATE OR REPLACE TABLE `telecom-analytics-platform.telecom_staging.stg_customers` AS

WITH deduped AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY ingestion_ts DESC) AS row_num
  FROM `telecom-analytics-platform.telecom_raw.raw_customers`
  WHERE ingestion_ts IS NOT NULL
)

SELECT
  customer_id,
  TRIM(first_name)                                                            AS first_name,
  TRIM(last_name)                                                             AS last_name,
  NULLIF(TRIM(CONCAT(COALESCE(TRIM(first_name), ''), ' ', COALESCE(TRIM(last_name), ''))), '') AS full_name,
  LOWER(TRIM(email))                                                          AS email_masked,
  phone_number                                                                AS phone_masked,
  ssn                                                                         AS ssn_hash,
  address                                                                     AS address_masked,
  TRIM(city)                                                                  AS city,
  UPPER(TRIM(state))                                                          AS state,
  TRIM(zip_code)                                                              AS zip_code,
  signup_date,
  UPPER(TRIM(plan_type))                                                      AS plan_type,
  UPPER(TRIM(status))                                                         AS status,
  ingestion_ts,
  source_file
FROM deduped
WHERE row_num = 1

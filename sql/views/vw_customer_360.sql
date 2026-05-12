CREATE OR REPLACE VIEW `telecom-analytics-platform.telecom_mart.vw_customer_360` AS

WITH recharge_agg AS (
  SELECT
    customer_key,
    COUNT(*)                                      AS total_recharges,
    COUNT(CASE WHEN is_success THEN 1 END)        AS successful_recharges,
    SUM(CASE WHEN is_success THEN amount END)     AS total_spend,
    AVG(CASE WHEN is_success THEN amount END)     AS avg_recharge_amount,
    MAX(CASE WHEN is_success THEN recharge_date END) AS last_recharge_date
  FROM `telecom-analytics-platform.telecom_mart.fact_recharge`
  GROUP BY customer_key
),

call_agg AS (
  SELECT
    caller_customer_key                           AS customer_key,
    COUNT(*)                                      AS total_calls_made,
    SUM(call_duration_minutes)                    AS total_call_minutes,
    ROUND(AVG(call_duration_minutes), 2)          AS avg_call_duration_minutes,
    SUM(call_cost)                                AS total_call_cost,
    MAX(call_date)                                AS last_call_date
  FROM `telecom-analytics-platform.telecom_mart.fact_cdr`
  WHERE caller_customer_key IS NOT NULL
  GROUP BY caller_customer_key
),

sim_agg AS (
  SELECT
    customer_key,
    COUNT(*)                                      AS total_sims,
    COUNT(CASE WHEN is_active THEN 1 END)         AS active_sims,
    COUNT(CASE WHEN is_blocked THEN 1 END)        AS blocked_sims
  FROM `telecom-analytics-platform.telecom_mart.dim_sim_card`
  GROUP BY customer_key
),

device_agg AS (
  SELECT
    customer_key,
    COUNT(*)                                      AS total_devices,
    MIN(device_model)                             AS primary_device_model,
    MIN(manufacturer)                             AS primary_manufacturer
  FROM `telecom-analytics-platform.telecom_mart.dim_device`
  GROUP BY customer_key
)

SELECT
  -- customer identity
  c.customer_key,
  c.customer_id,
  c.full_name,
  c.email_masked,
  c.phone_masked,
  c.city,
  c.state,
  c.zip_code,

  -- plan & status
  c.plan_type,
  c.status,
  c.is_active,
  c.signup_date,
  c.tenure_months,
  c.tenure_segment,

  -- recharge summary
  COALESCE(r.total_recharges, 0)          AS total_recharges,
  COALESCE(r.successful_recharges, 0)     AS successful_recharges,
  COALESCE(r.total_spend, 0.0)            AS total_spend,
  COALESCE(r.avg_recharge_amount, 0.0)    AS avg_recharge_amount,
  r.last_recharge_date,
  DATE_DIFF(CURRENT_DATE(), r.last_recharge_date, DAY) AS days_since_last_recharge,

  -- call summary
  COALESCE(ca.total_calls_made, 0)        AS total_calls_made,
  COALESCE(ca.total_call_minutes, 0.0)    AS total_call_minutes,
  COALESCE(ca.avg_call_duration_minutes, 0.0) AS avg_call_duration_minutes,
  COALESCE(ca.total_call_cost, 0.0)       AS total_call_cost,
  ca.last_call_date,
  DATE_DIFF(CURRENT_DATE(), ca.last_call_date, DAY) AS days_since_last_call,

  -- device summary
  COALESCE(d.total_devices, 0)            AS total_devices,
  d.primary_device_model,
  d.primary_manufacturer,

  -- SIM summary
  COALESCE(s.total_sims, 0)              AS total_sims,
  COALESCE(s.active_sims, 0)            AS active_sims,
  COALESCE(s.blocked_sims, 0)           AS blocked_sims

FROM `telecom-analytics-platform.telecom_mart.dim_customer` AS c
LEFT JOIN recharge_agg  AS r  ON c.customer_key = r.customer_key
LEFT JOIN call_agg      AS ca ON c.customer_key = ca.customer_key
LEFT JOIN sim_agg       AS s  ON c.customer_key = s.customer_key
LEFT JOIN device_agg    AS d  ON c.customer_key = d.customer_key

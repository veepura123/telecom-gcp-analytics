CREATE OR REPLACE VIEW `telecom-analytics-platform.telecom_mart.vw_recharge_trends` AS

SELECT
  recharge_date,
  recharge_day,
  time_of_day,
  plan_type,
  payment_method,
  amount_band,
  tenure_segment,

  -- volume
  COUNT(*)                                        AS total_transactions,
  COUNT(CASE WHEN is_success THEN 1 END)          AS successful_transactions,
  COUNT(CASE WHEN NOT is_success THEN 1 END)      AS failed_transactions,
  ROUND(
    SAFE_DIVIDE(
      COUNT(CASE WHEN is_success THEN 1 END),
      COUNT(*)
    ) * 100, 2
  )                                               AS success_rate_pct,

  -- revenue
  ROUND(SUM(CASE WHEN is_success THEN amount END), 2)   AS total_revenue,
  ROUND(AVG(CASE WHEN is_success THEN amount END), 2)   AS avg_recharge_amount,
  MAX(CASE WHEN is_success THEN amount END)             AS max_recharge_amount,

  -- unique customers
  COUNT(DISTINCT customer_id)                     AS unique_customers

FROM `telecom-analytics-platform.telecom_mart.fact_recharge`
GROUP BY
  recharge_date,
  recharge_day,
  time_of_day,
  plan_type,
  payment_method,
  amount_band,
  tenure_segment

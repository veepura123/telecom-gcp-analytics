CREATE OR REPLACE VIEW `telecom-analytics-platform.telecom_mart.vw_churn_signals` AS

WITH last_recharge AS (
  SELECT
    customer_key,
    MAX(CASE WHEN is_success THEN recharge_date END)  AS last_successful_recharge,
    COUNT(CASE WHEN is_success THEN 1 END)            AS total_successful_recharges,
    COUNT(CASE WHEN NOT is_success THEN 1 END)        AS total_failed_recharges
  FROM `telecom-analytics-platform.telecom_mart.fact_recharge`
  GROUP BY customer_key
),

last_call AS (
  SELECT
    caller_customer_key                               AS customer_key,
    MAX(call_date)                                    AS last_call_date,
    COUNT(*)                                          AS total_calls
  FROM `telecom-analytics-platform.telecom_mart.fact_cdr`
  WHERE caller_customer_key IS NOT NULL
  GROUP BY caller_customer_key
),

sim_status AS (
  SELECT
    customer_key,
    COUNTIF(is_blocked)                               AS blocked_sims,
    COUNTIF(is_active)                                AS active_sims,
    COUNTIF(is_inactive)                              AS inactive_sims
  FROM `telecom-analytics-platform.telecom_mart.dim_sim_card`
  GROUP BY customer_key
)

SELECT
  c.customer_key,
  c.customer_id,
  c.full_name,
  c.phone_masked,
  c.plan_type,
  c.status,
  c.tenure_months,
  c.tenure_segment,

  -- recharge signals
  r.last_successful_recharge,
  DATE_DIFF(CURRENT_DATE(), r.last_successful_recharge, DAY) AS days_since_last_recharge,
  COALESCE(r.total_successful_recharges, 0)           AS total_successful_recharges,
  COALESCE(r.total_failed_recharges, 0)               AS total_failed_recharges,

  -- call signals
  ca.last_call_date,
  DATE_DIFF(CURRENT_DATE(), ca.last_call_date, DAY)   AS days_since_last_call,
  COALESCE(ca.total_calls, 0)                         AS total_calls,

  -- SIM signals
  COALESCE(s.blocked_sims, 0)                         AS blocked_sims,
  COALESCE(s.active_sims, 0)                          AS active_sims,
  COALESCE(s.inactive_sims, 0)                        AS inactive_sims,

  -- churn risk score (0–100): higher = higher risk
  LEAST(100, GREATEST(0,
    -- no recharge in 30+ days: +30 pts
    CASE WHEN DATE_DIFF(CURRENT_DATE(), r.last_successful_recharge, DAY) > 30  THEN 30 ELSE 0 END +
    -- no call in 14+ days: +20 pts
    CASE WHEN DATE_DIFF(CURRENT_DATE(), ca.last_call_date, DAY) > 14           THEN 20 ELSE 0 END +
    -- has blocked SIM: +25 pts
    CASE WHEN COALESCE(s.blocked_sims, 0) > 0                                  THEN 25 ELSE 0 END +
    -- customer status not active: +15 pts
    CASE WHEN c.status != 'ACTIVE'                                              THEN 15 ELSE 0 END +
    -- new customer (tenure < 3 months): +10 pts
    CASE WHEN c.tenure_months < 3                                               THEN 10 ELSE 0 END
  ))                                                  AS churn_risk_score,

  -- churn risk label
  CASE
    WHEN LEAST(100, GREATEST(0,
      CASE WHEN DATE_DIFF(CURRENT_DATE(), r.last_successful_recharge, DAY) > 30  THEN 30 ELSE 0 END +
      CASE WHEN DATE_DIFF(CURRENT_DATE(), ca.last_call_date, DAY) > 14           THEN 20 ELSE 0 END +
      CASE WHEN COALESCE(s.blocked_sims, 0) > 0                                  THEN 25 ELSE 0 END +
      CASE WHEN c.status != 'ACTIVE'                                              THEN 15 ELSE 0 END +
      CASE WHEN c.tenure_months < 3                                               THEN 10 ELSE 0 END
    )) >= 60 THEN 'High'
    WHEN LEAST(100, GREATEST(0,
      CASE WHEN DATE_DIFF(CURRENT_DATE(), r.last_successful_recharge, DAY) > 30  THEN 30 ELSE 0 END +
      CASE WHEN DATE_DIFF(CURRENT_DATE(), ca.last_call_date, DAY) > 14           THEN 20 ELSE 0 END +
      CASE WHEN COALESCE(s.blocked_sims, 0) > 0                                  THEN 25 ELSE 0 END +
      CASE WHEN c.status != 'ACTIVE'                                              THEN 15 ELSE 0 END +
      CASE WHEN c.tenure_months < 3                                               THEN 10 ELSE 0 END
    )) >= 30 THEN 'Medium'
    ELSE 'Low'
  END                                                 AS churn_risk_label

FROM `telecom-analytics-platform.telecom_mart.dim_customer` AS c
LEFT JOIN last_recharge AS r  ON c.customer_key = r.customer_key
LEFT JOIN last_call     AS ca ON c.customer_key = ca.customer_key
LEFT JOIN sim_status    AS s  ON c.customer_key = s.customer_key

CREATE OR REPLACE VIEW `telecom-analytics-platform.telecom_mart.vw_cdr_daily_summary` AS

SELECT
  call_date,
  call_type,
  time_of_day,

  -- volume
  COUNT(*)                                        AS total_calls,
  COUNT(DISTINCT caller_number)                   AS unique_callers,
  COUNT(DISTINCT receiver_number)                 AS unique_receivers,
  COUNT(DISTINCT cell_tower_id)                   AS active_towers,

  -- duration
  SUM(call_duration_minutes)                      AS total_duration_minutes,
  ROUND(AVG(call_duration_minutes), 2)            AS avg_duration_minutes,
  MAX(call_duration_minutes)                      AS max_duration_minutes,

  -- cost
  ROUND(SUM(call_cost), 2)                        AS total_call_cost,
  ROUND(AVG(call_cost), 2)                        AS avg_call_cost

FROM `telecom-analytics-platform.telecom_mart.fact_cdr`
GROUP BY
  call_date,
  call_type,
  time_of_day

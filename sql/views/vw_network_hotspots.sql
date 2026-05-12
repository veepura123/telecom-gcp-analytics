CREATE OR REPLACE VIEW `telecom-analytics-platform.telecom_mart.vw_network_hotspots` AS

SELECT
  cell_tower_id,
  call_date,
  call_type,
  time_of_day,

  -- volume
  COUNT(*)                                        AS total_calls,
  COUNT(DISTINCT caller_number)                   AS unique_callers,

  -- duration
  ROUND(SUM(call_duration_minutes), 2)            AS total_duration_minutes,
  ROUND(AVG(call_duration_minutes), 2)            AS avg_duration_minutes,

  -- cost
  ROUND(SUM(call_cost), 2)                        AS total_call_cost,

  -- peak hour on this tower for this date (using APPROX — fast over large data)
  APPROX_TOP_COUNT(call_hour, 1)[OFFSET(0)].value AS peak_hour,

  -- load rank across all towers for the day (dense rank by total_calls desc)
  DENSE_RANK() OVER (
    PARTITION BY call_date
    ORDER BY COUNT(*) DESC
  )                                               AS daily_load_rank

FROM `telecom-analytics-platform.telecom_mart.fact_cdr`
WHERE cell_tower_id IS NOT NULL
GROUP BY
  cell_tower_id,
  call_date,
  call_type,
  time_of_day

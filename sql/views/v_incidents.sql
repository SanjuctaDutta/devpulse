-- Dashboard: one row per incident (a "new" alert plus all its "update" rows).
CREATE OR REPLACE VIEW `${PROJECT}.devpulse.v_incidents` AS
SELECT
  alert_id,
  ANY_VALUE(rule) AS rule,
  ANY_VALUE(repo_name) AS repo_name,
  ANY_VALUE(area) AS area,
  MIN(window_start) AS first_seen,
  MAX(window_end) AS last_updated,
  MAX(report_count) AS peak_reports,
  ANY_VALUE(baseline HAVING MIN window_start) AS normal_level,
  ARRAY_CONCAT_AGG(top_summaries ORDER BY window_start LIMIT 1) AS example_reports,
  COUNTIF(status = 'update') AS updates,
  MAX(window_end) >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 MINUTE) AS is_active
FROM `${PROJECT}.devpulse.alerts`
GROUP BY alert_id;

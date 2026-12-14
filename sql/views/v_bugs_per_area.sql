-- Dashboard: bug reports per repo and area, per 5-minute step (latest pane wins).
-- Replace ${PROJECT} with your project id (the Makefile does this for you).
CREATE OR REPLACE VIEW `${PROJECT}.devpulse.v_bugs_per_area` AS
SELECT
  window_end,
  repo_name,
  area,
  bug_count,
  baseline,
  SAFE_DIVIDE(bug_count, baseline) AS ratio_to_normal
FROM `${PROJECT}.devpulse.window_aggregates`
WHERE window_end >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY repo_name, area, window_end ORDER BY bug_count DESC) = 1;

-- Dashboard: which projects have the angriest users this week.
CREATE OR REPLACE VIEW `${PROJECT}.devpulse.v_repo_mood` AS
SELECT
  repo_name,
  COUNT(*) AS posts,
  COUNTIF(type = 'bug') AS bug_reports,
  ROUND(AVG(sentiment), 2) AS avg_sentiment,
  ROUND(COUNTIF(sentiment < -0.3) / COUNT(*), 2) AS negative_share
FROM `${PROJECT}.devpulse.enriched_events`
WHERE created_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
GROUP BY repo_name
HAVING posts >= 20
ORDER BY avg_sentiment ASC;

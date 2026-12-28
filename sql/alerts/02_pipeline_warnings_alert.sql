-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- Databricks SQL alert "Pipeline Warnings (last hour)"
--   Alerts -> Create alert -> paste this query -> Run
--   Condition: COUNT(ISSUE_TYPE) > 0      Schedule: every hour at :58, America/Chicago (cron 0 58 * * * ?)
--   Notifications: your email; custom template from docs/alerts.md
-- One row per failed WARN data-quality rule, logged WARNING or silver record that failed its 3rd try (quarantine exhausted) of the last 60 minutes;
-- CHECK_QUERY is the SQL to paste into the SQL editor to investigate the row.
SELECT ISSUE_TYPE,
       SEVERITY,
       LAYER,
       OBJECT_NAME,
       date_format(from_utc_timestamp(DETECTED_AT, 'America/Chicago'), 'yyyy-MM-dd HH:mm') AS DETECTED_CST,
       RUN_ID,
       DETAIL,
       CHECK_QUERY
FROM retail_insights.metadata.v_pipeline_issues
WHERE DETECTED_AT > current_timestamp() - INTERVAL 60 MINUTES
  AND SEVERITY IN ('WARN', 'WARNING')
ORDER BY DETECTED_AT DESC

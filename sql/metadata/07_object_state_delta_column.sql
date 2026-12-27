-- =============================================================
-- object_state.watermark_column -> delta_column on an EXISTING workspace (run once, by hand, in the SQL Editor,
-- after 06_delta_column_watermark_ms.sql). A new workspace does not need this: 01_create_metadata_tables.sql
-- already creates the column as delta_column.
--
-- object_state: object_id, object_name, delta_column, watermark, last_load_date, last_loaded_run_id,
--               last_success_at, consecutive_failures, updated_at
-- Same name as object_config.delta_column: the delta column the watermark was taken from. A load stops if the two
-- no longer match (docs/stage-layer.md, "Changing the delta column"). Column mapping is already on (script 05).
-- Not re-runnable (a second run fails on "column not found", which does no harm).
-- =============================================================

ALTER TABLE retail_insights.metadata.object_state RENAME COLUMN watermark_column TO delta_column;
ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN delta_column COMMENT
  'Delta column the watermark was taken from: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE (a load stops if object_config.delta_column no longer matches)';

-- Check: columns in order, and the delta column matches object_config for every object
SELECT ordinal_position, column_name, data_type
FROM retail_insights.information_schema.columns
WHERE table_schema = 'metadata' AND table_name = 'object_state'
ORDER BY ordinal_position;

SELECT c.object_name, c.delta_column AS config_delta_column, s.delta_column AS state_delta_column,
       c.delta_column = s.delta_column AS matches, s.watermark, timestamp_millis(s.watermark) AS watermark_as_ts
FROM retail_insights.metadata.object_config c
JOIN retail_insights.metadata.object_state s USING (object_id)
ORDER BY c.object_id;

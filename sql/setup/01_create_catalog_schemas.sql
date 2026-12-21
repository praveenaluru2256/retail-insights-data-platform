-- =============================================================
-- 01_create_catalog_schemas.sql
-- Purpose : Create Unity Catalog structure for Retail Insights
-- Where   : Databricks SQL Editor (Serverless Starter Warehouse)
-- Safe to re-run: yes (IF NOT EXISTS)
-- Note    : Unity Catalog does not support ALTER CATALOG ... RENAME.
--           To rename, create the new catalog and drop the old one.
-- =============================================================

CREATE CATALOG IF NOT EXISTS retail_insights COMMENT 'Retail Insights - enterprise retail data engineering platform';

CREATE SCHEMA IF NOT EXISTS retail_insights.landing COMMENT 'Raw source files mirrored from S3 - stored in volumes';
-- Stage schemas are one per system of record (stage_salesforce, stage_workday, ...). They are created
-- from metadata.object_config by notebooks/stage/00_setup_stage_layer.py.
CREATE SCHEMA IF NOT EXISTS retail_insights.bronze  COMMENT 'Raw ingested Delta tables with ingestion metadata';
CREATE SCHEMA IF NOT EXISTS retail_insights.silver  COMMENT 'Cleansed, deduplicated, standardized Delta tables';
CREATE SCHEMA IF NOT EXISTS retail_insights.gold    COMMENT 'Dimensional model - facts, dimensions, aggregates';
CREATE SCHEMA IF NOT EXISTS retail_insights.metadata COMMENT 'Metadata framework - config, state, logs';

CREATE VOLUME IF NOT EXISTS retail_insights.landing.raw_files COMMENT 'Landing zone for source files - mirrors S3 raw layout';

-- ---------- Validation ----------
SELECT schema_name, comment
FROM retail_insights.information_schema.schemata
WHERE schema_name <> 'information_schema'
UNION ALL
SELECT concat('volume: ', volume_name), comment
FROM retail_insights.information_schema.volumes
ORDER BY 1;

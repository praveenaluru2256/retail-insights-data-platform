-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- 01_create_catalog_schemas.sql
-- Purpose : Create Unity Catalog structure for Retail Insights
-- Where   : Databricks SQL Editor (Serverless Starter Warehouse)
-- Safe to re-run: yes (IF NOT EXISTS)
-- Order   : 1) this file  2) sql/metadata/01, 02  3) sql/stage/<schema>/<table>.sql (one file per table)
-- Note    : Unity Catalog does not support ALTER CATALOG ... RENAME.
--           To rename, create the new catalog and drop the old one.
-- =============================================================

CREATE CATALOG IF NOT EXISTS retail_insights COMMENT 'Retail Insights - enterprise retail data engineering platform';

CREATE SCHEMA IF NOT EXISTS retail_insights.landing COMMENT 'Raw source files mirrored from S3 - stored in volumes';

-- Stage: one schema per system of record (= stage_ + lower(object_config.source_system)). A new source system needs
-- its schema added here (no DDL is run from code). Tables: sql/stage/<schema>/<table>.sql.
CREATE SCHEMA IF NOT EXISTS retail_insights.stage_salesforce    COMMENT 'Stage: deliveries from SALESFORCE - business columns as delivered (STRING) + LH columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.stage_salesforce_mc COMMENT 'Stage: deliveries from SALESFORCE_MC - business columns as delivered (STRING) + LH columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.stage_sap_s4hana    COMMENT 'Stage: deliveries from SAP_S4HANA - business columns as delivered (STRING) + LH columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.stage_sap_ariba     COMMENT 'Stage: deliveries from SAP_ARIBA - business columns as delivered (STRING) + LH columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.stage_workday       COMMENT 'Stage: deliveries from WORKDAY - business columns as delivered (STRING) + LH columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.stage_oracle_xstore COMMENT 'Stage: deliveries from ORACLE_XSTORE - business columns as delivered (STRING) + LH columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.stage_adyen         COMMENT 'Stage: deliveries from ADYEN - business columns as delivered (STRING) + LH columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.stage_manhattan_wms COMMENT 'Stage: deliveries from MANHATTAN_WMS - business columns as delivered (STRING) + LH columns';

-- Bronze: one schema per source system, mirroring stage (bronze_<system>.<table>)
CREATE SCHEMA IF NOT EXISTS retail_insights.bronze_salesforce    COMMENT 'Bronze: SALESFORCE tables - one row per business key (latest version, soft deletes), LH columns + business columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.bronze_salesforce_mc COMMENT 'Bronze: SALESFORCE_MC tables - one row per business key (latest version, soft deletes), LH columns + business columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.bronze_sap_s4hana    COMMENT 'Bronze: SAP_S4HANA tables - one row per business key (latest version, soft deletes), LH columns + business columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.bronze_sap_ariba     COMMENT 'Bronze: SAP_ARIBA tables - one row per business key (latest version, soft deletes), LH columns + business columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.bronze_workday       COMMENT 'Bronze: WORKDAY tables - one row per business key (latest version, soft deletes), LH columns + business columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.bronze_oracle_xstore COMMENT 'Bronze: ORACLE_XSTORE tables - one row per business key (latest version, soft deletes), LH columns + business columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.bronze_adyen         COMMENT 'Bronze: ADYEN tables - one row per business key (latest version, soft deletes), LH columns + business columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.bronze_manhattan_wms COMMENT 'Bronze: MANHATTAN_WMS tables - one row per business key (latest version, soft deletes), LH columns + business columns';

-- Silver: one schema per source system, mirroring stage and bronze (silver_<system>.<table>)
CREATE SCHEMA IF NOT EXISTS retail_insights.silver_salesforce    COMMENT 'Silver: SALESFORCE tables - typed, cleaned, business columns, SCD1 / SCD2 history, LH columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.silver_salesforce_mc COMMENT 'Silver: SALESFORCE_MC tables - typed, cleaned, business columns, SCD1 / SCD2 history, LH columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.silver_sap_s4hana    COMMENT 'Silver: SAP_S4HANA tables - typed, cleaned, business columns, SCD1 / SCD2 history, LH columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.silver_sap_ariba     COMMENT 'Silver: SAP_ARIBA tables - typed, cleaned, business columns, SCD1 / SCD2 history, LH columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.silver_workday       COMMENT 'Silver: WORKDAY tables - typed, cleaned, business columns, SCD1 / SCD2 history, LH columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.silver_oracle_xstore COMMENT 'Silver: ORACLE_XSTORE tables - typed, cleaned, business columns, SCD1 / SCD2 history, LH columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.silver_adyen         COMMENT 'Silver: ADYEN tables - typed, cleaned, business columns, SCD1 / SCD2 history, LH columns';
CREATE SCHEMA IF NOT EXISTS retail_insights.silver_manhattan_wms COMMENT 'Silver: MANHATTAN_WMS tables - typed, cleaned, business columns, SCD1 / SCD2 history, LH columns';

CREATE SCHEMA IF NOT EXISTS retail_insights.gold    COMMENT 'Gold: star schema for Power BI - dim_* and fact_* tables, vw_* KPI views';
CREATE SCHEMA IF NOT EXISTS retail_insights.metadata COMMENT 'Metadata framework - config, state, logs';

-- Landing volume: raw/ (new files), error/ (failed file checks), archive/ (loaded files) - same layout as S3
CREATE VOLUME IF NOT EXISTS retail_insights.landing.raw_files COMMENT 'Landing zone for source files - mirrors S3 raw/, error/, archive/ layout';

-- ---------- Validation ----------
-- Expected: 8 bronze_* schemas, default, gold, landing, metadata, 8 silver_* schemas, 8 stage_* schemas, volume raw_files
SELECT schema_name, comment
FROM retail_insights.information_schema.schemata
WHERE schema_name <> 'information_schema'
UNION ALL
SELECT concat('volume: ', volume_name), comment
FROM retail_insights.information_schema.volumes
ORDER BY 1;

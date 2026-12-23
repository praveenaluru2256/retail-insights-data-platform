-- =============================================================
-- phase2_landing_checks.sql
-- Purpose : Validate the generated source files in the landing volume (Phase 2)
-- Layout  : archive/<system>/YYYY/MM/DD/<object>.<ext> (ADR-020); the baseline delivery is dated 2025-12-31
-- Where   : Databricks SQL Editor (Serverless Starter Warehouse)
-- Expected values come from data_generator/_metadata/files.csv (seed 42).
-- =============================================================

-- 1. Files per area: archive/ 72 (65 history + 7 day-8) and error/ 5 deliberately bad files
SELECT split(replace(path, 'dbfs:/Volumes/retail_insights/landing/raw_files/', ''), '/')[0] AS area, count(*) AS files
FROM read_files('/Volumes/retail_insights/landing/raw_files/', format => 'binaryFile', recursiveFileLookup => true)
GROUP BY ALL ORDER BY area;

-- 2. Full-load row counts per entity
--    Expected: suppliers 40 | products 300 | stores 25 | customers 2005 | promotions 24
--              orders 12010 | order_items 27271 | payments 12000 | returns 1238 | inventory 7500
--    (customers +5 and orders +10 are deliberate duplicate rows for Silver to remove)
SELECT 'suppliers'   AS entity, count(*) AS row_count FROM read_files('/Volumes/retail_insights/landing/raw_files/archive/sap_ariba/2025/12/31/suppliers.csv',   format => 'csv', header => true)
UNION ALL SELECT 'products',    count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/archive/sap_s4hana/2025/12/31/products.json',    format => 'json')
UNION ALL SELECT 'stores',      count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/archive/workday/2025/12/31/stores.csv',      format => 'csv', header => true)
UNION ALL SELECT 'customers',   count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/archive/salesforce/2025/12/31/customers.csv',   format => 'csv', header => true)
UNION ALL SELECT 'promotions',  count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/archive/salesforce_mc/2025/12/31/promotions.json',  format => 'json')
UNION ALL SELECT 'orders',      count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/archive/oracle_xstore/2025/12/31/orders.parquet',      format => 'parquet')
UNION ALL SELECT 'order_items', count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/archive/oracle_xstore/2025/12/31/order_items.parquet', format => 'parquet')
UNION ALL SELECT 'payments',    count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/archive/adyen/2025/12/31/payments.csv',    format => 'csv', header => true)
UNION ALL SELECT 'returns',     count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/archive/oracle_xstore/2025/12/31/returns.json',     format => 'json')
UNION ALL SELECT 'inventory',   count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/archive/manhattan_wms/2025/12/31/inventory.csv',   format => 'csv', header => true)
ORDER BY entity;

-- 3. CDC operations per day for orders (the day = the archive folder date)
--    Expected (I/U/D): 01: 62/60/0 | 02: 41/43/2 | 03: 43/35/1 | 04: 49/26/1 | 05: 62/27/2 | 06: 47/26/2 | 07: 43/38/1
SELECT regexp_extract(_metadata.file_path, '/(\\d{4}/\\d{2}/\\d{2})/', 1) AS delivery_day, cdc_op, count(*) AS row_count
FROM read_files('/Volumes/retail_insights/landing/raw_files/archive/oracle_xstore/', format => 'parquet', recursiveFileLookup => true,
                pathGlobFilter => 'orders*.parquet')
WHERE cdc_op IS NOT NULL
GROUP BY ALL ORDER BY ALL;

-- 4. Customer CDC per day (inserts / updates / deletes)
--    Expected (I/U/D): 01: 12/15/0 | 02: 12/10/1 | 03: 6/11/0 | 04: 6/14/1 | 05: 8/13/0 | 06: 11/19/1 | 07: 10/16/0
SELECT regexp_extract(_metadata.file_path, '/(\\d{4}/\\d{2}/\\d{2})/', 1) AS delivery_day, cdc_op, count(*) AS row_count
FROM read_files('/Volumes/retail_insights/landing/raw_files/archive/salesforce/', format => 'csv', header => true, recursiveFileLookup => true)
WHERE cdc_op IS NOT NULL
GROUP BY ALL ORDER BY ALL;

-- 5. Peek at the dirty rows Silver will need to fix (Phase 5)
SELECT customer_id, email, signup_date
FROM read_files('/Volumes/retail_insights/landing/raw_files/archive/salesforce/2025/12/31/customers.csv', format => 'csv', header => true)
WHERE email IS NULL OR email <> lower(trim(email)) OR signup_date LIKE '%/%'
ORDER BY customer_id;

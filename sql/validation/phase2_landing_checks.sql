-- =============================================================
-- phase2_landing_checks.sql
-- Purpose : Validate generated source files in the landing volume (Phase 2)
-- Where   : Databricks SQL Editor (Serverless Starter Warehouse)
-- Expected values come from data_generator/_metadata/files.csv (seed 42).
-- =============================================================

-- 1. Files landed: 70 expected (65 valid + 5 deliberately bad)
LIST '/Volumes/retail_insights/landing/raw_files/raw/retail_pos/';

-- 2. Full-load row counts per entity
--    Expected: suppliers 40 | products 300 | stores 25 | customers 2005 | promotions 24
--              orders 12010 | order_items 27271 | payments 12000 | returns 1238 | inventory 7500
--    (customers +5 and orders +10 are deliberate duplicate rows for Silver to remove)
SELECT 'suppliers'   AS entity, count(*) AS row_count FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/retail_pos/suppliers/load_type=incremental/load_date=2025-12-31/',   format => 'csv', header => true)
UNION ALL SELECT 'products',    count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/retail_pos/products/load_type=incremental/load_date=2025-12-31/',    format => 'json')
UNION ALL SELECT 'stores',      count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/retail_pos/stores/load_type=incremental/load_date=2025-12-31/',      format => 'csv', header => true)
UNION ALL SELECT 'customers',   count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/retail_pos/customers/load_type=incremental/load_date=2025-12-31/',   format => 'csv', header => true)
UNION ALL SELECT 'promotions',  count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/retail_pos/promotions/load_type=incremental/load_date=2025-12-31/',  format => 'json')
UNION ALL SELECT 'orders',      count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/retail_pos/orders/load_type=incremental/load_date=2025-12-31/',      format => 'parquet')
UNION ALL SELECT 'order_items', count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/retail_pos/order_items/load_type=incremental/load_date=2025-12-31/', format => 'parquet')
UNION ALL SELECT 'payments',    count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/retail_pos/payments/load_type=incremental/load_date=2025-12-31/',    format => 'csv', header => true)
UNION ALL SELECT 'returns',     count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/retail_pos/returns/load_type=incremental/load_date=2025-12-31/',     format => 'json')
UNION ALL SELECT 'inventory',   count(*) FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/retail_pos/inventory/load_type=incremental/load_date=2025-12-31/',   format => 'csv', header => true)
ORDER BY entity;

-- 3. CDC operations per day for orders
--    pathGlobFilter skips the deliberately bad orders_20260102.csv in the same folder.
--    Expected (I/U/D): 01: 62/60/0 | 02: 41/43/2 | 03: 43/35/1 | 04: 49/26/1 | 05: 62/27/2 | 06: 47/26/2 | 07: 43/38/1
SELECT load_date, cdc_op, count(*) AS row_count
FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/retail_pos/orders/load_type=incremental/',
                format => 'parquet', pathGlobFilter => '*.parquet')
GROUP BY load_date, cdc_op
ORDER BY load_date, cdc_op;

-- 4. Customer CDC per day (inserts / updates / deletes)
--    Expected (I/U/D): 01: 12/15/0 | 02: 12/10/1 | 03: 6/11/0 | 04: 6/14/1 | 05: 8/13/0 | 06: 11/19/1 | 07: 10/16/0
--    pathGlobFilter skips customers_20260231.csv (invalid date, will go to error/).
SELECT load_date, cdc_op, count(*) AS row_count
FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/retail_pos/customers/load_type=incremental/',
                format => 'csv', header => true, pathGlobFilter => 'customers_202601[0-3][0-9].csv')
GROUP BY load_date, cdc_op
ORDER BY load_date, cdc_op;

-- 5. Peek at the dirty rows Silver will need to fix (Phase 5)
SELECT customer_id, email, signup_date
FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/retail_pos/customers/load_type=incremental/load_date=2025-12-31/', format => 'csv', header => true)
WHERE email IS NULL OR email <> lower(trim(email)) OR signup_date LIKE '%/%'
ORDER BY customer_id;

-- ShelfTruth Day 2: profiling the raw landing files with BigQuery external tables.
-- Every planted defect is found and reconciled against planted_defects.json.

-- 1. External table over the POS CSV files
CREATE OR REPLACE EXTERNAL TABLE `shelftruth.stg_shelftruth.ext_pos_sales` (
  business_date DATE, store_id STRING, item_id STRING, units_sold INT64, unit_price FLOAT64
)
OPTIONS (format = 'CSV',
         uris = ['gs://shelftruth-praveen-data/landing/pos_sales/*'],
         skip_leading_rows = 1);

-- 2. Reconcile planted POS defects (expect 11,298 duplicates and 2,269 bad rows)
WITH good AS (
  SELECT * FROM `shelftruth.stg_shelftruth.ext_pos_sales`
  WHERE item_id IS NOT NULL AND item_id != '' AND units_sold >= 0
),
copies AS (
  SELECT business_date, store_id, item_id, units_sold, unit_price, COUNT(*) AS n
  FROM good
  GROUP BY business_date, store_id, item_id, units_sold, unit_price
)
SELECT
  (SELECT COUNT(*) FROM `shelftruth.stg_shelftruth.ext_pos_sales`) AS total_rows,
  (SELECT SUM(n - 1) FROM copies WHERE n > 1) AS duplicate_rows,
  (SELECT COUNTIF(item_id IS NULL OR item_id = '') FROM `shelftruth.stg_shelftruth.ext_pos_sales`) AS missing_item_id,
  (SELECT COUNTIF(units_sold < 0) FROM `shelftruth.stg_shelftruth.ext_pos_sales`) AS negative_units;

-- 3. External table over the pick JSON files (both old and new column names)
CREATE OR REPLACE EXTERNAL TABLE `shelftruth.stg_shelftruth.ext_opd_picks` (
  pick_id STRING, order_id STRING, store_id STRING, item_id STRING,
  qty INT64, quantity INT64, pick_status STRING, picked_at STRING, substitute_item_id STRING
)
OPTIONS (format = 'NEWLINE_DELIMITED_JSON',
         uris = ['gs://shelftruth-praveen-data/landing/opd_picks/*']);

-- 4. Schema change: qty -> quantity on 2016-04-08
SELECT PARSE_DATE('%Y%m%d', SUBSTR(pick_id, 2, 8)) AS business_date,
       COUNTIF(qty IS NOT NULL) AS rows_using_qty,
       COUNTIF(quantity IS NOT NULL) AS rows_using_quantity
FROM `shelftruth.stg_shelftruth.ext_opd_picks`
WHERE PARSE_DATE('%Y%m%d', SUBSTR(pick_id, 2, 8)) BETWEEN DATE '2016-04-05' AND DATE '2016-04-11'
GROUP BY business_date ORDER BY business_date;

-- 5. Late file: 14 March picks arrived in the 16 March folder
SELECT _FILE_NAME AS file_path,
       MIN(PARSE_DATE('%Y%m%d', SUBSTR(pick_id, 2, 8))) AS business_date,
       COUNT(*) AS pick_rows
FROM `shelftruth.stg_shelftruth.ext_opd_picks`
WHERE _FILE_NAME LIKE '%dt=2016-03-16%'
GROUP BY file_path;

-- 6. Failed online picks by store (expect 7,207 in total)
SELECT store_id, COUNT(*) AS pick_lines,
       COUNTIF(pick_status != 'PICKED') AS not_found,
       ROUND(100 * COUNTIF(pick_status != 'PICKED') / COUNT(*), 2) AS not_found_pct
FROM `shelftruth.stg_shelftruth.ext_opd_picks`
GROUP BY store_id ORDER BY not_found_pct DESC;

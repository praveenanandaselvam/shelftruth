-- ShelfTruth Day 3: prove every row is accounted for, from raw file to BigQuery.
-- Expect balanced = true and staged_matches = true for all four feeds.
WITH staged AS (
  SELECT 'pos_sales' AS feed, COUNT(*) AS staged_rows FROM `shelftruth.stg_shelftruth.pos_sales`
  UNION ALL SELECT 'receipts',        COUNT(*) FROM `shelftruth.stg_shelftruth.receipts`
  UNION ALL SELECT 'onhand_snapshot', COUNT(*) FROM `shelftruth.stg_shelftruth.onhand_snapshot`
  UNION ALL SELECT 'opd_picks',       COUNT(*) FROM `shelftruth.stg_shelftruth.opd_picks`
),
audit AS (
  SELECT feed, SUM(rows_in) AS rows_in, SUM(rows_quarantined) AS quarantined,
         SUM(duplicates_removed) AS duplicates, SUM(rows_out) AS rows_out
  FROM `shelftruth.ops.load_audit`
  GROUP BY feed
)
SELECT a.feed, a.rows_in, a.quarantined, a.duplicates, a.rows_out, s.staged_rows,
       a.rows_in = a.quarantined + a.duplicates + a.rows_out AS balanced,
       a.rows_out = s.staged_rows AS staged_matches
FROM audit a JOIN staged s USING (feed)
ORDER BY a.feed;

-- Late file check: 14 March picks must be booked on 14 March (arrival 16 March).
SELECT business_date, arrival_date, COUNT(*) AS picks
FROM `shelftruth.stg_shelftruth.opd_picks`
WHERE business_date BETWEEN DATE '2016-03-13' AND DATE '2016-03-16'
GROUP BY business_date, arrival_date
ORDER BY business_date;

-- Why rows were rejected.
SELECT reject_reason, COUNT(*) AS rows_rejected
FROM `shelftruth.ops.quarantine_pos_sales`
GROUP BY reject_reason;

USE WAREHOUSE MODULE2;
USE DATABASE MODULE2_ETL;
USE SCHEMA gold;

-- ============================================================================
-- GOLD LOAD: FCT_SALES_PER_WEEK
-- Source : gold.FCT_SALES (aggregated) -> roll up to DIM_WEEK
-- Grain  : (WEEK_KY, ITEM_ID, LOCATION_ID)   <-- BUSINESS key, not surrogate
--          ITEM_KY / LOCATION_KY are attributes resolved as-of the latest
--          day in the week for the affected item/location. If DIM_ITEM /
--          DIM_LOCATION re-versions mid-week, the week still has exactly ONE
--          row per real-world item/location (summed across versions).
-- Pattern: SCOPED REBUILD
--          1. Identify weeks touched by today's FCT_SALES batch
--          2. DELETE those weeks from FCT_SALES_PER_WEEK
--          3. Re-INSERT from FCT_SALES grouped by the BUSINESS grain,
--             scoped to the affected weeks
-- Sign convention:
--          SLS_QTY / SLS_AMT / NET_SALES are SUM() of signed fact values,
--          so returns (negative) reduce the weekly totals.
--          RETURN_CNT is the count of return lines (RETURNED_FLG = TRUE).
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. Determine the set of WEEK_KY affected by today's FCT_SALES batch.
--    Catches both:
--      (a) rows with BATCH_ID = ds (newly loaded / updated today)
--      (b) rows whose SALES_DT moved to a different week today
--          (fct_sales_load bumps BATCH_ID on UPDATE, so both old and new
--           weeks are captured — the MERGE is what makes this safe.)
-- ----------------------------------------------------------------------------
CREATE OR REPLACE TEMPORARY TABLE TMP_FCT_WEEK_KEYS AS
SELECT DISTINCT d.WEEK_KY
FROM gold.FCT_SALES f
JOIN gold.DIM_DAY d
  ON d.DAY_KY = f.DAY_KY
WHERE f.BATCH_ID = DATE '{{ ds }}';

-- ----------------------------------------------------------------------------
-- 2. Delete the affected weeks from the aggregate (scoped rebuild).
-- ----------------------------------------------------------------------------
DELETE FROM gold.FCT_SALES_PER_WEEK
WHERE WEEK_KY IN (SELECT WEEK_KY FROM TMP_FCT_WEEK_KEYS);

-- ----------------------------------------------------------------------------
-- 3. Re-INSERT the aggregate for the affected weeks, grouped by BUSINESS key.
--
--    Two-level aggregation:
--      (a) inner: sum measures per (WEEK_KY, ITEM_ID, LOCATION_ID)
--      (b) outer: pick a single ITEM_KY / LOCATION_KY per group as an
--                 attribute — the surrogate that was current on the LATEST
--                 day of the week for that business key. This is the version
--                 a BI user expects to see when they drill into "which item
--                 was this" for the most recent activity.
-- ----------------------------------------------------------------------------
INSERT INTO gold.FCT_SALES_PER_WEEK (
    WEEK_KY, ITEM_ID, LOCATION_ID,
    ITEM_KY, LOCATION_KY,
    SLS_QTY, SLS_AMT, DISCOUNT, NET_SALES, RETURN_CNT,
    REC_INS_TS, REC_UPDT_TS, SRC_SYS_CD, BATCH_ID
)
WITH agg AS (
    SELECT
        d.WEEK_KY,
        f.ITEM_ID,
        f.LOCATION_ID,
        SUM(f.SLS_QTY)   AS SLS_QTY,
        SUM(f.SLS_AMT)   AS SLS_AMT,
        SUM(f.DISCOUNT)  AS DISCOUNT,
        SUM(f.NET_SALES) AS NET_SALES,
        SUM(CASE WHEN f.RETURNED_FLG THEN 1 ELSE 0 END)::NUMBER(38,0) AS RETURN_CNT,
        MAX(f.SALES_DT)  AS LAST_SALES_DT
    FROM gold.FCT_SALES f
    JOIN gold.DIM_DAY d
      ON d.DAY_KY = f.DAY_KY
    WHERE d.WEEK_KY IN (SELECT WEEK_KY FROM TMP_FCT_WEEK_KEYS)
    GROUP BY d.WEEK_KY, f.ITEM_ID, f.LOCATION_ID
),
latest AS (
    -- surrogate attribute: the ITEM_KY / LOCATION_KY current on the latest
    -- SALES_DT for this (WEEK_KY, ITEM_ID, LOCATION_ID).
    SELECT
        a.WEEK_KY, a.ITEM_ID, a.LOCATION_ID,
        f.ITEM_KY, f.LOCATION_KY,
        ROW_NUMBER() OVER (
            PARTITION BY a.WEEK_KY, a.ITEM_ID, a.LOCATION_ID
            ORDER BY f.SALES_DT DESC, f.SALES_KY DESC
        ) AS RN
    FROM agg a
    JOIN gold.FCT_SALES f
      ON f.ITEM_ID      = a.ITEM_ID
     AND f.LOCATION_ID  = a.LOCATION_ID
     AND f.SALES_DT     = a.LAST_SALES_DT
)
SELECT
    a.WEEK_KY,
    a.ITEM_ID,
    a.LOCATION_ID,
    l.ITEM_KY,
    l.LOCATION_KY,
    a.SLS_QTY,
    a.SLS_AMT,
    a.DISCOUNT,
    a.NET_SALES,
    a.RETURN_CNT,
    CURRENT_TIMESTAMP(),
    CURRENT_TIMESTAMP(),
    'DERIVED',
    DATE '{{ ds }}'
FROM agg a
LEFT JOIN latest l
       ON l.WEEK_KY     = a.WEEK_KY
      AND l.ITEM_ID     = a.ITEM_ID
      AND l.LOCATION_ID = a.LOCATION_ID
      AND l.RN          = 1;

-- ----------------------------------------------------------------------------
-- 4. Recon — distinct-group count invariant
--    FCT_SALES_PER_WEEK should have exactly one row per distinct
--    (WEEK_KY, ITEM_ID, LOCATION_ID) group present in FCT_SALES for the
--    affected weeks.  (Value-level recon lives in validate_recon.sql Check C.)
-- ----------------------------------------------------------------------------
INSERT INTO control.C_BATCH_RECON
    (BATCH_ID, SRC_FILE_NM, TARGET_TABLE, BRONZE_CNT, TMP_CNT, REJ_CNT, VARIANCE, STATUS)
WITH b AS (
    -- expected aggregate groups, from FCT_SALES
    SELECT COUNT(*) c FROM (
        SELECT d.WEEK_KY, f.ITEM_ID, f.LOCATION_ID
        FROM gold.FCT_SALES f
        JOIN gold.DIM_DAY d ON d.DAY_KY = f.DAY_KY
        WHERE d.WEEK_KY IN (SELECT WEEK_KY FROM TMP_FCT_WEEK_KEYS)
        GROUP BY d.WEEK_KY, f.ITEM_ID, f.LOCATION_ID
    )
),
t AS (
    -- actual aggregate rows, from FCT_SALES_PER_WEEK
    SELECT COUNT(*) c
    FROM gold.FCT_SALES_PER_WEEK
    WHERE WEEK_KY IN (SELECT WEEK_KY FROM TMP_FCT_WEEK_KEYS)
)
SELECT DATE '{{ ds }}', 'ALL_FILES', 'FCT_SALES_PER_WEEK',
       b.c, t.c, 0,
       b.c - t.c,
       CASE WHEN b.c = t.c THEN 'PASSED' ELSE 'FAILED' END
FROM b, t;
-- ----------------------------------------------------------------------------
-- 5. Cleanup
-- ----------------------------------------------------------------------------
DROP TABLE IF EXISTS TMP_FCT_WEEK_KEYS;
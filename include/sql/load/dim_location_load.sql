USE WAREHOUSE MODULE2;
USE DATABASE MODULE2_ETL;
USE SCHEMA gold;

-- ============================================================================
-- GOLD LOAD: DIM_LOCATION
-- Source : silver.TMP_STORE_MASTER
-- Parent : DIM_DISTRICT (DISTRICT_KY via DISTRICT_ID, CURR_FLG = TRUE)
-- SCD    : LOCATION_NAME -> SCD2
--          LOCATION_TYPE -> SCD2   (NEW — a store/outlet/warehouse
--                                    reclassification is historically meaningful)
--          ADDRESS_LINE  -> SCD1
--          parent DISTRICT_KY change -> SCD2 (treated as a close+open)
-- Dedup  : one row per LOCATION_ID from today's batch
-- KY     : LOCATION_KY is AUTOINCREMENT — never supplied in INSERT
--
-- Step order (SCD1 must run BEFORE SCD2 inserts so the SCD1 update never
-- touches a row that 3b just inserted):
--   1. build SRC  ->  2. SCD2 close  ->  3. SCD1 update
--   ->  4a. SCD2 open  ->  4b. new locations  ->  5. recon  ->  6. cleanup
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. Deduplicated today's source + resolved parent DISTRICT_KY.
--
--    LOCATION_TYPE is carried through the CTE and into the temp table.
--
--    NOTE on the inner JOIN to DIM_DISTRICT: a location whose DISTRICT_ID is
--    not present in DIM_DISTRICT (CURR_FLG = TRUE) is dropped here and never
--    reaches DIM_LOCATION. That is intentional (DISTRICT_KY is NOT NULL), but
--    it is a silent data-loss path. Step 5 reconciles source vs target counts
--    per batch so the drop is visible; if you see a non-zero variance there,
--    DIM_DISTRICT is missing a parent and must be loaded first.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE TEMPORARY TABLE TMP_DIM_LOCATION_SRC AS
WITH ranked AS (
    SELECT
        s.LOCATION_ID,
        s.LOCATION_NAME,
        s.ADDRESS_LINE,
        s.LOCATION_TYPE,
        s.DISTRICT_ID,
        ROW_NUMBER() OVER (
            PARTITION BY s.LOCATION_ID
            ORDER BY s._LOAD_TS DESC, s.LOCATION_ID DESC
        ) AS RN
    FROM silver.TMP_STORE_MASTER s
    WHERE s._BATCH_ID = DATE '{{ ds }}'
      AND s.LOCATION_ID IS NOT NULL
)
SELECT
    r.LOCATION_ID,
    r.LOCATION_NAME,
    r.ADDRESS_LINE,
    r.LOCATION_TYPE,          -- NEW: carried through
    d.DISTRICT_KY
FROM ranked r
JOIN gold.DIM_DISTRICT d
  ON d.DISTRICT_ID = r.DISTRICT_ID
 AND d.CURR_FLG    = TRUE
WHERE r.RN = 1
  -- Stale-batch guard: skip any location whose target history already
  -- contains a version effective AFTER this batch date.
  AND NOT EXISTS (
        SELECT 1
        FROM gold.DIM_LOCATION t
        WHERE t.LOCATION_ID    = r.LOCATION_ID
          AND t.EFF_FROM_DATE  > DATE '{{ ds }}'
  );

-- ----------------------------------------------------------------------------
-- 2. SCD2 close-out — close current rows whose LOCATION_NAME, LOCATION_TYPE,
--    or parent DISTRICT_KY changed.
-- ----------------------------------------------------------------------------
UPDATE gold.DIM_LOCATION tgt
SET
    EFF_TO_DATE = DATEADD('day', -1, DATE '{{ ds }}'),
    CURR_FLG    = FALSE,
    REC_UPDT_TS = CURRENT_TIMESTAMP(),
    BATCH_ID    = DATE '{{ ds }}'
FROM TMP_DIM_LOCATION_SRC src
WHERE tgt.LOCATION_ID = src.LOCATION_ID
  AND tgt.CURR_FLG    = TRUE
  AND (
        COALESCE(tgt.LOCATION_NAME, '') <> COALESCE(src.LOCATION_NAME, '')
     OR COALESCE(tgt.LOCATION_TYPE, '') <> COALESCE(src.LOCATION_TYPE, '')  -- NEW
     OR tgt.DISTRICT_KY <> src.DISTRICT_KY
  );

-- ----------------------------------------------------------------------------
-- 2b. Materialise the "just-closed by THIS batch" key set.
--     Replaces the fragile BATCH_ID = ds EXISTS in the old step 3a.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE TEMPORARY TABLE TMP_DIM_LOCATION_CLOSED AS
SELECT DISTINCT tgt.LOCATION_ID
FROM gold.DIM_LOCATION tgt
WHERE tgt.CURR_FLG    = FALSE
  AND tgt.EFF_TO_DATE = DATEADD('day', -1, DATE '{{ ds }}')
  AND tgt.BATCH_ID    = DATE '{{ ds }}';

-- ----------------------------------------------------------------------------
-- 3. SCD1 update — same name, type and parent, but ADDRESS_LINE changed.
--    Runs BEFORE 4a/4b so it never touches a row inserted by 4b.
-- ----------------------------------------------------------------------------
UPDATE gold.DIM_LOCATION tgt
SET
    ADDRESS_LINE = src.ADDRESS_LINE,
    REC_UPDT_TS  = CURRENT_TIMESTAMP(),
    BATCH_ID     = DATE '{{ ds }}'
FROM TMP_DIM_LOCATION_SRC src
WHERE tgt.LOCATION_ID = src.LOCATION_ID
  AND tgt.CURR_FLG    = TRUE
  AND COALESCE(tgt.LOCATION_NAME, '') = COALESCE(src.LOCATION_NAME, '')
  AND COALESCE(tgt.LOCATION_TYPE, '') = COALESCE(src.LOCATION_TYPE, '')
  AND tgt.DISTRICT_KY = src.DISTRICT_KY
  AND COALESCE(tgt.ADDRESS_LINE, '') <> COALESCE(src.ADDRESS_LINE, '');

-- ----------------------------------------------------------------------------
-- 4a. SCD2 open — insert a NEW history row for locations just closed.
-- ----------------------------------------------------------------------------
INSERT INTO gold.DIM_LOCATION (
    LOCATION_ID,
    LOCATION_NAME, ADDRESS_LINE, LOCATION_TYPE, DISTRICT_KY,
    REC_INS_TS, REC_UPDT_TS, SRC_SYS_CD, BATCH_ID,
    EFF_FROM_DATE, EFF_TO_DATE, CURR_FLG
)
SELECT
    src.LOCATION_ID,
    src.LOCATION_NAME,
    src.ADDRESS_LINE,
    src.LOCATION_TYPE,        -- NEW
    src.DISTRICT_KY,
    CURRENT_TIMESTAMP(),
    CURRENT_TIMESTAMP(),
    'TMP_STORE_MASTER',
    DATE '{{ ds }}',
    DATE '{{ ds }}',
    DATE '9999-12-31',
    TRUE
FROM TMP_DIM_LOCATION_SRC src
JOIN TMP_DIM_LOCATION_CLOSED c
  ON c.LOCATION_ID = src.LOCATION_ID
WHERE NOT EXISTS (
    SELECT 1
    FROM gold.DIM_LOCATION tgt
    WHERE tgt.LOCATION_ID = src.LOCATION_ID
      AND tgt.CURR_FLG    = TRUE
);

-- ----------------------------------------------------------------------------
-- 4b. New locations — never seen before. Insert as current row.
-- ----------------------------------------------------------------------------
INSERT INTO gold.DIM_LOCATION (
    LOCATION_ID,
    LOCATION_NAME, ADDRESS_LINE, LOCATION_TYPE, DISTRICT_KY,
    REC_INS_TS, REC_UPDT_TS, SRC_SYS_CD, BATCH_ID,
    EFF_FROM_DATE, EFF_TO_DATE, CURR_FLG
)
SELECT
    src.LOCATION_ID,
    src.LOCATION_NAME,
    src.ADDRESS_LINE,
    src.LOCATION_TYPE,       
    src.DISTRICT_KY,
    CURRENT_TIMESTAMP(),
    CURRENT_TIMESTAMP(),
    'TMP_STORE_MASTER',
    DATE '{{ ds }}',
    DATE '{{ ds }}',
    DATE '9999-12-31',
    TRUE
FROM TMP_DIM_LOCATION_SRC src
WHERE NOT EXISTS (
    SELECT 1
    FROM gold.DIM_LOCATION tgt
    WHERE tgt.LOCATION_ID = src.LOCATION_ID
);

-- ----------------------------------------------------------------------------
-- 5. Reconciliation guard — makes the inner-join drop in step 1 visible.
--    SOURCE_CNT = distinct LOCATION_IDs in silver for this batch.
--    RESOLVED_CNT = rows in TMP_DIM_LOCATION_SRC (post parent-join, post stale).
--    If SOURCE_CNT > RESOLVED_CNT, some locations were dropped — usually a
--    missing DIM_DISTRICT parent. Surface it; the orchestrator should fail.
-- ----------------------------------------------------------------------------
-- (Implement as a separate statement your orchestrator runs and asserts on,
--  e.g. RAISE if variance <> 0. Left commented as a template:)
--
-- SELECT
--     (SELECT COUNT(DISTINCT LOCATION_ID)
--        FROM silver.TMP_STORE_MASTER
--       WHERE _BATCH_ID = DATE '{{ ds }}')                    AS SOURCE_CNT,
--     (SELECT COUNT(*) FROM TMP_DIM_LOCATION_SRC)            AS RESOLVED_CNT;

-- ----------------------------------------------------------------------------
-- 6. Cleanup
-- ----------------------------------------------------------------------------
DROP TABLE IF EXISTS TMP_DIM_LOCATION_SRC;
DROP TABLE IF EXISTS TMP_DIM_LOCATION_CLOSED;
USE WAREHOUSE MODULE2;
USE DATABASE MODULE2_ETL;
USE SCHEMA gold;

-- ============================================================================
-- GOLD LOAD: FCT_INVENTORY
-- Source : silver.TMP_INVENTORY_MASTER
-- Business grain : (INVENTORY_DT, ITEM_ID, LOCATION_ID)   <-- MERGE key
-- Surrogates     : DAY_KY, ITEM_KY, LOCATION_KY resolved AS-OF INVENTORY_DT
--                  (attributes, not the key — DIM_ITEM / DIM_LOCATION are SCD2
--                  and ITEM_KY / LOCATION_KY change over time)
-- EFF_*          : borrowed from DIM_ITEM for the as-of date
-- Idempotency    : safe to reload a date even if its dims have re-versioned;
--                  the row is found by business key and the surrogates are updated
-- Rejects        : RI failures -> control.C_REJ_TABLE (SRC_ROW_NUM NULL —
--                  silver has no row-number; DETAILS:SRC_ROW_HASH is the retry key)
-- ============================================================================

-- 1. Staged fact rows with resolved dim FKs + RI flag
CREATE OR REPLACE TEMPORARY TABLE TMP_FCT_INVENTORY_STG AS
SELECT
    src.INVENTORY_DT,
    CAST(src.ITEM_ID     AS INT) AS ITEM_ID,       -- business key
    CAST(src.LOCATION_ID AS INT) AS LOCATION_ID,   -- business key
    src.STOCK_ON_HAND,
    src.IN_TRANSIT,
    i.EFF_FROM_DATE             AS SRC_EFF_FROM_DATE,
    i.EFF_TO_DATE               AS SRC_EFF_TO_DATE,
    src._SRC_FILE_NM            AS SRC_FILE_NM,
    src._ROW_HASH               AS SRC_ROW_HASH,
    CAST(NULL AS NUMBER)        AS SRC_ROW_NUM,
    d.DAY_KY,
    i.ITEM_KY,
    l.LOCATION_KY,
    (d.DAY_KY IS NULL OR i.ITEM_KY IS NULL OR l.LOCATION_KY IS NULL) AS RI_FAIL_FLG
FROM silver.TMP_INVENTORY_MASTER src
LEFT JOIN gold.DIM_DAY d
       ON d.CALENDAR_DT = src.INVENTORY_DT
LEFT JOIN gold.DIM_ITEM i
       ON i.ITEM_ID = src.ITEM_ID
      AND src.INVENTORY_DT BETWEEN i.EFF_FROM_DATE AND i.EFF_TO_DATE
LEFT JOIN gold.DIM_LOCATION l
       ON l.LOCATION_ID = src.LOCATION_ID
      AND src.INVENTORY_DT BETWEEN l.EFF_FROM_DATE AND l.EFF_TO_DATE
WHERE src._BATCH_ID = DATE '{{ ds }}';

-- 2. RI failures -> reject table
INSERT INTO control.C_REJ_TABLE
    (SRC_FILE_NM, BATCH_ID, TARGET_TABLE, REASON_CODE, REASON, DETAILS)
SELECT
    s.SRC_FILE_NM, DATE '{{ ds }}', 'FCT_INVENTORY',
    'REFERENTIAL_INTEGRITY_FAILURE',
    'DAY_KY / ITEM_KY / LOCATION_KY could not be resolved as-of INVENTORY_DT',
    OBJECT_CONSTRUCT(
        'INVENTORY_DT', s.INVENTORY_DT, 'ITEM_ID', s.ITEM_ID, 'LOCATION_ID', s.LOCATION_ID,
        'STOCK_ON_HAND', s.STOCK_ON_HAND, 'IN_TRANSIT', s.IN_TRANSIT,
        'DAY_KY', s.DAY_KY, 'ITEM_KY', s.ITEM_KY, 'LOCATION_KY', s.LOCATION_KY,
        'SRC_FILE_NM', s.SRC_FILE_NM, 'SRC_ROW_HASH', s.SRC_ROW_HASH
    )
FROM TMP_FCT_INVENTORY_STG s
WHERE s.RI_FAIL_FLG = TRUE;

-- 3. MERGE on business key — idempotent under dim re-versioning
MERGE INTO gold.FCT_INVENTORY t
USING (
    SELECT INVENTORY_DT, ITEM_ID, LOCATION_ID,
           DAY_KY, ITEM_KY, LOCATION_KY,
           STOCK_ON_HAND, IN_TRANSIT,
           SRC_EFF_FROM_DATE, SRC_EFF_TO_DATE
    FROM TMP_FCT_INVENTORY_STG
    WHERE RI_FAIL_FLG = FALSE
) s
ON  t.INVENTORY_DT = s.INVENTORY_DT
AND t.ITEM_ID      = s.ITEM_ID
AND t.LOCATION_ID  = s.LOCATION_ID

WHEN MATCHED AND (
        COALESCE(t.STOCK_ON_HAND, -1) <> COALESCE(s.STOCK_ON_HAND, -1)
     OR COALESCE(t.IN_TRANSIT,    -1) <> COALESCE(s.IN_TRANSIT,    -1)
     OR COALESCE(t.DAY_KY,        -1) <> COALESCE(s.DAY_KY,        -1)
     OR COALESCE(t.ITEM_KY,       -1) <> COALESCE(s.ITEM_KY,       -1)   -- surrogate drift
     OR COALESCE(t.LOCATION_KY,   -1) <> COALESCE(s.LOCATION_KY,   -1)   -- surrogate drift
     OR COALESCE(t.EFF_FROM_DATE, DATE '1900-01-01') <> COALESCE(s.SRC_EFF_FROM_DATE, DATE '1900-01-01')
     OR COALESCE(t.EFF_TO_DATE,   DATE '9999-12-31') <> COALESCE(s.SRC_EFF_TO_DATE,   DATE '9999-12-31')
) THEN UPDATE SET
    DAY_KY        = s.DAY_KY,
    ITEM_KY       = s.ITEM_KY,
    LOCATION_KY   = s.LOCATION_KY,
    STOCK_ON_HAND = s.STOCK_ON_HAND,
    IN_TRANSIT    = s.IN_TRANSIT,
    EFF_FROM_DATE = s.SRC_EFF_FROM_DATE,
    EFF_TO_DATE   = s.SRC_EFF_TO_DATE,
    REC_UPDT_TS   = CURRENT_TIMESTAMP(),
    BATCH_ID      = DATE '{{ ds }}',
    SRC_SYS_CD    = 'TMP_INVENTORY_MASTER'

WHEN NOT MATCHED THEN INSERT (
    INVENTORY_DT, ITEM_ID, LOCATION_ID,
    DAY_KY, ITEM_KY, LOCATION_KY,
    STOCK_ON_HAND, IN_TRANSIT,
    EFF_FROM_DATE, EFF_TO_DATE,
    REC_INS_TS, REC_UPDT_TS, SRC_SYS_CD, BATCH_ID
)
VALUES (
    s.INVENTORY_DT, s.ITEM_ID, s.LOCATION_ID,
    s.DAY_KY, s.ITEM_KY, s.LOCATION_KY,
    s.STOCK_ON_HAND, s.IN_TRANSIT,
    s.SRC_EFF_FROM_DATE, s.SRC_EFF_TO_DATE,
    CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), 'TMP_INVENTORY_MASTER', DATE '{{ ds }}'
);

-- 4. Recon — BRONZE = TMP + REJ (business-key grain, target-sourced)
INSERT INTO control.C_BATCH_RECON
    (BATCH_ID, SRC_FILE_NM, TARGET_TABLE, BRONZE_CNT, TMP_CNT, REJ_CNT, VARIANCE, STATUS)
WITH b AS (
    SELECT COUNT(*) c FROM (
        SELECT INVENTORY_DT, ITEM_ID, LOCATION_ID
        FROM silver.TMP_INVENTORY_MASTER
        WHERE _BATCH_ID = DATE '{{ ds }}'
        GROUP BY INVENTORY_DT, ITEM_ID, LOCATION_ID
    )
),
r AS (
    SELECT COUNT(*) c
    FROM control.C_REJ_TABLE
    WHERE BATCH_ID = DATE '{{ ds }}' AND TARGET_TABLE = 'FCT_INVENTORY'
),
t AS (
    -- count the TARGET, not the staging table, so MERGE-time failures surface
    SELECT COUNT(*) c
    FROM (
        SELECT INVENTORY_DT, ITEM_ID, LOCATION_ID
        FROM gold.FCT_INVENTORY
        WHERE BATCH_ID = DATE '{{ ds }}'
        GROUP BY INVENTORY_DT, ITEM_ID, LOCATION_ID
    )
)
SELECT DATE '{{ ds }}', 'ALL_FILES', 'FCT_INVENTORY',
       b.c, t.c, r.c,
       b.c - (t.c + r.c),
       CASE WHEN b.c = (t.c + r.c) THEN 'PASSED' ELSE 'FAILED' END
FROM b, r, t;

-- 5. Cleanup
DROP TABLE IF EXISTS TMP_FCT_INVENTORY_STG;
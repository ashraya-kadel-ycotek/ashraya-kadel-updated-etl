USE WAREHOUSE MODULE2;
USE DATABASE MODULE2_ETL;
USE SCHEMA gold;

-- ============================================================================
-- GOLD LOAD: FCT_PRICE
-- Source : silver.TMP_PRICE_MASTER
-- Business grain : (PRICE_DT, ITEM_ID, LOCATION_ID, EFF_FROM_DATE)   <-- MERGE key
--                  EFF_FROM_DATE is part of the grain because two price versions
--                  for the same item/location may share a PRICE_DT (silver PK is
--                  (ITEM_ID, LOCATION_ID, EFF_FROM_DATE)).
-- Surrogates     : DAY_KY, ITEM_KY, LOCATION_KY resolved AS-OF PRICE_DT
-- EFF_*          : price validity copied from silver (Meaning A)
-- Idempotency    : safe to reload a date even if its dims have re-versioned
-- Rejects        : RI failures -> control.C_REJ_TABLE (SRC_ROW_NUM NULL —
--                  DETAILS:SRC_ROW_HASH is the retry key)
-- ============================================================================

-- 1. Staged fact rows with resolved dim FKs + RI flag
CREATE OR REPLACE TEMPORARY TABLE TMP_FCT_PRICE_STG AS
SELECT
    src.PRICE_DT,
    CAST(src.ITEM_ID     AS INT) AS ITEM_ID,
    CAST(src.LOCATION_ID AS INT) AS LOCATION_ID,
    src.EFF_FROM_DATE,                          -- business key component
    src.UNIT_PRICE_AMT,
    src.EFF_TO_DATE             AS SRC_EFF_TO_DATE,
    src._SRC_FILE_NM            AS SRC_FILE_NM,
    src._ROW_HASH               AS SRC_ROW_HASH,
    CAST(NULL AS NUMBER)        AS SRC_ROW_NUM,
    d.DAY_KY,
    i.ITEM_KY,
    l.LOCATION_KY,
    (d.DAY_KY IS NULL OR i.ITEM_KY IS NULL OR l.LOCATION_KY IS NULL) AS RI_FAIL_FLG
FROM silver.TMP_PRICE_MASTER src
LEFT JOIN gold.DIM_DAY d
       ON d.CALENDAR_DT = src.PRICE_DT
LEFT JOIN gold.DIM_ITEM i
       ON i.ITEM_ID = src.ITEM_ID
      AND src.PRICE_DT BETWEEN i.EFF_FROM_DATE AND i.EFF_TO_DATE
LEFT JOIN gold.DIM_LOCATION l
       ON l.LOCATION_ID = src.LOCATION_ID
      AND src.PRICE_DT BETWEEN l.EFF_FROM_DATE AND l.EFF_TO_DATE
WHERE src._BATCH_ID = DATE '{{ ds }}';

-- 2. RI failures -> reject table
INSERT INTO control.C_REJ_TABLE
    (SRC_FILE_NM, BATCH_ID, TARGET_TABLE, REASON_CODE, REASON, DETAILS)
SELECT
    s.SRC_FILE_NM, DATE '{{ ds }}', 'FCT_PRICE',
    'REFERENTIAL_INTEGRITY_FAILURE',
    'DAY_KY / ITEM_KY / LOCATION_KY could not be resolved as-of PRICE_DT',
    OBJECT_CONSTRUCT(
        'PRICE_DT', s.PRICE_DT, 'ITEM_ID', s.ITEM_ID, 'LOCATION_ID', s.LOCATION_ID,
        'UNIT_PRICE_AMT', s.UNIT_PRICE_AMT,
        'EFF_FROM_DATE', s.EFF_FROM_DATE, 'EFF_TO_DATE', s.SRC_EFF_TO_DATE,
        'DAY_KY', s.DAY_KY, 'ITEM_KY', s.ITEM_KY, 'LOCATION_KY', s.LOCATION_KY,
        'SRC_FILE_NM', s.SRC_FILE_NM, 'SRC_ROW_HASH', s.SRC_ROW_HASH
    )
FROM TMP_FCT_PRICE_STG s
WHERE s.RI_FAIL_FLG = TRUE;

-- 3. MERGE on business key — idempotent under dim re-versioning
MERGE INTO gold.FCT_PRICE t
USING (
    SELECT PRICE_DT, ITEM_ID, LOCATION_ID, EFF_FROM_DATE,
           DAY_KY, ITEM_KY, LOCATION_KY,
           UNIT_PRICE_AMT, SRC_EFF_TO_DATE
    FROM TMP_FCT_PRICE_STG
    WHERE RI_FAIL_FLG = FALSE
) s
ON  t.PRICE_DT      = s.PRICE_DT
AND t.ITEM_ID       = s.ITEM_ID
AND t.LOCATION_ID   = s.LOCATION_ID
AND t.EFF_FROM_DATE = s.EFF_FROM_DATE

WHEN MATCHED AND (
        COALESCE(t.UNIT_PRICE_AMT, -1) <> COALESCE(s.UNIT_PRICE_AMT, -1)
     OR COALESCE(t.DAY_KY,      -1) <> COALESCE(s.DAY_KY,      -1)
     OR COALESCE(t.ITEM_KY,     -1) <> COALESCE(s.ITEM_KY,     -1)   -- surrogate drift
     OR COALESCE(t.LOCATION_KY, -1) <> COALESCE(s.LOCATION_KY, -1)   -- surrogate drift
     OR COALESCE(t.EFF_TO_DATE, DATE '9999-12-31') <> COALESCE(s.SRC_EFF_TO_DATE, DATE '9999-12-31')
) THEN UPDATE SET
    DAY_KY         = s.DAY_KY,
    ITEM_KY        = s.ITEM_KY,
    LOCATION_KY    = s.LOCATION_KY,
    UNIT_PRICE_AMT = s.UNIT_PRICE_AMT,
    EFF_TO_DATE    = s.SRC_EFF_TO_DATE,
    REC_UPDT_TS    = CURRENT_TIMESTAMP(),
    BATCH_ID       = DATE '{{ ds }}',
    SRC_SYS_CD     = 'TMP_PRICE_MASTER'

WHEN NOT MATCHED THEN INSERT (
    PRICE_DT, ITEM_ID, LOCATION_ID, EFF_FROM_DATE,
    DAY_KY, ITEM_KY, LOCATION_KY,
    UNIT_PRICE_AMT, EFF_TO_DATE,
    REC_INS_TS, REC_UPDT_TS, SRC_SYS_CD, BATCH_ID
)
VALUES (
    s.PRICE_DT, s.ITEM_ID, s.LOCATION_ID, s.EFF_FROM_DATE,
    s.DAY_KY, s.ITEM_KY, s.LOCATION_KY,
    s.UNIT_PRICE_AMT, s.SRC_EFF_TO_DATE,
    CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), 'TMP_PRICE_MASTER', DATE '{{ ds }}'
);

-- 4. Recon (point 2) — BRONZE = TMP + REJ
-- 4. Recon — BRONZE = TMP + REJ (business-key grain, target-sourced)
INSERT INTO control.C_BATCH_RECON
    (BATCH_ID, SRC_FILE_NM, TARGET_TABLE, BRONZE_CNT, TMP_CNT, REJ_CNT, VARIANCE, STATUS)
WITH b AS (
    SELECT COUNT(*) c FROM (
        SELECT PRICE_DT, ITEM_ID, LOCATION_ID, EFF_FROM_DATE
        FROM silver.TMP_PRICE_MASTER
        WHERE _BATCH_ID = DATE '{{ ds }}'
        GROUP BY PRICE_DT, ITEM_ID, LOCATION_ID, EFF_FROM_DATE
    )
),
r AS (
    SELECT COUNT(*) c
    FROM control.C_REJ_TABLE
    WHERE BATCH_ID = DATE '{{ ds }}' AND TARGET_TABLE = 'FCT_PRICE'
),
t AS (
    SELECT COUNT(*) c
    FROM (
        SELECT PRICE_DT, ITEM_ID, LOCATION_ID, EFF_FROM_DATE
        FROM gold.FCT_PRICE
        WHERE BATCH_ID = DATE '{{ ds }}'
        GROUP BY PRICE_DT, ITEM_ID, LOCATION_ID, EFF_FROM_DATE
    )
)
SELECT DATE '{{ ds }}', 'ALL_FILES', 'FCT_PRICE',
       b.c, t.c, r.c,
       b.c - (t.c + r.c),
       CASE WHEN b.c = (t.c + r.c) THEN 'PASSED' ELSE 'FAILED' END
FROM b, r, t;

-- 5. Cleanup
DROP TABLE IF EXISTS TMP_FCT_PRICE_STG;
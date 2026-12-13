USE WAREHOUSE MODULE2;
USE DATABASE MODULE2_ETL;

-- ============================================================================
-- 4. TMP_POS_SALES   (key: TRANSACTION_ID, TRANSACTION_LINE_NUMBER)
--
-- Reject rules run in order:
--   4.1 cast -> 4.2 null -> 4.3 return/discount semantics -> 4.4 dup -> 4.5 RI.
-- A bronze row is rejected ONCE, under the first rule that catches it.
-- Rules 4.2-4.5 skip any row already present in control.C_REJ_TABLE for this
-- batch (matched on SRC_FILE_NM + SRC_ROW_NUM, the same identity the recon uses).
--
-- Business rules (new columns DISCOUNT, NET_SALES, RETURNED_FLG):
--   * DISCOUNT must be >= 0 and <= |SLS_AMT|     -> else NEGATIVE_AMOUNT
--   * NET_SALES is read from bronze (source-authoritative)
--   * If SLS_QTY / SLS_AMT / NET_SALES are negative AND RETURNED_FLG = TRUE
--         -> legitimate return, allowed into TMP_POS_SALES
--   * If any of those are negative AND RETURNED_FLG = FALSE
--         -> rejected as NEGATIVE_WITHOUT_RETURN_FLG
-- ============================================================================

-- 4.0 Rerun safety: clear this batch's earlier rejects / recon for this table
DELETE FROM control.C_REJ_TABLE
WHERE BATCH_ID = DATE '{{ ds }}'
  AND TARGET_TABLE = 'TMP_POS_SALES';

DELETE FROM control.C_BATCH_RECON
WHERE BATCH_ID = DATE '{{ ds }}'
  AND TARGET_TABLE = 'TMP_POS_SALES';

-- 4.1 Type-cast failures
INSERT INTO control.C_REJ_TABLE
    (SRC_FILE_NM, BATCH_ID, TARGET_TABLE, REASON_CODE, REASON, DETAILS)
SELECT s.SRC_FILE_NM, DATE '{{ ds }}', 'TMP_POS_SALES',
       'TYPE_CAST_FAILURE',
       'TRANSACTION_LINE_NUMBER / SALES_DT / SLS_QTY / SLS_AMT / DISCOUNT / NET_SALES / RETURNED_FLG failed to cast',
       OBJECT_CONSTRUCT(s.*)
FROM bronze.STG_POS_SALES s
WHERE s.BATCH_ID = DATE '{{ ds }}'
  AND ( TRY_TO_NUMBER (s.TRANSACTION_LINE_NUMBER) IS NULL
     OR TRY_TO_DATE   (s.SALES_DT,'YYYY-MM-DD')   IS NULL
     OR TRY_TO_NUMBER (s.SLS_QTY)                 IS NULL
     OR TRY_TO_NUMBER (s.SLS_AMT)                 IS NULL
     OR TRY_TO_NUMBER (s.DISCOUNT)                IS NULL
     OR TRY_TO_NUMBER (s.NET_SALES)               IS NULL
     OR TRY_TO_BOOLEAN(s.RETURNED_FLG)            IS NULL );

-- 4.2 NULL required fields
INSERT INTO control.C_REJ_TABLE
    (SRC_FILE_NM, BATCH_ID, TARGET_TABLE, REASON_CODE, REASON, DETAILS)
SELECT s.SRC_FILE_NM, DATE '{{ ds }}', 'TMP_POS_SALES',
       'NULL_REQUIRED_FIELD', 'Required POS field is NULL',
       OBJECT_CONSTRUCT(s.*)
FROM bronze.STG_POS_SALES s
WHERE s.BATCH_ID = DATE '{{ ds }}'
  AND TRY_TO_NUMBER (s.TRANSACTION_LINE_NUMBER) IS NOT NULL
  AND TRY_TO_DATE   (s.SALES_DT,'YYYY-MM-DD')   IS NOT NULL
  AND TRY_TO_NUMBER (s.SLS_QTY)                 IS NOT NULL
  AND TRY_TO_NUMBER (s.SLS_AMT)                 IS NOT NULL
  AND TRY_TO_NUMBER (s.DISCOUNT)                IS NOT NULL
  AND TRY_TO_NUMBER (s.NET_SALES)               IS NOT NULL
  AND TRY_TO_BOOLEAN(s.RETURNED_FLG)            IS NOT NULL
  AND ( s.TRANSACTION_ID IS NULL OR s.TRANSACTION_LINE_NUMBER IS NULL
     OR s.SALES_DT IS NULL OR s.ITEM_ID IS NULL OR s.LOCATION_ID IS NULL
     OR s.CUSTOMER_ID IS NULL OR s.CUSTOMER_NAME IS NULL
     OR s.CUSTOMER_EMAIL IS NULL OR s.CUSTOMER_PHONE IS NULL
     OR s.SLS_QTY IS NULL OR s.SLS_AMT IS NULL
     OR s.DISCOUNT IS NULL OR s.NET_SALES IS NULL OR s.RETURNED_FLG IS NULL )
  AND NOT EXISTS (
      SELECT 1
      FROM control.C_REJ_TABLE r
      WHERE r.BATCH_ID     = DATE '{{ ds }}'
        AND r.TARGET_TABLE = 'TMP_POS_SALES'
        AND r.DETAILS:SRC_FILE_NM::VARCHAR = s.SRC_FILE_NM
        AND r.DETAILS:SRC_ROW_NUM::NUMBER  = s.SRC_ROW_NUM
  );

-- 4.3.a DISCOUNT out of range
INSERT INTO control.C_REJ_TABLE
    (SRC_FILE_NM, BATCH_ID, TARGET_TABLE, REASON_CODE, REASON, DETAILS)
SELECT s.SRC_FILE_NM, DATE '{{ ds }}', 'TMP_POS_SALES',
       'NEGATIVE_AMOUNT',
       'DISCOUNT negative or DISCOUNT exceeds gross sale (in magnitude)',
       OBJECT_CONSTRUCT(s.*)
FROM bronze.STG_POS_SALES s
WHERE s.BATCH_ID = DATE '{{ ds }}'
  AND TRY_TO_NUMBER(s.DISCOUNT) IS NOT NULL
  AND TRY_TO_NUMBER(s.SLS_AMT)  IS NOT NULL
  AND (
        TRY_TO_NUMBER(s.DISCOUNT) < 0
     OR TRY_TO_NUMBER(s.DISCOUNT) > ABS(TRY_TO_NUMBER(s.SLS_AMT))
  )
  AND NOT EXISTS (
      SELECT 1
      FROM control.C_REJ_TABLE r
      WHERE r.BATCH_ID     = DATE '{{ ds }}'
        AND r.TARGET_TABLE = 'TMP_POS_SALES'
        AND r.DETAILS:SRC_FILE_NM::VARCHAR = s.SRC_FILE_NM
        AND r.DETAILS:SRC_ROW_NUM::NUMBER  = s.SRC_ROW_NUM
  );

-- 4.3.b Negative amounts WITHOUT a return flag
INSERT INTO control.C_REJ_TABLE
    (SRC_FILE_NM, BATCH_ID, TARGET_TABLE, REASON_CODE, REASON, DETAILS)
SELECT s.SRC_FILE_NM, DATE '{{ ds }}', 'TMP_POS_SALES',
       'NEGATIVE_WITHOUT_RETURN_FLG',
       'SLS_QTY / SLS_AMT / NET_SALES negative but RETURNED_FLG = FALSE',
       OBJECT_CONSTRUCT(s.*)
FROM bronze.STG_POS_SALES s
WHERE s.BATCH_ID = DATE '{{ ds }}'
  AND TRY_TO_NUMBER (s.SLS_QTY)      IS NOT NULL
  AND TRY_TO_NUMBER (s.SLS_AMT)      IS NOT NULL
  AND TRY_TO_NUMBER (s.NET_SALES)    IS NOT NULL
  AND TRY_TO_BOOLEAN(s.RETURNED_FLG) IS NOT NULL
  AND TRY_TO_BOOLEAN(s.RETURNED_FLG) = FALSE
  AND ( TRY_TO_NUMBER(s.SLS_QTY)   < 0
     OR TRY_TO_NUMBER(s.SLS_AMT)   < 0
     OR TRY_TO_NUMBER(s.NET_SALES) < 0 )
  AND NOT EXISTS (
      SELECT 1
      FROM control.C_REJ_TABLE r
      WHERE r.BATCH_ID     = DATE '{{ ds }}'
        AND r.TARGET_TABLE = 'TMP_POS_SALES'
        AND r.DETAILS:SRC_FILE_NM::VARCHAR = s.SRC_FILE_NM
        AND r.DETAILS:SRC_ROW_NUM::NUMBER  = s.SRC_ROW_NUM
  );

-- 4.3.c Sign-consistency across SLS_QTY / SLS_AMT / NET_SALES
INSERT INTO control.C_REJ_TABLE
    (SRC_FILE_NM, BATCH_ID, TARGET_TABLE, REASON_CODE, REASON, DETAILS)
SELECT s.SRC_FILE_NM, DATE '{{ ds }}', 'TMP_POS_SALES',
       'NEGATIVE_AMOUNT',
       'SLS_QTY / SLS_AMT / NET_SALES signs inconsistent',
       OBJECT_CONSTRUCT(s.*)
FROM bronze.STG_POS_SALES s
WHERE s.BATCH_ID = DATE '{{ ds }}'
  AND TRY_TO_NUMBER(s.SLS_QTY)   IS NOT NULL
  AND TRY_TO_NUMBER(s.SLS_AMT)   IS NOT NULL
  AND TRY_TO_NUMBER(s.NET_SALES) IS NOT NULL
  AND NOT (
        (TRY_TO_NUMBER(s.SLS_QTY) >= 0
         AND TRY_TO_NUMBER(s.SLS_AMT) >= 0
         AND TRY_TO_NUMBER(s.NET_SALES) >= 0)
     OR (TRY_TO_NUMBER(s.SLS_QTY) <= 0
         AND TRY_TO_NUMBER(s.SLS_AMT) <= 0
         AND TRY_TO_NUMBER(s.NET_SALES) <= 0)
  )
  AND NOT EXISTS (
      SELECT 1
      FROM control.C_REJ_TABLE r
      WHERE r.BATCH_ID     = DATE '{{ ds }}'
        AND r.TARGET_TABLE = 'TMP_POS_SALES'
        AND r.DETAILS:SRC_FILE_NM::VARCHAR = s.SRC_FILE_NM
        AND r.DETAILS:SRC_ROW_NUM::NUMBER  = s.SRC_ROW_NUM
  );

-- 4.4 Duplicate business key within the batch
--     Rejects ALL copies of a duplicated key — both are bad.
--     The recon counts DISTINCT rejected keys, so 2 reject rows for the
--     same key still counts as 1 rejected source key.
INSERT INTO control.C_REJ_TABLE
    (SRC_FILE_NM, BATCH_ID, TARGET_TABLE, REASON_CODE, REASON, DETAILS)
SELECT s.SRC_FILE_NM, DATE '{{ ds }}', 'TMP_POS_SALES',
       'DUP_BUSINESS_KEY',
       '(TRANSACTION_ID, TRANSACTION_LINE_NUMBER) duplicated within batch',
       OBJECT_CONSTRUCT(s.*)
FROM bronze.STG_POS_SALES s
JOIN (
    SELECT TRANSACTION_ID, TRY_TO_NUMBER(TRANSACTION_LINE_NUMBER) AS LN
    FROM bronze.STG_POS_SALES
    WHERE BATCH_ID = DATE '{{ ds }}'
    GROUP BY 1,2 HAVING COUNT(*) > 1
) d ON  d.TRANSACTION_ID = s.TRANSACTION_ID
    AND d.LN = TRY_TO_NUMBER(s.TRANSACTION_LINE_NUMBER)
WHERE s.BATCH_ID = DATE '{{ ds }}'
  AND NOT EXISTS (
      SELECT 1
      FROM control.C_REJ_TABLE r
      WHERE r.BATCH_ID     = DATE '{{ ds }}'
        AND r.TARGET_TABLE = 'TMP_POS_SALES'
        AND r.DETAILS:SRC_FILE_NM::VARCHAR = s.SRC_FILE_NM
        AND r.DETAILS:SRC_ROW_NUM::NUMBER  = s.SRC_ROW_NUM
  );

-- 4.5 Referential integrity
INSERT INTO control.C_REJ_TABLE
    (SRC_FILE_NM, BATCH_ID, TARGET_TABLE, REASON_CODE, REASON, DETAILS)
SELECT s.SRC_FILE_NM, DATE '{{ ds }}', 'TMP_POS_SALES',
       'REFERENTIAL_INTEGRITY_FAILURE',
       'ITEM_ID or LOCATION_ID missing in dims',
       OBJECT_CONSTRUCT(s.*)
FROM bronze.STG_POS_SALES s
WHERE s.BATCH_ID = DATE '{{ ds }}'
  AND (
      NOT EXISTS (
          SELECT 1
          FROM silver.TMP_ITEM_MASTER i
          WHERE i.ITEM_ID = s.ITEM_ID
      )
      OR NOT EXISTS (
          SELECT 1
          FROM silver.TMP_STORE_MASTER st
          WHERE st.LOCATION_ID = s.LOCATION_ID
      )
  )
  AND NOT EXISTS (
      SELECT 1
      FROM control.C_REJ_TABLE r
      WHERE r.BATCH_ID     = DATE '{{ ds }}'
        AND r.TARGET_TABLE = 'TMP_POS_SALES'
        AND r.DETAILS:SRC_FILE_NM::VARCHAR = s.SRC_FILE_NM
        AND r.DETAILS:SRC_ROW_NUM::NUMBER  = s.SRC_ROW_NUM
  );

-- 4.6 MERGE valid POS sales
MERGE INTO silver.TMP_POS_SALES t
USING (
    SELECT
        s.TRANSACTION_ID,
        TRY_TO_NUMBER(s.TRANSACTION_LINE_NUMBER) AS TRANSACTION_LINE_NUMBER,
        TRY_TO_DATE(s.SALES_DT,'YYYY-MM-DD') AS SALES_DT,
        s.ITEM_ID, s.LOCATION_ID,
        s.CUSTOMER_ID, s.CUSTOMER_NAME, s.CUSTOMER_EMAIL, s.CUSTOMER_PHONE,
        TRY_TO_NUMBER(s.SLS_QTY)    AS SLS_QTY,
        TRY_TO_NUMBER(s.SLS_AMT)    AS SLS_AMT,
        TRY_TO_NUMBER(s.DISCOUNT)   AS DISCOUNT,
        TRY_TO_NUMBER(s.NET_SALES)  AS NET_SALES,
        TRY_TO_BOOLEAN(s.RETURNED_FLG) AS RETURNED_FLG,
        s.SRC_FILE_NM,
        MD5(
            COALESCE(s.TRANSACTION_ID,'')||'|'||
            TO_VARCHAR(TRY_TO_NUMBER(s.TRANSACTION_LINE_NUMBER))||'|'||
            TO_VARCHAR(TRY_TO_DATE(s.SALES_DT,'YYYY-MM-DD'))||'|'||
            COALESCE(s.ITEM_ID,'')||'|'||COALESCE(s.LOCATION_ID,'')||'|'||
            COALESCE(s.CUSTOMER_ID,'')||'|'||COALESCE(s.CUSTOMER_NAME,'')||'|'||
            COALESCE(s.CUSTOMER_EMAIL,'')||'|'||COALESCE(s.CUSTOMER_PHONE,'')||'|'||
            TO_VARCHAR(TRY_TO_NUMBER(s.SLS_QTY))||'|'||
            TO_VARCHAR(TRY_TO_NUMBER(s.SLS_AMT))||'|'||
            TO_VARCHAR(TRY_TO_NUMBER(s.DISCOUNT))||'|'||
            TO_VARCHAR(TRY_TO_NUMBER(s.NET_SALES))||'|'||
            TO_VARCHAR(TRY_TO_BOOLEAN(s.RETURNED_FLG))
        ) AS ROW_HASH
    FROM bronze.STG_POS_SALES s
    WHERE s.BATCH_ID = DATE '{{ ds }}'
      AND NOT EXISTS (
          SELECT 1
          FROM control.C_REJ_TABLE r
          WHERE r.BATCH_ID     = DATE '{{ ds }}'
            AND r.TARGET_TABLE = 'TMP_POS_SALES'
            AND r.DETAILS:SRC_FILE_NM::VARCHAR = s.SRC_FILE_NM
            AND r.DETAILS:SRC_ROW_NUM::NUMBER  = s.SRC_ROW_NUM
      )
) s
ON t.TRANSACTION_ID = s.TRANSACTION_ID
AND t.TRANSACTION_LINE_NUMBER = s.TRANSACTION_LINE_NUMBER
WHEN MATCHED AND t._ROW_HASH <> s.ROW_HASH THEN UPDATE SET
    SALES_DT       = s.SALES_DT,
    ITEM_ID        = s.ITEM_ID,
    LOCATION_ID    = s.LOCATION_ID,
    CUSTOMER_ID    = s.CUSTOMER_ID,
    CUSTOMER_NAME  = s.CUSTOMER_NAME,
    CUSTOMER_EMAIL = s.CUSTOMER_EMAIL,
    CUSTOMER_PHONE = s.CUSTOMER_PHONE,
    SLS_QTY        = s.SLS_QTY,
    SLS_AMT        = s.SLS_AMT,
    DISCOUNT       = s.DISCOUNT,
    NET_SALES      = s.NET_SALES,
    RETURNED_FLG   = s.RETURNED_FLG,
    _SRC_FILE_NM   = s.SRC_FILE_NM,
    _BATCH_ID      = DATE '{{ ds }}',
    _LOAD_TS       = CURRENT_TIMESTAMP(),
    _ROW_HASH      = s.ROW_HASH
WHEN NOT MATCHED THEN INSERT
    (TRANSACTION_ID, TRANSACTION_LINE_NUMBER, SALES_DT, ITEM_ID, LOCATION_ID,
     CUSTOMER_ID, CUSTOMER_NAME, CUSTOMER_EMAIL, CUSTOMER_PHONE,
     SLS_QTY, SLS_AMT, DISCOUNT, NET_SALES, RETURNED_FLG,
     _SRC_FILE_NM, _BATCH_ID, _LOAD_TS, _ROW_HASH)
VALUES
    (s.TRANSACTION_ID, s.TRANSACTION_LINE_NUMBER, s.SALES_DT, s.ITEM_ID, s.LOCATION_ID,
     s.CUSTOMER_ID, s.CUSTOMER_NAME, s.CUSTOMER_EMAIL, s.CUSTOMER_PHONE,
     s.SLS_QTY, s.SLS_AMT, s.DISCOUNT, s.NET_SALES, s.RETURNED_FLG,
     s.SRC_FILE_NM, DATE '{{ ds }}', CURRENT_TIMESTAMP(), s.ROW_HASH);

-- ----------------------------------------------------------------------------
-- 4.7 Recon — BRONZE = TMP + REJ at the BUSINESS-KEY grain.
--     * b counts distinct (TX, TRY_TO_NUMBER(LN)) in bronze.
--     * r counts DISTINCT (TX, LN) rejected — so multiple reject rows for
--       the same key (e.g. two copies of a DUP_BUSINESS_KEY) count as ONE
--       rejected source key.
--     * t counts distinct (TX, LN) in silver.
--     * VARIANCE = b - (t + r), so 0 means every source key is either
--       in silver or in rejects (never both, never neither).
-- ----------------------------------------------------------------------------
INSERT INTO control.C_BATCH_RECON
    (BATCH_ID, SRC_FILE_NM, TARGET_TABLE, BRONZE_CNT, TMP_CNT, REJ_CNT, VARIANCE, STATUS)
WITH b AS (
    SELECT COUNT(*) c FROM (
        SELECT DISTINCT
            TRANSACTION_ID,
            TRY_TO_NUMBER(TRANSACTION_LINE_NUMBER) AS LN
        FROM bronze.STG_POS_SALES
        WHERE BATCH_ID = DATE '{{ ds }}'
    )
),
r AS (
    SELECT COUNT(*) c FROM (
        SELECT DISTINCT
            DETAILS:TRANSACTION_ID::VARCHAR          AS TX,
            TRY_TO_NUMBER(DETAILS:TRANSACTION_LINE_NUMBER::VARCHAR) AS LN
        FROM control.C_REJ_TABLE
        WHERE BATCH_ID = DATE '{{ ds }}'
          AND TARGET_TABLE = 'TMP_POS_SALES'
    )
),
t AS (
    SELECT COUNT(*) c FROM (
        SELECT DISTINCT
            TRANSACTION_ID,
            TRANSACTION_LINE_NUMBER AS LN
        FROM silver.TMP_POS_SALES
        WHERE _BATCH_ID = DATE '{{ ds }}'
    )
)
SELECT DATE '{{ ds }}', 'ALL_FILES', 'TMP_POS_SALES',
       b.c, t.c, r.c,
       b.c - (t.c + r.c),
       CASE WHEN b.c = (t.c + r.c) THEN 'PASSED' ELSE 'FAILED' END
FROM b, r, t;
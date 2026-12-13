-- ============================================================================
-- validate_recon.sql
-- Net-sales reconciliation: silver -> gold daily -> gold weekly
--
-- Three checks, each writes a row to CONTROL.C_BATCH_RECON:
--   A. RECON:NET_SLS_FCT_VS_POS   daily net sales, reject-adjusted
--        SUM(NET_SALES) silver = SUM(NET_SALES) gold  +  SUM(NET_SALES rejected)
--   B. RECON:NET_SLS_BY_DATE      daily net sales grouped by SALES_DT
--        catches "right total, wrong dates" drift
--   C. RECON:NET_SLS_WEEKLY       gold fact -> gold week
--        SUM(NET_SALES) FCT_SALES = SUM(NET_SALES) FCT_SALES_PER_WEEK
--
-- Guards:
--   * reject-adjusted (a rejected row is not "missing" — it is accounted for)
--   * BRONZE_CNT > 0 (a 100%-reject batch must not pass trivially)
--   * date-grain (Check B) and week-grain (Check C) coverage
--
-- Idempotent on rerun: MERGE on (BATCH_ID, SRC_FILE_NM, TARGET_TABLE).
-- Self-contained: adds the value-recon columns to C_BATCH_RECON if missing.
-- Fails the DAG (1/0) if ANY of the three checks is FAILED.
-- ============================================================================

USE WAREHOUSE MODULE2;
USE DATABASE MODULE2_ETL;

-- --------------------------------------------------------------------------
-- 0) Idempotent schema extension for value recon.
-- --------------------------------------------------------------------------
ALTER TABLE MODULE2_ETL.CONTROL.C_BATCH_RECON ADD COLUMN IF NOT EXISTS CHECK_NAME     VARCHAR(200);
ALTER TABLE MODULE2_ETL.CONTROL.C_BATCH_RECON ADD COLUMN IF NOT EXISTS SOURCE_A_TABLE VARCHAR(200);
ALTER TABLE MODULE2_ETL.CONTROL.C_BATCH_RECON ADD COLUMN IF NOT EXISTS SOURCE_A_VAL   NUMBER(38,6);
ALTER TABLE MODULE2_ETL.CONTROL.C_BATCH_RECON ADD COLUMN IF NOT EXISTS SOURCE_B_TABLE VARCHAR(200);
ALTER TABLE MODULE2_ETL.CONTROL.C_BATCH_RECON ADD COLUMN IF NOT EXISTS SOURCE_B_VAL   NUMBER(38,6);
ALTER TABLE MODULE2_ETL.CONTROL.C_BATCH_RECON ADD COLUMN IF NOT EXISTS DIFF_VAL       NUMBER(38,6);

-- --------------------------------------------------------------------------
-- 1) CHECK A — daily net sales, reject-adjusted
--    silver.SUM(NET_SALES)  =  gold.SUM(NET_SALES)  +  rejected.SUM(NET_SALES)
-- --------------------------------------------------------------------------
MERGE INTO MODULE2_ETL.CONTROL.C_BATCH_RECON t
USING (
    WITH silver AS (
        SELECT
            COUNT(*)                       AS BRONZE_CNT,
            COALESCE(SUM(NET_SALES), 0)    AS NET_SUM
        FROM MODULE2_ETL.SILVER.TMP_POS_SALES
        WHERE _BATCH_ID = %(batch_id)s
    ),
    gold AS (
        SELECT
            COUNT(*)                       AS GOLD_CNT,
            COALESCE(SUM(NET_SALES), 0)    AS NET_SUM
        FROM MODULE2_ETL.GOLD.FCT_SALES
        WHERE BATCH_ID = %(batch_id)s
    ),
    rej AS (
        SELECT
            COUNT(*)                       AS REJ_CNT,
            COALESCE(SUM(TRY_TO_NUMBER(DETAILS:NET_SALES::VARCHAR)), 0) AS NET_SUM
        FROM MODULE2_ETL.CONTROL.C_REJ_TABLE
        WHERE BATCH_ID = %(batch_id)s
          AND TARGET_TABLE = 'FCT_SALES'
    )
    SELECT
        %(batch_id)s                AS BATCH_ID,
        'RECON:NET_SLS_FCT_VS_POS'  AS SRC_FILE_NM,
        'FCT_SALES / TMP_POS_SALES' AS TARGET_TABLE,
        s.BRONZE_CNT,
        g.GOLD_CNT                  AS TMP_CNT,
        r.REJ_CNT,
        (g.NET_SUM + r.NET_SUM) - s.NET_SUM AS VARIANCE,
        IFF(
            s.NET_SUM = (g.NET_SUM + r.NET_SUM)
            AND s.BRONZE_CNT > 0
            AND (g.GOLD_CNT + r.REJ_CNT) = s.BRONZE_CNT,
            'PASSED', 'FAILED'
        ) AS STATUS,
        'NET_SLS_FCT_VS_POS'        AS CHECK_NAME,
        'GOLD.FCT_SALES + REJ'      AS SOURCE_A_TABLE,
        (g.NET_SUM + r.NET_SUM)     AS SOURCE_A_VAL,
        'SILVER.TMP_POS_SALES'      AS SOURCE_B_TABLE,
        s.NET_SUM                   AS SOURCE_B_VAL,
        (g.NET_SUM + r.NET_SUM) - s.NET_SUM AS DIFF_VAL
    FROM silver s CROSS JOIN gold g CROSS JOIN rej r
) s
ON  t.BATCH_ID     = s.BATCH_ID
AND t.SRC_FILE_NM  = s.SRC_FILE_NM
AND t.TARGET_TABLE = s.TARGET_TABLE
WHEN MATCHED THEN UPDATE SET
    BRONZE_CNT     = s.BRONZE_CNT,
    TMP_CNT        = s.TMP_CNT,
    REJ_CNT        = s.REJ_CNT,
    VARIANCE       = s.VARIANCE,
    STATUS         = s.STATUS,
    CHECK_NAME     = s.CHECK_NAME,
    SOURCE_A_TABLE = s.SOURCE_A_TABLE,
    SOURCE_A_VAL   = s.SOURCE_A_VAL,
    SOURCE_B_TABLE = s.SOURCE_B_TABLE,
    SOURCE_B_VAL   = s.SOURCE_B_VAL,
    DIFF_VAL       = s.DIFF_VAL,
    RECON_TS       = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT
    (BATCH_ID, SRC_FILE_NM, TARGET_TABLE, BRONZE_CNT, TMP_CNT, REJ_CNT,
     VARIANCE, STATUS, CHECK_NAME, SOURCE_A_TABLE, SOURCE_A_VAL,
     SOURCE_B_TABLE, SOURCE_B_VAL, DIFF_VAL)
VALUES
    (s.BATCH_ID, s.SRC_FILE_NM, s.TARGET_TABLE, s.BRONZE_CNT, s.TMP_CNT, s.REJ_CNT,
     s.VARIANCE, s.STATUS, s.CHECK_NAME, s.SOURCE_A_TABLE, s.SOURCE_A_VAL,
     s.SOURCE_B_TABLE, s.SOURCE_B_VAL, s.DIFF_VAL);

-- --------------------------------------------------------------------------
-- 2) CHECK B — daily net sales by SALES_DT (date-level drift)
--    For every SALES_DT in the batch:
--      silver.NET_SALES(dt) = gold.NET_SALES(dt) + rejected.NET_SALES(dt)
--    PASSED iff every date matches (SUM(ABS(diff)) = 0).
-- --------------------------------------------------------------------------
MERGE INTO MODULE2_ETL.CONTROL.C_BATCH_RECON t
USING (
    WITH silver AS (
        SELECT SALES_DT, SUM(NET_SALES) AS NET_SUM, COUNT(*) AS CNT
        FROM MODULE2_ETL.SILVER.TMP_POS_SALES
        WHERE _BATCH_ID = %(batch_id)s
        GROUP BY SALES_DT
    ),
    gold AS (
        SELECT SALES_DT, SUM(NET_SALES) AS NET_SUM, COUNT(*) AS CNT
        FROM MODULE2_ETL.GOLD.FCT_SALES
        WHERE BATCH_ID = %(batch_id)s
        GROUP BY SALES_DT
    ),
    rej AS (
        SELECT
            TRY_TO_DATE(DETAILS:SALES_DT::VARCHAR, 'YYYY-MM-DD') AS SALES_DT,
            SUM(TRY_TO_NUMBER(DETAILS:NET_SALES::VARCHAR))        AS NET_SUM,
            COUNT(*)                                              AS CNT
        FROM MODULE2_ETL.CONTROL.C_REJ_TABLE
        WHERE BATCH_ID = %(batch_id)s
          AND TARGET_TABLE = 'FCT_SALES'
        GROUP BY 1
    ),
    d AS (
        SELECT COALESCE(s.SALES_DT, g.SALES_DT, r.SALES_DT) AS SALES_DT,
               COALESCE(s.NET_SUM, 0) AS S_NET,
               COALESCE(g.NET_SUM, 0) AS G_NET,
               COALESCE(r.NET_SUM, 0) AS R_NET,
               COALESCE(s.CNT,     0) AS S_CNT,
               COALESCE(g.CNT,     0) AS G_CNT,
               COALESCE(r.CNT,     0) AS R_CNT
        FROM silver s
        FULL OUTER JOIN gold g ON g.SALES_DT = s.SALES_DT
        FULL OUTER JOIN rej  r ON r.SALES_DT = COALESCE(s.SALES_DT, g.SALES_DT)
    )
    SELECT
        %(batch_id)s                 AS BATCH_ID,
        'RECON:NET_SLS_BY_DATE'      AS SRC_FILE_NM,
        'FCT_SALES / TMP_POS_SALES'  AS TARGET_TABLE,
        SUM(S_CNT)                   AS BRONZE_CNT,
        SUM(G_CNT)                   AS TMP_CNT,
        SUM(R_CNT)                   AS REJ_CNT,
        SUM(ABS((G_NET + R_NET) - S_NET)) AS VARIANCE,
        IFF(
            SUM(ABS((G_NET + R_NET) - S_NET)) = 0
            AND SUM(S_CNT) > 0,
            'PASSED', 'FAILED'
        ) AS STATUS,
        'NET_SLS_BY_DATE'            AS CHECK_NAME,
        'GOLD.FCT_SALES + REJ (by date)' AS SOURCE_A_TABLE,
        SUM(G_NET + R_NET)           AS SOURCE_A_VAL,
        'SILVER.TMP_POS_SALES (by date)' AS SOURCE_B_TABLE,
        SUM(S_NET)                   AS SOURCE_B_VAL,
        SUM((G_NET + R_NET) - S_NET) AS DIFF_VAL
    FROM d
) s
ON  t.BATCH_ID     = s.BATCH_ID
AND t.SRC_FILE_NM  = s.SRC_FILE_NM
AND t.TARGET_TABLE = s.TARGET_TABLE
WHEN MATCHED THEN UPDATE SET
    BRONZE_CNT     = s.BRONZE_CNT,
    TMP_CNT        = s.TMP_CNT,
    REJ_CNT        = s.REJ_CNT,
    VARIANCE       = s.VARIANCE,
    STATUS         = s.STATUS,
    CHECK_NAME     = s.CHECK_NAME,
    SOURCE_A_TABLE = s.SOURCE_A_TABLE,
    SOURCE_A_VAL   = s.SOURCE_A_VAL,
    SOURCE_B_TABLE = s.SOURCE_B_TABLE,
    SOURCE_B_VAL   = s.SOURCE_B_VAL,
    DIFF_VAL       = s.DIFF_VAL,
    RECON_TS       = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT
    (BATCH_ID, SRC_FILE_NM, TARGET_TABLE, BRONZE_CNT, TMP_CNT, REJ_CNT,
     VARIANCE, STATUS, CHECK_NAME, SOURCE_A_TABLE, SOURCE_A_VAL,
     SOURCE_B_TABLE, SOURCE_B_VAL, DIFF_VAL)
VALUES
    (s.BATCH_ID, s.SRC_FILE_NM, s.TARGET_TABLE, s.BRONZE_CNT, s.TMP_CNT, s.REJ_CNT,
     s.VARIANCE, s.STATUS, s.CHECK_NAME, s.SOURCE_A_TABLE, s.SOURCE_A_VAL,
     s.SOURCE_B_TABLE, s.SOURCE_B_VAL, s.DIFF_VAL);

-- --------------------------------------------------------------------------
-- 3) CHECK C — weekly rollup (gold fact -> gold week)
--    SUM(NET_SALES) FCT_SALES = SUM(NET_SALES) FCT_SALES_PER_WEEK
--    for every WEEK_KY touched by this batch's FCT_SALES.
-- --------------------------------------------------------------------------
MERGE INTO MODULE2_ETL.CONTROL.C_BATCH_RECON t
USING (
    WITH wk AS (
        SELECT DISTINCT d.WEEK_KY
        FROM MODULE2_ETL.GOLD.FCT_SALES f
        JOIN MODULE2_ETL.GOLD.DIM_DAY d ON d.DAY_KY = f.DAY_KY
        WHERE f.BATCH_ID = %(batch_id)s
    ),
    fact AS (
        SELECT
            COUNT(*)                      AS CNT,
            COALESCE(SUM(f.NET_SALES), 0) AS NET_SUM
        FROM MODULE2_ETL.GOLD.FCT_SALES f
        JOIN MODULE2_ETL.GOLD.DIM_DAY d ON d.DAY_KY = f.DAY_KY
        JOIN wk ON wk.WEEK_KY = d.WEEK_KY
    ),
    week AS (
        SELECT
            COUNT(*)                      AS CNT,
            COALESCE(SUM(w.NET_SALES), 0) AS NET_SUM
        FROM MODULE2_ETL.GOLD.FCT_SALES_PER_WEEK w
        JOIN wk ON wk.WEEK_KY = w.WEEK_KY
    )
    SELECT
        %(batch_id)s                     AS BATCH_ID,
        'RECON:NET_SLS_WEEKLY'           AS SRC_FILE_NM,
        'FCT_SALES / FCT_SALES_PER_WEEK' AS TARGET_TABLE,
        f.CNT                            AS BRONZE_CNT,
        w.CNT                            AS TMP_CNT,
        0                                AS REJ_CNT,
        w.NET_SUM - f.NET_SUM            AS VARIANCE,
        IFF(
            f.NET_SUM = w.NET_SUM
            AND f.NET_SUM <> 0,
            'PASSED', 'FAILED'
        ) AS STATUS,
        'NET_SLS_WEEKLY'                 AS CHECK_NAME,
        'GOLD.FCT_SALES_PER_WEEK'        AS SOURCE_A_TABLE,
        w.NET_SUM                        AS SOURCE_A_VAL,
        'GOLD.FCT_SALES'                 AS SOURCE_B_TABLE,
        f.NET_SUM                        AS SOURCE_B_VAL,
        w.NET_SUM - f.NET_SUM            AS DIFF_VAL
    FROM fact f CROSS JOIN week w
) s
ON  t.BATCH_ID     = s.BATCH_ID
AND t.SRC_FILE_NM  = s.SRC_FILE_NM
AND t.TARGET_TABLE = s.TARGET_TABLE
WHEN MATCHED THEN UPDATE SET
    BRONZE_CNT     = s.BRONZE_CNT,
    TMP_CNT        = s.TMP_CNT,
    REJ_CNT        = s.REJ_CNT,
    VARIANCE       = s.VARIANCE,
    STATUS         = s.STATUS,
    CHECK_NAME     = s.CHECK_NAME,
    SOURCE_A_TABLE = s.SOURCE_A_TABLE,
    SOURCE_A_VAL   = s.SOURCE_A_VAL,
    SOURCE_B_TABLE = s.SOURCE_B_TABLE,
    SOURCE_B_VAL   = s.SOURCE_B_VAL,
    DIFF_VAL       = s.DIFF_VAL,
    RECON_TS       = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT
    (BATCH_ID, SRC_FILE_NM, TARGET_TABLE, BRONZE_CNT, TMP_CNT, REJ_CNT,
     VARIANCE, STATUS, CHECK_NAME, SOURCE_A_TABLE, SOURCE_A_VAL,
     SOURCE_B_TABLE, SOURCE_B_VAL, DIFF_VAL)
VALUES
    (s.BATCH_ID, s.SRC_FILE_NM, s.TARGET_TABLE, s.BRONZE_CNT, s.TMP_CNT, s.REJ_CNT,
     s.VARIANCE, s.STATUS, s.CHECK_NAME, s.SOURCE_A_TABLE, s.SOURCE_A_VAL,
     s.SOURCE_B_TABLE, s.SOURCE_B_VAL, s.DIFF_VAL);

-- --------------------------------------------------------------------------
-- 4) Fail the DAG if ANY of the three checks is FAILED.
-- --------------------------------------------------------------------------
SELECT 1 / 0
FROM MODULE2_ETL.CONTROL.C_BATCH_RECON
WHERE BATCH_ID = %(batch_id)s
  AND SRC_FILE_NM IN (
        'RECON:NET_SLS_FCT_VS_POS',
        'RECON:NET_SLS_BY_DATE',
        'RECON:NET_SLS_WEEKLY'
  )
  AND STATUS = 'FAILED';
USE WAREHOUSE MODULE2;
USE DATABASE MODULE2_ETL;
USE SCHEMA control;

-- Silver targets
-- Append one load event per target for this (batch, run).
-- NOT EXISTS makes a task retry/clear safe (Snowflake does not enforce the UNIQUE).
-- EXISTS per target: only stamp if that silver table actually has rows for the batch.

INSERT INTO control.C_LOAD_DATES (TARGET_TABLE, LAYER, BATCH_ID, RUN_ID)
SELECT s.TARGET_TABLE, s.LAYER, DATE '{{ ds }}', '{{ run_id }}'
FROM (
    SELECT 'TMP_STORE_MASTER'     AS TARGET_TABLE, 'silver' AS LAYER
    WHERE EXISTS (SELECT 1 FROM silver.TMP_STORE_MASTER     WHERE _BATCH_ID = DATE '{{ ds }}')
    UNION ALL
    SELECT 'TMP_ITEM_MASTER',     'silver'
    WHERE EXISTS (SELECT 1 FROM silver.TMP_ITEM_MASTER      WHERE _BATCH_ID = DATE '{{ ds }}')
    UNION ALL
    SELECT 'TMP_INVENTORY_MASTER','silver'
    WHERE EXISTS (SELECT 1 FROM silver.TMP_INVENTORY_MASTER WHERE _BATCH_ID = DATE '{{ ds }}')
    UNION ALL
    SELECT 'TMP_POS_SALES',       'silver'
    WHERE EXISTS (SELECT 1 FROM silver.TMP_POS_SALES        WHERE _BATCH_ID = DATE '{{ ds }}')
    UNION ALL
    SELECT 'TMP_PRICE_MASTER',    'silver'
    WHERE EXISTS (SELECT 1 FROM silver.TMP_PRICE_MASTER     WHERE _BATCH_ID = DATE '{{ ds }}')
) s
WHERE NOT EXISTS (
    SELECT 1
    FROM control.C_LOAD_DATES t
    WHERE t.TARGET_TABLE = s.TARGET_TABLE
      AND t.BATCH_ID     = DATE '{{ ds }}'
      AND t.RUN_ID       = '{{ run_id }}'
);
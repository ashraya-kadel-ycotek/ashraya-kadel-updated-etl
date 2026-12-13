USE WAREHOUSE MODULE2;
USE DATABASE MODULE2_ETL;
USE SCHEMA control;

-- Bronze targets
-- Append one load event per target for this (batch, run).
-- NOT EXISTS makes a task retry/clear safe (Snowflake does not enforce the UNIQUE).

INSERT INTO control.C_LOAD_DATES (TARGET_TABLE, LAYER, BATCH_ID, RUN_ID)
SELECT 'STG_STORE_MASTER', 'bronze', DATE '{{ ds }}', '{{ run_id }}'
WHERE NOT EXISTS (   -- retry-safe, replaces the old VALUES/NOT EXISTS wrapper
    SELECT 1 FROM control.C_LOAD_DATES t
    WHERE t.TARGET_TABLE = 'STG_STORE_MASTER'
      AND t.BATCH_ID     = DATE '{{ ds }}'
      AND t.RUN_ID       = '{{ run_id }}'
)
AND EXISTS (         -- "only if anything extra is there": rows actually landed for this batch
    SELECT 1 FROM MODULE2_ETL.BRONZE.STG_STORE_MASTER b
    WHERE b.BATCH_ID = DATE '{{ ds }}'
);
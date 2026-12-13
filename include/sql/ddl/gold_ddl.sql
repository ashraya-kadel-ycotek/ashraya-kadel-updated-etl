-- ======================================================================
-- -- Retail Snowflake schema: tables + ISO date seed (2024-01-01 .. 2027-12-26)
-- Seed ends on Sunday 2027-12-26 so every week and every ISO year is complete.
-- Safe to rerun: CREATE ... IF NOT EXISTS, and the seed only INSERTS missing rows.
-- Calendar: ISO 8601. Weeks run Monday-Sunday, week 1 is the week holding the first Thursday of the year.
-- Hierarchy (separate tables): DIM_DAY -> DIM_WEEK -> DIM_QUARTER -> DIM_YEAR (all ISO).
--   ISO quarter = 13-week blocks: weeks 1-13, 14-26, 27-39, 40-52 (week 53 belongs to Q4).
--   ISO years in range with 53 weeks: 2026 and 2032.
-- Seed ends on Sunday 2035-12-30 so every week and every ISO year is complete.
-- UPGRADING an existing schema: run gold_ddl_upgrade_drop.sql FIRST (it drops the date
--   dimensions and the facts that reference them, CREATE IF NOT EXISTS cannot alter columns).
-- FCT_SALES_PER_WEEK aggregate: grain = week / item / location (no customer).
-- All objects are FULLY QUALIFIED (MODULE2_ETL.GOLD.<table>).
-- No SET variables. No BEGIN TRANSACTION wrapper (Airflow split_statements safe).
--
-- Surrogate keys: AUTOINCREMENT - load scripts MUST NOT supply _KY on INSERT.
-- BATCH_ID is DATE (matches bronze/silver).
-- ======================================================================


CREATE DATABASE IF NOT EXISTS MODULE2_ETL;
CREATE SCHEMA IF NOT EXISTS MODULE2_ETL.GOLD;

-- ======================================================================
-- TABLES
-- ======================================================================

-- DIM_YEAR (ISO year)
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.DIM_YEAR (
    YEAR_KY                   INT AUTOINCREMENT START 1 INCREMENT 1 ORDER NOT NULL,
    YEAR_ID                   INT NOT NULL,
    ISO_YEAR_NUMBER           NUMBER(4,0),
    WEEKS_IN_YEAR_NUMBER      NUMBER(2,0),
    LONG_YEAR_FLG             BOOLEAN,
    YEAR_START_DT             DATE,
    YEAR_END_DT               DATE,
    FISCAL_YEAR_LABEL         VARCHAR,
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    EFF_FROM_DATE             DATE NOT NULL,
    EFF_TO_DATE               DATE NOT NULL DEFAULT DATE '9999-12-31',
    CURR_FLG                  BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT PK_DIM_YEAR PRIMARY KEY (YEAR_KY),
    CONSTRAINT UQ_DIM_YEAR_YEAR_ID UNIQUE (YEAR_ID)
)
COMMENT = 'ISO year (Monday-start weeks, 52 or 53 weeks). YEAR_ID = ISO year number. All attributes SCD Type 1, single row per business key.';

-- DIM_QUARTER (ISO quarter: 13-week blocks, week 53 in Q4)
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.DIM_QUARTER (
    QUARTER_KY                INT AUTOINCREMENT START 1 INCREMENT 1 ORDER NOT NULL,
    QUARTER_ID                INT NOT NULL,
    QUARTER_NUMBER            NUMBER(1,0),
    QUARTER_NAME              VARCHAR,
    QUARTER_START_DT          DATE,
    QUARTER_END_DT            DATE,
    WEEKS_IN_QUARTER_NUMBER   NUMBER(2,0),
    YEAR_KY                   INT NOT NULL,
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    EFF_FROM_DATE             DATE NOT NULL,
    EFF_TO_DATE               DATE NOT NULL DEFAULT DATE '9999-12-31',
    CURR_FLG                  BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT PK_DIM_QUARTER PRIMARY KEY (QUARTER_KY),
    CONSTRAINT UQ_DIM_QUARTER_QUARTER_ID UNIQUE (QUARTER_ID),
    CONSTRAINT FK_DIM_QUARTER_YEAR_KY FOREIGN KEY (YEAR_KY) REFERENCES MODULE2_ETL.GOLD.DIM_YEAR (YEAR_KY)
)
COMMENT = 'ISO quarter. QUARTER_ID = ISO year * 10 + quarter. All attributes SCD Type 1, single row per business key.';

-- DIM_WEEK (ISO week, Monday-Sunday)
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.DIM_WEEK (
    WEEK_KY                   INT AUTOINCREMENT START 1 INCREMENT 1 ORDER NOT NULL,
    WEEK_ID                   INT NOT NULL,
    WEEK_START_DT             DATE,
    WEEK_END_DT               DATE,
    WEEK_OF_YEAR_NUMBER       NUMBER(2,0),
    WEEK_OF_QUARTER_NUMBER    NUMBER(2,0),
    QUARTER_KY                INT NOT NULL,
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    EFF_FROM_DATE             DATE NOT NULL,
    EFF_TO_DATE               DATE NOT NULL DEFAULT DATE '9999-12-31',
    CURR_FLG                  BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT PK_DIM_WEEK PRIMARY KEY (WEEK_KY),
    CONSTRAINT UQ_DIM_WEEK_WEEK_ID UNIQUE (WEEK_ID),
    CONSTRAINT UQ_DIM_WEEK_WEEK_START_DT UNIQUE (WEEK_START_DT),
    CONSTRAINT FK_DIM_WEEK_QUARTER_KY FOREIGN KEY (QUARTER_KY) REFERENCES MODULE2_ETL.GOLD.DIM_QUARTER (QUARTER_KY)
)
COMMENT = 'ISO week. WEEK_ID = ISO year * 100 + ISO week number.';

-- DIM_DAY
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.DIM_DAY (
    DAY_KY                    INT AUTOINCREMENT START 1 INCREMENT 1 ORDER NOT NULL,
    DAY_ID                    INT NOT NULL,
    CALENDAR_DT               DATE,
    DAY_OF_WEEK_NUMBER        NUMBER(1,0),
    DAY_OF_MONTH_NUMBER       NUMBER(2,0),
    WEEKEND_FLG               BOOLEAN,
    WEEK_KY                   INT NOT NULL,
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    EFF_FROM_DATE             DATE NOT NULL,
    EFF_TO_DATE               DATE NOT NULL DEFAULT DATE '9999-12-31',
    CURR_FLG                  BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT PK_DIM_DAY PRIMARY KEY (DAY_KY),
    CONSTRAINT UQ_DIM_DAY_DAY_ID UNIQUE (DAY_ID),
    CONSTRAINT UQ_DIM_DAY_CALENDAR_DT UNIQUE (CALENDAR_DT),
    CONSTRAINT FK_DIM_DAY_WEEK_KY FOREIGN KEY (WEEK_KY) REFERENCES MODULE2_ETL.GOLD.DIM_WEEK (WEEK_KY)
)
COMMENT = 'Day. DAY_OF_WEEK_NUMBER is ISO (1 = Monday .. 7 = Sunday). DAY_ID = yyyymmdd. Each day has exactly one ISO week.';

-- DIM_COMPANY
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.DIM_COMPANY (
    COMPANY_KY                INT AUTOINCREMENT START 1 INCREMENT 1 NOT NULL,
    COMPANY_ID                INT NOT NULL,
    COMPANY_NAME              VARCHAR,
    COMPANY_TYPE              VARCHAR,
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    EFF_FROM_DATE             DATE NOT NULL,
    EFF_TO_DATE               DATE NOT NULL DEFAULT DATE '9999-12-31',
    CURR_FLG                  BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT PK_DIM_COMPANY PRIMARY KEY (COMPANY_KY),
    CONSTRAINT UQ_DIM_COMPANY_COMPANY_ID UNIQUE (COMPANY_ID, EFF_FROM_DATE)
)
COMMENT = 'SCD Type 1+2 hybrid. SCD2 attrs: COMPANY_NAME. SCD1 attrs: COMPANY_TYPE.';

-- DIM_DEPARTMENT
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.DIM_DEPARTMENT (
    DEPARTMENT_KY             INT AUTOINCREMENT START 1 INCREMENT 1 NOT NULL,
    DEPARTMENT_ID             INT NOT NULL,
    DEPARTMENT_NAME           VARCHAR,
    DEPARTMENT_MANAGER_NAME   VARCHAR,
    COMPANY_KY                INT NOT NULL,
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    EFF_FROM_DATE             DATE NOT NULL,
    EFF_TO_DATE               DATE NOT NULL DEFAULT DATE '9999-12-31',
    CURR_FLG                  BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT PK_DIM_DEPARTMENT PRIMARY KEY (DEPARTMENT_KY),
    CONSTRAINT UQ_DIM_DEPARTMENT_DEPARTMENT_ID UNIQUE (DEPARTMENT_ID, EFF_FROM_DATE),
    CONSTRAINT FK_DIM_DEPARTMENT_COMPANY_KY FOREIGN KEY (COMPANY_KY) REFERENCES MODULE2_ETL.GOLD.DIM_COMPANY (COMPANY_KY)
)
COMMENT = 'SCD Type 1+2 hybrid. SCD2 attrs: DEPARTMENT_NAME. SCD1 attrs: DEPARTMENT_MANAGER_NAME.';

-- DIM_CLASS
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.DIM_CLASS (
    CLASS_KY                  INT AUTOINCREMENT START 1 INCREMENT 1 NOT NULL,
    CLASS_ID                  INT NOT NULL,
    CLASS_NAME                VARCHAR,
    CLASS_DESCRIPTION         VARCHAR,
    DEPARTMENT_KY             INT NOT NULL,
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    EFF_FROM_DATE             DATE NOT NULL,
    EFF_TO_DATE               DATE NOT NULL DEFAULT DATE '9999-12-31',
    CURR_FLG                  BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT PK_DIM_CLASS PRIMARY KEY (CLASS_KY),
    CONSTRAINT UQ_DIM_CLASS_CLASS_ID UNIQUE (CLASS_ID, EFF_FROM_DATE),
    CONSTRAINT FK_DIM_CLASS_DEPARTMENT_KY FOREIGN KEY (DEPARTMENT_KY) REFERENCES MODULE2_ETL.GOLD.DIM_DEPARTMENT (DEPARTMENT_KY)
)
COMMENT = 'SCD Type 1+2 hybrid. SCD2 attrs: CLASS_NAME. SCD1 attrs: CLASS_DESCRIPTION.';

-- DIM_ITEM
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.DIM_ITEM (
    ITEM_KY                   INT AUTOINCREMENT START 1 INCREMENT 1 NOT NULL,
    ITEM_ID                   INT NOT NULL,
    ITEM_NAME                 VARCHAR,
    COLOR                     VARCHAR,
    SIZE                      VARCHAR,
    CLASS_KY                  INT NOT NULL,
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    EFF_FROM_DATE             DATE NOT NULL,
    EFF_TO_DATE               DATE NOT NULL DEFAULT DATE '9999-12-31',
    CURR_FLG                  BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT PK_DIM_ITEM PRIMARY KEY (ITEM_KY),
    CONSTRAINT UQ_DIM_ITEM_ITEM_ID UNIQUE (ITEM_ID, EFF_FROM_DATE),
    CONSTRAINT FK_DIM_ITEM_CLASS_KY FOREIGN KEY (CLASS_KY) REFERENCES MODULE2_ETL.GOLD.DIM_CLASS (CLASS_KY)
)
COMMENT = 'SCD Type 1+2 hybrid. SCD2 attrs: ITEM_NAME, COLOR, SIZE. SCD1 attrs: none.';

-- DIM_STATE
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.DIM_STATE (
    STATE_KY                  INT AUTOINCREMENT START 1 INCREMENT 1 NOT NULL,
    STATE_ID                  INT NOT NULL,
    STATE_NAME                VARCHAR,
    STATE_CODE                VARCHAR,
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    EFF_FROM_DATE             DATE NOT NULL,
    EFF_TO_DATE               DATE NOT NULL DEFAULT DATE '9999-12-31',
    CURR_FLG                  BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT PK_DIM_STATE PRIMARY KEY (STATE_KY),
    CONSTRAINT UQ_DIM_STATE_STATE_ID UNIQUE (STATE_ID, EFF_FROM_DATE)
)
COMMENT = 'SCD Type 1+2 hybrid. SCD2 attrs: STATE_CODE. SCD1 attrs: STATE_NAME.';

-- DIM_DISTRICT
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.DIM_DISTRICT (
    DISTRICT_KY               INT AUTOINCREMENT START 1 INCREMENT 1 NOT NULL,
    DISTRICT_ID               INT NOT NULL,
    DISTRICT_NAME             VARCHAR,
    DISTRICT_CODE             VARCHAR,
    STATE_KY                  INT NOT NULL,
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    EFF_FROM_DATE             DATE NOT NULL,
    EFF_TO_DATE               DATE NOT NULL DEFAULT DATE '9999-12-31',
    CURR_FLG                  BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT PK_DIM_DISTRICT PRIMARY KEY (DISTRICT_KY),
    CONSTRAINT UQ_DIM_DISTRICT_DISTRICT_ID UNIQUE (DISTRICT_ID, EFF_FROM_DATE),
    CONSTRAINT FK_DIM_DISTRICT_STATE_KY FOREIGN KEY (STATE_KY) REFERENCES MODULE2_ETL.GOLD.DIM_STATE (STATE_KY)
)
COMMENT = 'SCD Type 1+2 hybrid. SCD2 attrs: DISTRICT_CODE. SCD1 attrs: DISTRICT_NAME.';

-- DIM_LOCATION
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.DIM_LOCATION (
    LOCATION_KY               INT AUTOINCREMENT START 1 INCREMENT 1 NOT NULL,
    LOCATION_ID               INT NOT NULL,
    LOCATION_NAME             VARCHAR,
    ADDRESS_LINE              VARCHAR,
    LOCATION_TYPE             VARCHAR,
    DISTRICT_KY               INT NOT NULL,
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    EFF_FROM_DATE             DATE NOT NULL,
    EFF_TO_DATE               DATE NOT NULL DEFAULT DATE '9999-12-31',
    CURR_FLG                  BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT PK_DIM_LOCATION PRIMARY KEY (LOCATION_KY),
    CONSTRAINT UQ_DIM_LOCATION_LOCATION_ID UNIQUE (LOCATION_ID, EFF_FROM_DATE),
    CONSTRAINT FK_DIM_LOCATION_DISTRICT_KY FOREIGN KEY (DISTRICT_KY) REFERENCES MODULE2_ETL.GOLD.DIM_DISTRICT (DISTRICT_KY)
)
COMMENT = 'SCD Type 1+2 hybrid. SCD2 attrs: LOCATION_NAME. SCD1 attrs: ADDRESS_LINE.';

-- DIM_CUSTOMER
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.DIM_CUSTOMER (
    CUSTOMER_KY               INT AUTOINCREMENT START 1 INCREMENT 1 NOT NULL,
    CUSTOMER_ID               INT NOT NULL,
    CUSTOMER_NAME             VARCHAR,
    CUSTOMER_EMAIL            VARCHAR,
    CUSTOMER_PHONE            VARCHAR,
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    EFF_FROM_DATE             DATE NOT NULL,
    EFF_TO_DATE               DATE NOT NULL DEFAULT DATE '9999-12-31',
    CURR_FLG                  BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT PK_DIM_CUSTOMER PRIMARY KEY (CUSTOMER_KY),
    CONSTRAINT UQ_DIM_CUSTOMER_CUSTOMER_ID UNIQUE (CUSTOMER_ID, EFF_FROM_DATE)
)
COMMENT = 'SCD Type 1+2 hybrid. SCD2 attrs: CUSTOMER_PHONE. SCD1 attrs: CUSTOMER_NAME, CUSTOMER_EMAIL.';

-- FCT_SALES
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.FCT_SALES (
    SALES_KY                  INT AUTOINCREMENT START 1 INCREMENT 1 NOT NULL,
    -- business keys (stable, idempotency grain)
    TRANSACTION_ID            INT,
    TRANSACTION_LINE_NUMBER   INT,
    SALES_DT                  DATE,                     -- NEW (was implicit via DAY_KY)
    ITEM_ID                   INT,                      -- NEW (business key attribute)
    LOCATION_ID               INT,                      -- NEW
    CUSTOMER_ID               INT,                      -- NEW
    -- surrogate attributes (as-of SALES_DT)
    DAY_KY                    INT NOT NULL,
    ITEM_KY                   INT NOT NULL,
    LOCATION_KY               INT NOT NULL,
    CUSTOMER_KY               INT NOT NULL,
    -- measures
    SLS_QTY                   NUMBER(18,4),
    SLS_AMT                   NUMBER(18,2),
    DISCOUNT                  NUMBER(18,2),             -- NEW
    NET_SALES                 NUMBER(18,2),             -- NEW (SLS_AMT - DISCOUNT, signed)
    -- degenerate dimension flag
    RETURNED_FLG              BOOLEAN,                  -- NEW
    -- audit
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    CONSTRAINT PK_FCT_SALES PRIMARY KEY (SALES_KY),
    CONSTRAINT UQ_FCT_SALES_GRAIN UNIQUE (TRANSACTION_ID, TRANSACTION_LINE_NUMBER),
    CONSTRAINT FK_FCT_SALES_DAY_KY      FOREIGN KEY (DAY_KY)      REFERENCES MODULE2_ETL.GOLD.DIM_DAY (DAY_KY),
    CONSTRAINT FK_FCT_SALES_ITEM_KY     FOREIGN KEY (ITEM_KY)     REFERENCES MODULE2_ETL.GOLD.DIM_ITEM (ITEM_KY),
    CONSTRAINT FK_FCT_SALES_LOCATION_KY FOREIGN KEY (LOCATION_KY) REFERENCES MODULE2_ETL.GOLD.DIM_LOCATION (LOCATION_KY),
    CONSTRAINT FK_FCT_SALES_CUSTOMER_KY FOREIGN KEY (CUSTOMER_KY) REFERENCES MODULE2_ETL.GOLD.DIM_CUSTOMER (CUSTOMER_KY)
)
COMMENT = 'Transactional fact. Grain: (TRANSACTION_ID, TRANSACTION_LINE_NUMBER). Signed values: returns carry negative SLS_QTY/SLS_AMT/NET_SALES and RETURNED_FLG=TRUE.';

-- FCT_PRICE
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.FCT_PRICE (
    PRICE_KY                  INT AUTOINCREMENT START 1 INCREMENT 1 NOT NULL,
    -- business keys (stable, idempotency grain)
    PRICE_DT                  DATE NOT NULL,
    ITEM_ID                   INT  NOT NULL,
    LOCATION_ID               INT  NOT NULL,
    EFF_FROM_DATE             DATE NOT NULL,
    -- surrogate attributes (as-of PRICE_DT)
    DAY_KY                    INT  NOT NULL,
    ITEM_KY                   INT  NOT NULL,
    LOCATION_KY               INT  NOT NULL,
    -- measures
    UNIT_PRICE_AMT            NUMBER(18,4),
    -- audit
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    EFF_TO_DATE               DATE,
    CONSTRAINT PK_FCT_PRICE PRIMARY KEY (PRICE_KY),
    CONSTRAINT UQ_FCT_PRICE_GRAIN UNIQUE (PRICE_DT, ITEM_ID, LOCATION_ID, EFF_FROM_DATE),
    CONSTRAINT FK_FCT_PRICE_DAY_KY      FOREIGN KEY (DAY_KY)      REFERENCES MODULE2_ETL.GOLD.DIM_DAY (DAY_KY),
    CONSTRAINT FK_FCT_PRICE_ITEM_KY     FOREIGN KEY (ITEM_KY)     REFERENCES MODULE2_ETL.GOLD.DIM_ITEM (ITEM_KY),
    CONSTRAINT FK_FCT_PRICE_LOCATION_KY FOREIGN KEY (LOCATION_KY) REFERENCES MODULE2_ETL.GOLD.DIM_LOCATION (LOCATION_KY)
)
COMMENT = 'Positional fact. Business grain: (PRICE_DT, ITEM_ID, LOCATION_ID, EFF_FROM_DATE). Surrogates are as-of PRICE_DT attributes.';

-- FCT_INVENTORY
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.FCT_INVENTORY (
    INVENTORY_KY              INT AUTOINCREMENT START 1 INCREMENT 1 NOT NULL,
    -- business keys (stable, idempotency grain)
    INVENTORY_DT              DATE NOT NULL,
    ITEM_ID                   INT  NOT NULL,
    LOCATION_ID               INT  NOT NULL,
    -- surrogate attributes (as-of INVENTORY_DT)
    DAY_KY                    INT  NOT NULL,
    ITEM_KY                   INT  NOT NULL,
    LOCATION_KY               INT  NOT NULL,
    -- measures
    STOCK_ON_HAND             NUMBER(18,4),
    IN_TRANSIT                NUMBER(18,4),
    -- audit
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    EFF_FROM_DATE             DATE,
    EFF_TO_DATE               DATE,
    CONSTRAINT PK_FCT_INVENTORY PRIMARY KEY (INVENTORY_KY),
    CONSTRAINT UQ_FCT_INVENTORY_GRAIN UNIQUE (INVENTORY_DT, ITEM_ID, LOCATION_ID),
    CONSTRAINT FK_FCT_INVENTORY_DAY_KY      FOREIGN KEY (DAY_KY)      REFERENCES MODULE2_ETL.GOLD.DIM_DAY (DAY_KY),
    CONSTRAINT FK_FCT_INVENTORY_ITEM_KY     FOREIGN KEY (ITEM_KY)     REFERENCES MODULE2_ETL.GOLD.DIM_ITEM (ITEM_KY),
    CONSTRAINT FK_FCT_INVENTORY_LOCATION_KY FOREIGN KEY (LOCATION_KY) REFERENCES MODULE2_ETL.GOLD.DIM_LOCATION (LOCATION_KY)
)
COMMENT = 'Positional fact. Business grain: (INVENTORY_DT, ITEM_ID, LOCATION_ID). Surrogates (DAY_KY, ITEM_KY, LOCATION_KY) are as-of INVENTORY_DT attributes.';

-- FCT_SALES_PER_WEEK
-- FCT_SALES_PER_WEEK
CREATE TABLE IF NOT EXISTS MODULE2_ETL.GOLD.FCT_SALES_PER_WEEK (
    SALES_WEEK_KY             INT AUTOINCREMENT START 1 INCREMENT 1 NOT NULL,
    -- business keys (stable grain — ITEM_ID / LOCATION_ID never change)
    WEEK_KY                   INT NOT NULL,
    ITEM_ID                   INT NOT NULL,          -- NEW (business key)
    LOCATION_ID               INT NOT NULL,          -- NEW (business key)
    -- surrogate attributes (current version as of the rebuild)
    ITEM_KY                   INT,                   -- no longer part of the key
    LOCATION_KY               INT,                   -- no longer part of the key
    -- measures
    SLS_QTY                   NUMBER(18,4),
    SLS_AMT                   NUMBER(18,2),
    DISCOUNT                  NUMBER(18,2),          -- NEW
    NET_SALES                 NUMBER(18,2),          -- NEW
    RETURN_CNT                NUMBER(38,0),          -- NEW
    -- audit
    REC_INS_TS                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    REC_UPDT_TS               TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    SRC_SYS_CD                VARCHAR,
    BATCH_ID                  DATE,
    CONSTRAINT PK_FCT_SALES_PER_WEEK PRIMARY KEY (SALES_WEEK_KY),
    CONSTRAINT UQ_FCT_SALES_PER_WEEK_GRAIN UNIQUE (WEEK_KY, ITEM_ID, LOCATION_ID),
    CONSTRAINT FK_FCT_SALES_PER_WEEK_WEEK_KY     FOREIGN KEY (WEEK_KY)     REFERENCES MODULE2_ETL.GOLD.DIM_WEEK (WEEK_KY),
    CONSTRAINT FK_FCT_SALES_PER_WEEK_ITEM_KY     FOREIGN KEY (ITEM_KY)     REFERENCES MODULE2_ETL.GOLD.DIM_ITEM (ITEM_KY),
    CONSTRAINT FK_FCT_SALES_PER_WEEK_LOCATION_KY FOREIGN KEY (LOCATION_KY) REFERENCES MODULE2_ETL.GOLD.DIM_LOCATION (LOCATION_KY)
)
COMMENT = 'Aggregate fact. Business grain: (WEEK_KY, ITEM_ID, LOCATION_ID). ITEM_KY / LOCATION_KY are as-of-latest-day attributes (one row per real-world item/location per week, even if DIM_ITEM / DIM_LOCATION re-versions mid-week). SLS_QTY / SLS_AMT / NET_SALES are signed sums (returns reduce them). RETURN_CNT = count of RETURNED_FLG=TRUE lines.';

-- ======================================================================
-- DATE SEED (insert-only, individually idempotent MERGE statements)
-- BATCH_ID is DATE - seed writes CURRENT_DATE().
-- Order matters: YEAR -> QUARTER -> WEEK -> DAY (each joins parent _KY).
-- ======================================================================

-- DIM_YEAR
MERGE INTO MODULE2_ETL.GOLD.DIM_YEAR t
USING (
        WITH n AS (
            SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1 AS i
            FROM TABLE(GENERATOR(ROWCOUNT => 1500))
        ),
        d AS (
            SELECT DATEADD(DAY, i, TO_DATE('2024-01-01')) AS dt
            FROM n
            WHERE DATEADD(DAY, i, TO_DATE('2024-01-01')) <= TO_DATE('2027-12-26')
        ),
        wk AS (
            SELECT YEAROFWEEKISO(dt) AS wy,
                   WEEKISO(dt)       AS wn,
                   MIN(DATEADD(DAY, 1 - DAYOFWEEKISO(dt), dt)) AS wstart
            FROM d
            GROUP BY YEAROFWEEKISO(dt), WEEKISO(dt)
        ),
        wq AS (
            SELECT wy, wn, wstart,
                   CASE WHEN wn <= 13 THEN 1
                        WHEN wn <= 26 THEN 2
                        WHEN wn <= 39 THEN 3
                        ELSE 4 END AS qn
            FROM wk
        )
        SELECT wy AS YEAR_ID,
               wy AS ISO_YEAR_NUMBER,
               MAX(wn) AS WEEKS_IN_YEAR_NUMBER,
               (MAX(wn) = 53) AS LONG_YEAR_FLG,
               MIN(wstart) AS YEAR_START_DT,
               DATEADD(DAY, 6, MAX(wstart)) AS YEAR_END_DT,
               'FY' || TO_VARCHAR(wy) AS FISCAL_YEAR_LABEL
        FROM wq
        GROUP BY wy
        ORDER BY wy
      ) s
   ON t.YEAR_ID = s.YEAR_ID
WHEN NOT MATCHED THEN INSERT (YEAR_ID, ISO_YEAR_NUMBER, WEEKS_IN_YEAR_NUMBER, LONG_YEAR_FLG, YEAR_START_DT, YEAR_END_DT, FISCAL_YEAR_LABEL, REC_INS_TS, REC_UPDT_TS, SRC_SYS_CD, BATCH_ID, EFF_FROM_DATE, EFF_TO_DATE, CURR_FLG)
VALUES (s.YEAR_ID, s.ISO_YEAR_NUMBER, s.WEEKS_IN_YEAR_NUMBER, s.LONG_YEAR_FLG, s.YEAR_START_DT, s.YEAR_END_DT, s.FISCAL_YEAR_LABEL, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), 'DATE_SEED', CURRENT_DATE(), DATE '1900-01-01', DATE '9999-12-31', TRUE);

-- DIM_QUARTER
MERGE INTO MODULE2_ETL.GOLD.DIM_QUARTER t
USING (
        WITH n AS (
            SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1 AS i
            FROM TABLE(GENERATOR(ROWCOUNT => 1500))
        ),
        d AS (
            SELECT DATEADD(DAY, i, TO_DATE('2024-01-01')) AS dt
            FROM n
            WHERE DATEADD(DAY, i, TO_DATE('2024-01-01')) <= TO_DATE('2027-12-26')
        ),
        wk AS (
            SELECT YEAROFWEEKISO(dt) AS wy,
                   WEEKISO(dt)       AS wn,
                   MIN(DATEADD(DAY, 1 - DAYOFWEEKISO(dt), dt)) AS wstart
            FROM d
            GROUP BY YEAROFWEEKISO(dt), WEEKISO(dt)
        ),
        wq AS (
            SELECT wy, wn, wstart,
                   CASE WHEN wn <= 13 THEN 1
                        WHEN wn <= 26 THEN 2
                        WHEN wn <= 39 THEN 3
                        ELSE 4 END AS qn
            FROM wk
        )
        SELECT wq.wy * 10 + wq.qn AS QUARTER_ID,
               wq.qn AS QUARTER_NUMBER,
               'Q' || TO_VARCHAR(wq.qn) || ' ' || TO_VARCHAR(wq.wy) AS QUARTER_NAME,
               MIN(wq.wstart) AS QUARTER_START_DT,
               DATEADD(DAY, 6, MAX(wq.wstart)) AS QUARTER_END_DT,
               COUNT(*) AS WEEKS_IN_QUARTER_NUMBER,
               py.YEAR_KY
        FROM wq
        JOIN MODULE2_ETL.GOLD.DIM_YEAR py ON py.YEAR_ID = wq.wy AND py.CURR_FLG = TRUE
        GROUP BY wq.wy, wq.qn, py.YEAR_KY
        ORDER BY wq.wy * 10 + wq.qn
      ) s
   ON t.QUARTER_ID = s.QUARTER_ID
WHEN NOT MATCHED THEN INSERT (QUARTER_ID, QUARTER_NUMBER, QUARTER_NAME, QUARTER_START_DT, QUARTER_END_DT, WEEKS_IN_QUARTER_NUMBER, YEAR_KY, REC_INS_TS, REC_UPDT_TS, SRC_SYS_CD, BATCH_ID, EFF_FROM_DATE, EFF_TO_DATE, CURR_FLG)
VALUES (s.QUARTER_ID, s.QUARTER_NUMBER, s.QUARTER_NAME, s.QUARTER_START_DT, s.QUARTER_END_DT, s.WEEKS_IN_QUARTER_NUMBER, s.YEAR_KY, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), 'DATE_SEED', CURRENT_DATE(), DATE '1900-01-01', DATE '9999-12-31', TRUE);

-- DIM_WEEK
MERGE INTO MODULE2_ETL.GOLD.DIM_WEEK t
USING (
        WITH n AS (
            SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1 AS i
            FROM TABLE(GENERATOR(ROWCOUNT => 1500))
        ),
        d AS (
            SELECT DATEADD(DAY, i, TO_DATE('2024-01-01')) AS dt
            FROM n
            WHERE DATEADD(DAY, i, TO_DATE('2024-01-01')) <= TO_DATE('2027-12-26')
        ),
        wk AS (
            SELECT YEAROFWEEKISO(dt) AS wy,
                   WEEKISO(dt)       AS wn,
                   MIN(DATEADD(DAY, 1 - DAYOFWEEKISO(dt), dt)) AS wstart
            FROM d
            GROUP BY YEAROFWEEKISO(dt), WEEKISO(dt)
        ),
        wq AS (
            SELECT wy, wn, wstart,
                   CASE WHEN wn <= 13 THEN 1
                        WHEN wn <= 26 THEN 2
                        WHEN wn <= 39 THEN 3
                        ELSE 4 END AS qn
            FROM wk
        )
        SELECT wq.wy * 100 + wq.wn AS WEEK_ID,
               wq.wstart AS WEEK_START_DT,
               DATEADD(DAY, 6, wq.wstart) AS WEEK_END_DT,
               wq.wn AS WEEK_OF_YEAR_NUMBER,
               wq.wn - (wq.qn - 1) * 13 AS WEEK_OF_QUARTER_NUMBER,
               pq.QUARTER_KY
        FROM wq
        JOIN MODULE2_ETL.GOLD.DIM_QUARTER pq ON pq.QUARTER_ID = wq.wy * 10 + wq.qn AND pq.CURR_FLG = TRUE
        ORDER BY wq.wstart
      ) s
   ON t.WEEK_ID = s.WEEK_ID
WHEN NOT MATCHED THEN INSERT (WEEK_ID, WEEK_START_DT, WEEK_END_DT, WEEK_OF_YEAR_NUMBER, WEEK_OF_QUARTER_NUMBER, QUARTER_KY, REC_INS_TS, REC_UPDT_TS, SRC_SYS_CD, BATCH_ID, EFF_FROM_DATE, EFF_TO_DATE, CURR_FLG)
VALUES (s.WEEK_ID, s.WEEK_START_DT, s.WEEK_END_DT, s.WEEK_OF_YEAR_NUMBER, s.WEEK_OF_QUARTER_NUMBER, s.QUARTER_KY, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), 'DATE_SEED', CURRENT_DATE(), DATE '1900-01-01', DATE '9999-12-31', TRUE);

-- DIM_DAY
MERGE INTO MODULE2_ETL.GOLD.DIM_DAY t
USING (
        WITH n AS (
            SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1 AS i
            FROM TABLE(GENERATOR(ROWCOUNT => 1500))
        ),
        d AS (
            SELECT DATEADD(DAY, i, TO_DATE('2024-01-01')) AS dt
            FROM n
            WHERE DATEADD(DAY, i, TO_DATE('2024-01-01')) <= TO_DATE('2027-12-26')
        ),
        wk AS (
            SELECT YEAROFWEEKISO(dt) AS wy,
                   WEEKISO(dt)       AS wn,
                   MIN(DATEADD(DAY, 1 - DAYOFWEEKISO(dt), dt)) AS wstart
            FROM d
            GROUP BY YEAROFWEEKISO(dt), WEEKISO(dt)
        ),
        wq AS (
            SELECT wy, wn, wstart,
                   CASE WHEN wn <= 13 THEN 1
                        WHEN wn <= 26 THEN 2
                        WHEN wn <= 39 THEN 3
                        ELSE 4 END AS qn
            FROM wk
        )
        SELECT YEAR(d.dt) * 10000 + MONTH(d.dt) * 100 + DAY(d.dt) AS DAY_ID,
               d.dt AS CALENDAR_DT,
               DAYOFWEEKISO(d.dt) AS DAY_OF_WEEK_NUMBER,
               DAY(d.dt) AS DAY_OF_MONTH_NUMBER,
               (DAYOFWEEKISO(d.dt) >= 6) AS WEEKEND_FLG,
               pw.WEEK_KY
        FROM d
        JOIN MODULE2_ETL.GOLD.DIM_WEEK pw
          ON pw.WEEK_ID = YEAROFWEEKISO(d.dt) * 100 + WEEKISO(d.dt)
         AND pw.CURR_FLG = TRUE
        ORDER BY d.dt
      ) s
   ON t.DAY_ID = s.DAY_ID
WHEN NOT MATCHED THEN INSERT (DAY_ID, CALENDAR_DT, DAY_OF_WEEK_NUMBER, DAY_OF_MONTH_NUMBER, WEEKEND_FLG, WEEK_KY, REC_INS_TS, REC_UPDT_TS, SRC_SYS_CD, BATCH_ID, EFF_FROM_DATE, EFF_TO_DATE, CURR_FLG)
VALUES (s.DAY_ID, s.CALENDAR_DT, s.DAY_OF_WEEK_NUMBER, s.DAY_OF_MONTH_NUMBER, s.WEEKEND_FLG, s.WEEK_KY, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), 'DATE_SEED', CURRENT_DATE(), DATE '1900-01-01', DATE '9999-12-31', TRUE);
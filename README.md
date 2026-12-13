# Retail ETL Pipeline

## Project overview

This project loads daily retail source files into Snowflake for reporting and analysis. Apache Airflow coordinates the pipeline, and Snowflake stores and transforms the data through Bronze, Silver, and Gold layers.

The pipeline provides a repeatable daily load, tracks rejected rows and batch results, and checks that sales totals remain consistent through the warehouse.

## Project structure

| Path | Purpose |
| --- | --- |
| `dags/etl_run_dag.py` | Airflow DAG `my_etl_dag`, including the daily file check and layer-by-layer load tasks. |
| `config/config.py` | Shared project paths, Snowflake connection ID, DAG settings, and SQL script catalog. |
| `config/airflow.cfg` | Airflow configuration mounted into the Docker services. |
| `include/sql/ddl/` | DDL scripts for the Control, Bronze, Silver, and Gold schemas and tables. |
| `include/sql/load/` | SQL scripts for file ingestion, Silver validation, Gold dimensions and facts, and Control bookkeeping. |
| `include/sql/validate_recon.sql` | Sales-value reconciliation checks run after the Gold loads. |
| `data/generate_retail_dataset.py` | Deterministic generator for sample daily source files and its validation summaries. |
| `historical_load.py` | Separate command-line program for replaying the DAG's SQL over a date range. |
| `data/` | Mounted source-file location for Airflow. The project currently contains the generator, not the generated daily CSVs. |
| `include/bin/` | Bundled SnowSQL executable and installer; the DAG does not call them. |
| `tests/` | Tests for DAG import, task IDs, and graph structure. |
| `docker-compose.yaml` | Local Airflow, PostgreSQL, and Redis services. |
| `pyproject.toml`, `uv.lock` | Python project metadata and locked dependencies. |
| `pytest.ini` | Pytest discovery and test options. |
| `.env.example`, `.gitignore` | Compose environment template and rules that exclude the local `.env`. |
| `full_backfill.log` | Existing backfill log file. |
| `evidence/` | Existing run and validation screenshots. |
| `src/module2_etl/` | Python package entry point; its current `main()` only prints a greeting and does not run the ETL. |

## Source data

The DAG expects all five files for a run date, named with that date as `YYYYMMDD`:

| File | Contents |
| --- | --- |
| `item_master_yyyymmdd.csv` | Item attributes and the associated class, department, and company details. |
| `pos_sales_yyyymmdd.csv` | Point-of-sale transaction lines, customer and store identifiers, quantities, sales amounts, discounts, net sales, and return flag. |
| `store_master_yyyymmdd.csv` | Store/location details, including district and state information. |
| `inventory_master_yyyymmdd.csv` | Daily inventory snapshots by item and location, including on-hand and in-transit quantities. |
| `price_master_yyyymmdd.csv` | Item/location prices, price date, and effective date range. |

The DAG looks for these files directly under its configured data directory (`/opt/airflow/data` in the Compose container), not inside year subfolders.

## ETL process

The daily data flow is:

**Source CSV files → Bronze → Silver → Gold → Report Validation**

1. Airflow checks that all five non-empty source files exist for the run date. It also checks the Snowflake connection.
2. The Bronze SQL scripts stage each local CSV and copy its rows into a raw staging table. Bronze stores business columns as text and retains source file, source row, and batch metadata.
3. Silver SQL scripts cast and validate the raw values, record invalid rows in the reject table, and merge accepted rows into typed Silver tables.
4. Gold SQL scripts load dimensions and facts from Silver. Dimensions are loaded before facts so facts can resolve their dimension keys.
5. The final validation SQL compares source-layer and warehouse sales totals and checks the weekly sales aggregate. A failed reconciliation fails the Airflow task.

Airflow controls task order, dependencies, retries/monitoring, and execution history. Snowflake performs the SQL transformations, stores the data, and records load, reject, and reconciliation results. The DAG is scheduled `@daily`, has `catchup=False`, and uses the logical run date to select filenames and batch rows.

## Historical data loading

`historical_load.py` replays the same configured SQL scripts used by the DAG; it does not use a separate set of historical-only load SQL files.

- The generator writes daily CSVs into `<output_dir>/2025/` and `<output_dir>/2026/`. No generated CSV data is currently present in the repository.
- The historical loader checks each requested date for all five expected filenames in one `--data-dir`. It expects a flat directory, so the generator's year-folder output must be arranged in a flat directory before a date range spanning those folders can be loaded.
- Its `--project-root` selects the project configuration and SQL files. `--data-dir` selects the source files. `--sql-data-dir` is the path written in the SQL `PUT` statements; the loader rewrites that path to `--data-dir` when they differ.
- Before loading, it runs the four DDL scripts once: `control_ddl.sql`, `bronze_ddl.sql`, `silver_ddl.sql`, and `gold_ddl.sql`.
- It then loads Bronze for the requested dates (six dates concurrently by default). By default, Silver and Gold processing continues chronologically by date, preserving dimension history order. Files within configured phases may run concurrently (four workers by default). `--silver-parallel` is an explicitly experimental option.
- It initializes Control parameters and stamps load records as each date progresses. It writes per-script status to `CONTROL.C_BATCH_LOG`, runs `validate_recon.sql`, and checks that all reconciliation rows for each date passed. It stops on failure by default; `--continue-on-failure` changes that behavior. `--resume-from` can skip dates already marked as passed.

The daily Airflow DAG authenticates through the Airflow connection `snowflake_conn`. The standalone historical program is different: it opens its own Snowflake connector session and currently requires `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, and `SNOWFLAKE_PASSWORD` in its runtime environment. It does not retrieve credentials from the Airflow connection. Keep those values out of committed files; the repository does not define a secure way for the standalone program to reuse the Airflow connection.

## Snowflake database

The SQL scripts use database `MODULE2_ETL` and warehouse `MODULE2`.

| Schema | Important objects | Purpose |
| --- | --- | --- |
| `BRONZE` | `STG_STORE_MASTER`, `STG_ITEM_MASTER`, `STG_INVENTORY_MASTER`, `STG_POS_SALES`, `STG_PRICE_MASTER` | Raw, batch-specific landing tables. Source values are retained as text with file and row metadata. |
| `SILVER` | `TMP_STORE_MASTER`, `TMP_ITEM_MASTER`, `TMP_INVENTORY_MASTER`, `TMP_POS_SALES`, `TMP_PRICE_MASTER` | Typed and validated staging tables used by the Gold loads. |
| `GOLD` | `DIM_YEAR`, `DIM_QUARTER`, `DIM_WEEK`, `DIM_DAY`, `DIM_COMPANY`, `DIM_DEPARTMENT`, `DIM_CLASS`, `DIM_ITEM`, `DIM_STATE`, `DIM_DISTRICT`, `DIM_LOCATION`, `DIM_CUSTOMER` | Reporting dimensions, including the calendar hierarchy and retail entity dimensions. |
| `GOLD` | `FCT_SALES`, `FCT_PRICE`, `FCT_INVENTORY`, `FCT_SALES_PER_WEEK` | Sales line, price, inventory, and weekly sales fact data. |
| `CONTROL` | `C_PARAMS`, `C_BATCH_SCRIPTS`, `C_BATCH_LOG`, `C_LOAD_DATES`, `C_REJ_TABLE`, `C_BATCH_RECON` | Run parameters, script catalog, task log, load history, rejected records, and reconciliation results. |

Each Bronze load SQL file creates the temporary stage `BRONZE.TMP_DAILY_STAGE` for CSV transfer. It uses Snowflake `PUT` to upload the local file and `COPY INTO` to load the corresponding Bronze table. The stage is temporary; the SQL does not define a persistent external or named stage.

## Data generator

Run the generator from the repository root:

```bash
python data/generate_retail_dataset.py [output_dir]
```

The output directory is optional; it defaults to `retail_dataset_expanded`. The generator creates five CSVs per day from 2025-01-01 through 2026-11-30, under year subfolders (`2025/` and `2026/`). It also writes `validation_report.md`, `changes_summary.md`, and `file_row_counts.csv` in the output directory.

The generator is deterministic and includes intentional sample data quality cases for the pipeline to validate. The generated year-subfolder layout is not the flat `data/` layout expected by the DAG or the historical loader.

## Running the project

### Environment and Airflow

1. Install Docker with the Compose plugin.
2. The Python project metadata requires Python 3.15 or newer. Copy the environment template and replace its placeholder with a locally generated Fernet key:

   ```bash
   cp .env.example .env
   ```

   One way to generate a key after installing the project dependencies is:

   ```bash
   uv sync
   uv run python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
   ```

   Put the generated value in the local `.env` as `FERNET_KEY`. `.env` is ignored by `.gitignore`; do not commit it. The template contains no Snowflake credentials.

3. Ensure the Airflow image has the providers imported by the DAG: Snowflake, common SQL, and standard Python sensor providers. The repository's Python dependency list does not install Airflow or declare these providers.
4. Start the local Airflow services:

   ```bash
   docker compose up airflow-init
   docker compose up -d
   ```

5. Open the Airflow UI at `http://localhost:8080`. In Airflow Admin → Connections, configure a Snowflake connection with the connection ID **`snowflake_conn`** and the account credentials for your environment. The SQL scripts select warehouse `MODULE2` and database `MODULE2_ETL`; ensure the connection has access to these objects.
6. Put all five CSVs for the run's logical date directly in `data/` on the host. In the UI, unpause `my_etl_dag` and trigger it, or let its daily schedule run. The DAG waits for the five files and fails the file check if any are missing or empty.

The Compose file is marked for local development and exposes the Airflow UI on port 8080.

### Historical load

The loader requires Python dependencies from `pyproject.toml` and a project root containing `config/` and `include/sql/`. Run a dry-run first:

```bash
uv run python historical_load.py \
  --start-date 2025-01-01 \
  --end-date 2025-01-02 \
  --project-root . \
  --data-dir /absolute/path/to/flat_daily_files \
  --sql-data-dir /absolute/path/to/flat_daily_files \
  --dry-run
```

After confirming the plan and source files, run the same command without `--dry-run`. The standalone loader needs its Snowflake account, user, and password available securely in its runtime environment. The `.env.example` intentionally does not define those credentials. Date arguments can alternatively be supplied using `BACKFILL_START_DATE` and `BACKFILL_END_DATE`; the script also supports `--continue-on-failure`, `--resume-from`, `--log-file`, and phase-worker options.

The loader is not part of Airflow's task graph. Its SQL files upload data from the machine running the loader, so the source directory must be accessible there.

### Sample source data

```bash
python data/generate_retail_dataset.py
```

To choose a different output location, pass it as the first argument. The generator's output is in year folders and must be arranged into the required flat layout before use by the daily DAG or historical loader.

## Data quality and validation

- Bronze keeps source rows and their file/row identifiers so later layers can trace records back to input.
- Silver scripts perform type-cast, required-field, duplicate-key, range/sign, and referential-integrity checks as applicable. Rejected records are saved with a reason and source-row details in `CONTROL.C_REJ_TABLE`; accepted rows are merged into Silver.
- Silver reconciliation records compare the number of source business keys with accepted plus rejected keys. `CONTROL.C_BATCH_RECON` records the counts, variance, and pass/fail status.
- Gold loaders also reject rows whose required dimension keys cannot be resolved.
- `validate_recon.sql` checks reject-adjusted net sales from Silver against Gold, compares sales by date to catch date-level drift, and compares Gold sales totals with the weekly aggregate. It records all three results in `CONTROL.C_BATCH_RECON` and fails the task if any check fails.

Run the repository's DAG tests with:

```bash
pytest tests/ -v
```

## Configuration notes

- The only required Compose `.env` value in the current `docker-compose.yaml` is `FERNET_KEY`. `AIRFLOW_UID` and several other Compose values are optional and have defaults.
- The daily DAG uses the Airflow connection `snowflake_conn`; do not put Snowflake credentials in `.env`.
- `historical_load.py` separately requires Snowflake account, user, and password environment variables if run directly. It currently does not use the Airflow connection.
- Airflow and its required provider packages are not declared in `pyproject.toml`; the Compose image must provide them.
- The generator produces year-subfolder CSVs, while both the daily DAG and historical loader look in a flat input directory.
- The historical loader's `DATASET_LAST_DATE` constant is blank, so its warning logic does not provide a verified maximum date. The generator itself ends on 2026-11-30.
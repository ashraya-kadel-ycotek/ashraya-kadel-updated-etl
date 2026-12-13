#!/usr/bin/env python3
"""
historical_load.py  (phased version)

Replays the DAG (my_etl_dag) for a historical date range, organised in PHASES instead of
date-by-date:

    SETUP    control/bronze/silver/gold DDL scripts run ONCE (not once per date).
    BRONZE   all dates, --bronze-workers dates at a time, one Snowflake session per worker.
             Each date only deletes/loads its own BATCH_ID, so dates do not overlap.
    SILVER   OPT-IN (--silver-parallel): same idea as bronze. Default is OFF: silver then
             runs chronologically together with gold, as in the original script.
    GOLD     date by date, in chronological order (SCD1/SCD2 history depends on order).
             Inside one date, the files of one DAG phase run concurrently
             (--phase-workers), like the DAG's mapped tasks. Phases stay in order.

Unchanged from the previous version: check_five_files, fail-fast default,
--continue-on-failure, --resume-from, C_BATCH_LOG logging, recon check per date,
bind-parameter logging, ROLLBACK on failure, session keep-alive.

Things this version ASSUMES (verify on a few dates before the full run):
    1. The DDL scripts are idempotent (CREATE ... IF NOT EXISTS) - the grep found no
       CREATE OR REPLACE in include/sql/ddl.
    2. control_init_params / control_stamp_* are per-date and cheap; they run in the
       chronological phase, in the original relative order.
    3. Files inside one cfg.*_PHASE* list are independent (the DAG ran them as mapped
       tasks). Set --phase-workers 1 to get the original strictly sequential order.
    4. --silver-parallel is only safe if silver results do not depend on date order.

Keep (bronze-workers + phase-workers) at or below 8: a single warehouse runs 8 queries at
once by default and queues the rest.

Dependencies:
    pip install snowflake-connector-python python-dotenv
"""

import argparse
import datetime as dt
import os
import re
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from io import StringIO
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from dotenv import load_dotenv

try:
    import snowflake.connector
    from snowflake.connector import DictCursor
    from snowflake.connector.util_text import split_statements as _sf_split
except ImportError:
    sys.stderr.write(
        "ERROR: snowflake-connector-python is required. "
        "Install with: pip install snowflake-connector-python python-dotenv\n"
    )
    sys.exit(2)


# The five daily files the DAG's check_five_files task expects (<prefix>_<YYYYMMDD>.csv).
DAILY_FILE_PREFIXES = [
    "pos_sales",
    "item_master",
    "store_master",
    "price_master",
    "inventory_master",
]

# Last date the dataset has files for.
DATASET_LAST_DATE = ""

File = Tuple[str, str, str]  # (filename, full_path, layer)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def parse_args() -> argparse.Namespace:
    # Pre-parse only --env-file, load it, then build the real parser (so .env values
    # are visible when the argparse defaults are read).
    pre = argparse.ArgumentParser(add_help=False)
    pre.add_argument("--env-file", default=".env")
    pre_args, _ = pre.parse_known_args()
    load_dotenv(pre_args.env_file, override=False)

    p = argparse.ArgumentParser(description="Phased historical backfill for my_etl_dag")
    p.add_argument("--start-date", help="YYYY-MM-DD (default from env BACKFILL_START_DATE)")
    p.add_argument("--end-date",   help="YYYY-MM-DD (default from env BACKFILL_END_DATE)")
    p.add_argument("--project-root", default=os.environ.get("PROJECT_ROOT", "/opt/airflow"),
                   help="Project root containing config/ (default: env PROJECT_ROOT or /opt/airflow)")
    p.add_argument("--data-dir", default=os.environ.get("DATA_DIR"),
                   help="Source CSV directory (default: env DATA_DIR, else cfg.DATA_DIR)")
    p.add_argument("--env-file", default=".env", help="Path to .env (default: ./.env)")
    p.add_argument("--resume-from", default=None,
                   help="YYYY-MM-DD; skip dates earlier than this AND dates already PASSED "
                        "in C_BATCH_RECON")
    p.add_argument("--dry-run", action="store_true",
                   help="Print the plan only; do not touch Snowflake")
    p.add_argument("--log-file", default=None, help="Tee stdout to this file (appended)")
    p.add_argument("--sql-data-dir", default=os.environ.get("SQL_DATA_DIR", "/opt/airflow/data"),
                   help="Data dir literally written in the SQL files' PUT statements "
                        "(default: /opt/airflow/data). Rewritten to --data-dir.")
    p.add_argument("--continue-on-failure", action="store_true",
                   help="Do not stop at the first failing date; keep going and report at the end")
    p.add_argument("--skip-file-check", action="store_true",
                   help="Skip the check that all five daily CSV files exist")
    # NEW: parallelism controls
    p.add_argument("--bronze-workers", type=int, default=6,
                   help="Dates loaded into bronze at the same time (default 6)")
    p.add_argument("--phase-workers", type=int, default=4,
                   help="Files of one DAG phase run at the same time inside a date "
                        "(default 4; 1 = strictly sequential like the original)")
    p.add_argument("--silver-parallel", action="store_true",
                   help="EXPERIMENTAL: run silver for all dates in parallel before gold. "
                        "Only safe if silver does not depend on date order. Default: off")
    p.add_argument("--silver-workers", type=int, default=4,
                   help="Dates processed at the same time with --silver-parallel (default 4)")
    return p.parse_args()


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
class Tee:
    def __init__(self, *streams):
        self.streams = streams

    def write(self, s):
        for st in self.streams:
            try:
                st.write(s)
                st.flush()
            except Exception:
                pass

    def flush(self):
        for st in self.streams:
            try:
                st.flush()
            except Exception:
                pass


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


_log_lock = threading.Lock()


def log(msg: str):
    with _log_lock:
        print(f"[{utcnow().strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)


def fmt_secs(s: float) -> str:
    s = int(s)
    return f"{s // 3600}h{(s % 3600) // 60:02d}m{s % 60:02d}s"


# ---------------------------------------------------------------------------
# Config loading (import from --project-root)
# ---------------------------------------------------------------------------
def load_config(project_root: str):
    # config.py reads PROJECT_ROOT from the environment: export it BEFORE the import.
    os.environ["PROJECT_ROOT"] = project_root
    if project_root not in sys.path:
        sys.path.insert(0, project_root)
    try:
        import config.config as cfg  # type: ignore
    except Exception as e:
        sys.stderr.write(
            f"ERROR: could not import config.config from {project_root}. "
            f"Set PROJECT_ROOT or --project-root. Underlying error: {e}\n"
            f"(If config.py imports Airflow, run this script inside the Airflow container "
            f"or install the same packages on the host.)\n"
        )
        sys.exit(2)
    return cfg


# ---------------------------------------------------------------------------
# Snowflake connections
# ---------------------------------------------------------------------------
def snowflake_conn():
    required = ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        sys.stderr.write(f"ERROR: missing env vars: {missing}. See .env.example.\n")
        sys.exit(2)
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.environ.get("SNOWFLAKE_ROLE"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "MODULE2"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "MODULE2_ETL"),
        autocommit=True,
        client_session_keep_alive=True,
    )


class ConnPool:
    """One Snowflake connection per thread, created on first use and reused afterwards.
    A connection (and its session: temp stages, temp tables, USE settings) is never shared
    between threads."""

    def __init__(self):
        self._local = threading.local()
        self._all: List = []
        self._lock = threading.Lock()

    def get(self):
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = snowflake_conn()
            self._local.conn = conn
            with self._lock:
                self._all.append(conn)
        return conn

    def close_all(self):
        with self._lock:
            conns, self._all = self._all, []
        for c in conns:
            try:
                c.close()
            except Exception:
                pass


# ---------------------------------------------------------------------------
# Macro substitution
# ---------------------------------------------------------------------------
MACRO_RE = re.compile(r"\{\{\s*([^}]+?)\s*\}\}")


def render_sql(raw: str, ctx: dict) -> str:
    """Substitutes Airflow-style {{ ... }} macros and %(batch_id)s."""
    def _sub(match):
        key = match.group(1)
        if key in ctx:
            return str(ctx[key])
        aliases = {
            "dag.dag_id": ctx["dag_id"],
            "dag_run.run_type": ctx["run_type"],
            "logical_date": ctx["logical_date"],
        }
        if key in aliases:
            return str(aliases[key])
        raise KeyError(f"Unknown macro '{{{{ {key} }}}}' - add to render_sql() ctx")

    out = MACRO_RE.sub(_sub, raw)
    out = out.replace("%(batch_id)s", f"DATE '{ctx['batch_id']}'")
    return out


def make_ctx(cfg, ds: str, run_id: str) -> dict:
    return {
        "ds": ds,
        "ds_nodash": ds.replace("-", ""),
        "run_id": run_id,
        "dag_id": cfg.DAG_ID,
        "logical_date": f"{ds} 00:00:00+00:00",
        "run_type": "backfill",
        "batch_id": ds,
    }


# ---------------------------------------------------------------------------
# Statement splitter / SQL file reading
# ---------------------------------------------------------------------------
def split_statements(sql: str) -> List[str]:
    stmts: List[str] = []
    for stmt, _is_put in _sf_split(StringIO(sql), remove_comments=True):
        stmt = stmt.strip()
        if stmt:
            stmts.append(stmt)
    return stmts


def _posix(p: str) -> str:
    return str(p).replace("\\", "/").rstrip("/")


def read_sql_file(path: str, data_dir: Optional[str], default_data_dir: str) -> str:
    with open(path, "r", encoding="utf-8") as f:
        raw = f.read()
    if data_dir and _posix(data_dir) != _posix(default_data_dir):
        new = _posix(data_dir)
        for old in {default_data_dir, _posix(default_data_dir)}:
            raw = raw.replace(f"file://{old}", f"file://{new}")
    return raw


# ---------------------------------------------------------------------------
# check_five_files
# ---------------------------------------------------------------------------
def check_five_files(data_dir: str, ds_nodash: str) -> List[str]:
    missing = []
    for prefix in DAILY_FILE_PREFIXES:
        if not (Path(data_dir) / f"{prefix}_{ds_nodash}.csv").exists():
            missing.append(f"{prefix}_{ds_nodash}.csv")
    return missing


# ---------------------------------------------------------------------------
# C_BATCH_LOG insert
# ---------------------------------------------------------------------------
def log_batch_event(conn, run_id: str, batch_id: str, layer: str, script_name: str,
                    task_id: str, status: str, elapsed_ms: int,
                    error_message: Optional[str], started_at: dt.datetime):
    db = os.environ.get("SNOWFLAKE_DATABASE", "MODULE2_ETL")
    sql = f"""
        INSERT INTO {db}.CONTROL.C_BATCH_LOG
            (RUN_ID, BATCH_ID, LAYER, SCRIPT_NAME, TASK_ID, STATUS,
             ELAPSED_MS, ERROR_MESSAGE, STARTED_AT, FINISHED_AT)
        SELECT
            %s, TO_DATE(%s), %s, %s, %s, %s,
            %s, %s, TO_TIMESTAMP_NTZ(%s), CURRENT_TIMESTAMP()
    """
    err = str(error_message)[:4000] if error_message else None
    params = (run_id, batch_id, layer, script_name, task_id, status,
              elapsed_ms, err, started_at.strftime("%Y-%m-%d %H:%M:%S"))
    with closing(conn.cursor()) as cur:
        cur.execute(sql, params)


# ---------------------------------------------------------------------------
# Recon helper
# ---------------------------------------------------------------------------
def recon_all_passed(conn, batch_id: str) -> bool:
    # NOTE: filters on BATCH_ID only. Rows left by earlier runs of the same date are
    # counted too (silver_reset.sql deletes that date's rows at the start of each run,
    # which is what keeps this honest - do not skip silver_reset).
    db = os.environ.get("SNOWFLAKE_DATABASE", "MODULE2_ETL")
    sql = f"""
        SELECT COUNT(*) AS TOTAL,
               SUM(CASE WHEN STATUS = 'PASSED' THEN 1 ELSE 0 END) AS PASSED_CNT
        FROM {db}.CONTROL.C_BATCH_RECON
        WHERE BATCH_ID = DATE '{batch_id}'
    """
    with closing(conn.cursor(DictCursor)) as cur:
        cur.execute(sql)
        row = cur.fetchone()
    if not row or row["TOTAL"] == 0:
        return False
    return row["TOTAL"] == row["PASSED_CNT"]


# ---------------------------------------------------------------------------
# Plan (the same files as before, grouped by phase)
# ---------------------------------------------------------------------------
def build_plan(cfg) -> dict:
    """
    setup        list[File]        run once, sequentially, before anything else
    bronze       list[File]        per date, in order, on one connection
    pre          list[File]        per date, chronological (init_params, stamp_bronze)
    silver_steps list[list[File]]  per date; files inside one inner list may run together
    post_silver  list[File]        per date, chronological
    gold_steps   list[list[File]]  per date, chronological; inner lists may run together
    post_gold    list[File]        per date, chronological (stamp_gold, validate_recon)
    """
    def ld(fn, layer):
        return (fn, cfg.load(fn), layer)

    setup = [
        ("control_ddl.sql", cfg.ddl(cfg.DDL_SCRIPTS["control"]), "control"),
        ("bronze_ddl.sql",  cfg.ddl(cfg.DDL_SCRIPTS["bronze"]),  "bronze"),
        ("silver_ddl.sql",  cfg.ddl(cfg.DDL_SCRIPTS["silver"]),  "silver"),
        ("gold_ddl.sql",    cfg.ddl(cfg.DDL_SCRIPTS["gold"]),    "gold"),
    ]
    bronze = [ld(fn, "bronze") for fn in cfg.BRONZE_LOAD_SCRIPTS]
    pre = [
        ("control_init_params.sql", cfg.load(cfg.CONTROL_SCRIPTS["init_params"]), "control"),
        ("control_stamp_bronze.sql", cfg.load(cfg.CONTROL_SCRIPTS["stamp_bronze"]), "control"),
    ]
    silver_steps = [
        [("silver_reset.sql", cfg.load(cfg.SILVER_RESET), "silver")],
        [ld(fn, "silver") for fn in cfg.SILVER_PHASE1],
        [ld(fn, "silver") for fn in cfg.SILVER_PHASE2],
    ]
    post_silver = [
        ("control_stamp_silver.sql", cfg.load(cfg.CONTROL_SCRIPTS["stamp_silver"]), "control"),
    ]
    gold_steps = [
        [ld(fn, "gold") for fn in cfg.GOLD_DIM_PHASE1],
        [ld(fn, "gold") for fn in cfg.GOLD_DIM_PHASE2],
        [ld(fn, "gold") for fn in cfg.GOLD_DIM_PHASE3],
        [ld(fn, "gold") for fn in cfg.GOLD_DIM_PHASE4],
        [ld(fn, "gold") for fn in cfg.GOLD_FCT_PHASE1],
        [ld(cfg.GOLD_FCT_PHASE2, "gold")],
    ]
    post_gold = [
        ("control_stamp_gold.sql", cfg.load(cfg.CONTROL_SCRIPTS["stamp_gold"]), "control"),
        ("validate_recon.sql", cfg.validate(cfg.VALIDATE_RECON), "control"),
    ]
    return {
        "setup": setup,
        "bronze": bronze,
        "pre": pre,
        "silver_steps": [s for s in silver_steps if s],
        "post_silver": post_silver,
        "gold_steps": [s for s in gold_steps if s],
        "post_gold": post_gold,
    }


# ---------------------------------------------------------------------------
# Execute ONE sql file on ONE connection
# ---------------------------------------------------------------------------
def exec_file(conn, run_id: str, ds: str, ctx: dict, fn: str, path: str, layer: str,
              data_dir: str, default_data_dir: str) -> Tuple[str, Optional[str]]:
    """Returns ("OK", None) or ("FAILED", "<file>: <error>"). Never raises."""
    started = utcnow()
    task_id = f"backfill_{layer}_{Path(fn).stem}"
    try:
        raw = read_sql_file(path, data_dir, default_data_dir)
        rendered = render_sql(raw, ctx)
        statements = split_statements(rendered)
        log(f"  ds={ds} file={fn} layer={layer} stmts={len(statements)}")
        for stmt in statements:
            with closing(conn.cursor()) as cur:
                cur.execute(stmt)
    except Exception as e:
        elapsed = int((utcnow() - started).total_seconds() * 1000)
        tb = traceback.format_exc()
        log(f"  ds={ds} file={fn} FAILED after {elapsed}ms: {e}")
        log(tb)
        # a failure inside BEGIN..COMMIT would leave the transaction open on this session
        try:
            with closing(conn.cursor()) as cur:
                cur.execute("ROLLBACK")
        except Exception:
            pass
        try:
            log_batch_event(conn, run_id, ds, layer, fn, task_id, "FAILED",
                            elapsed, f"{e}\n{tb}", started)
        except Exception as log_err:
            log(f"  (also failed writing C_BATCH_LOG: {log_err})")
        return ("FAILED", f"{fn}: {e}")

    # SQL succeeded; a logging failure is only a warning.
    elapsed = int((utcnow() - started).total_seconds() * 1000)
    try:
        log_batch_event(conn, run_id, ds, layer, fn, task_id, "SUCCESS",
                        elapsed, None, started)
    except Exception as log_err:
        log(f"  WARNING ds={ds} file={fn}: SQL succeeded but C_BATCH_LOG write failed: {log_err}")
    return ("OK", None)


# ---------------------------------------------------------------------------
# Phase runners
# ---------------------------------------------------------------------------
def run_parallel_phase(name: str, dates: List[str], workers: int, files: List[File],
                       cfg, run_id: str, data_dir: str, default_data_dir: str,
                       pool: ConnPool, continue_on_failure: bool) -> Dict[str, str]:
    """
    Runs `files` (in order, on ONE connection) for every date, `workers` dates at a time.
    Returns {ds: reason} for dates that failed or were not started after a failure.
    """
    failures: Dict[str, str] = {}
    stop = threading.Event()
    total = len(dates)
    t0 = time.time()

    def work(ds: str):
        if stop.is_set():
            return ds, "not started (earlier failure, fail-fast)"
        ctx = make_ctx(cfg, ds, run_id)
        conn = pool.get()
        for fn, path, layer in files:
            status, msg = exec_file(conn, run_id, ds, ctx, fn, path, layer,
                                    data_dir, default_data_dir)
            if status == "FAILED":
                if not continue_on_failure:
                    stop.set()
                return ds, msg
        return ds, None

    log(f"===== PHASE {name.upper()}: {total} dates, {workers} at a time =====")
    ex = ThreadPoolExecutor(max_workers=max(1, workers), thread_name_prefix=name)
    done = 0
    try:
        futures = [ex.submit(work, ds) for ds in dates]
        for fu in as_completed(futures):
            ds, err = fu.result()
            done += 1
            if err:
                failures[ds] = err
                log(f"[{name}] ds={ds} FAILED ({done}/{total}): {err}")
            else:
                elapsed = time.time() - t0
                eta = elapsed / done * (total - done)
                log(f"[{name}] ds={ds} done ({done}/{total}, elapsed {fmt_secs(elapsed)}, "
                    f"eta {fmt_secs(eta)})")
    except KeyboardInterrupt:
        stop.set()
        ex.shutdown(wait=False, cancel_futures=True)
        raise
    else:
        ex.shutdown(wait=True)
    log(f"===== PHASE {name.upper()} finished in {fmt_secs(time.time() - t0)} "
        f"({len(failures)} failed) =====")
    return failures


def run_step(files: List[File], ds: str, ctx: dict, run_id: str, data_dir: str,
             default_data_dir: str, pool: ConnPool,
             executor: Optional[ThreadPoolExecutor]) -> Tuple[str, Optional[str]]:
    """Runs the files of one step. One file (or no executor): on this thread's connection.
    Several files with an executor: concurrently, each on its worker thread's connection."""
    if executor is None or len(files) == 1:
        for fn, path, layer in files:
            status, msg = exec_file(pool.get(), run_id, ds, ctx, fn, path, layer,
                                    data_dir, default_data_dir)
            if status == "FAILED":
                return (status, msg)
        return ("OK", None)

    def task(item: File):
        fn, path, layer = item
        return exec_file(pool.get(), run_id, ds, ctx, fn, path, layer,
                         data_dir, default_data_dir)

    futures = [executor.submit(task, item) for item in files]
    first_fail: Optional[Tuple[str, Optional[str]]] = None
    for fu in futures:                     # wait for ALL of them before moving on
        status, msg = fu.result()
        if status == "FAILED" and first_fail is None:
            first_fail = (status, msg)
    return first_fail or ("OK", None)


def run_date_chrono(ds: str, cfg, plan: dict, run_id: str, data_dir: str,
                    default_data_dir: str, pool: ConnPool,
                    executor: Optional[ThreadPoolExecutor],
                    silver_done: bool) -> Tuple[str, Optional[str]]:
    """Chronological part for one date: init/stamp, silver (unless already done), gold,
    stamps, validate_recon, then the recon check."""
    ctx = make_ctx(cfg, ds, run_id)
    t0 = time.time()
    log(f"===== ds={ds} START (silver/gold, chronological) =====")

    steps: List[List[File]] = [[f] for f in plan["pre"]]
    if not silver_done:
        steps += plan["silver_steps"]
    steps += [[f] for f in plan["post_silver"]]
    steps += plan["gold_steps"]
    steps += [[f] for f in plan["post_gold"]]

    for files in steps:
        status, msg = run_step(files, ds, ctx, run_id, data_dir, default_data_dir,
                               pool, executor)
        if status == "FAILED":
            return ("FAILED", msg)

    try:
        passed = recon_all_passed(pool.get(), ds)
    except Exception as e:
        return ("FAILED", f"recon check could not run: {e}")
    if passed:
        log(f"===== ds={ds} PASSED ({fmt_secs(time.time() - t0)}) =====")
        return ("PASSED", None)
    log(f"===== ds={ds} RECON FAILED - see C_BATCH_RECON =====")
    return ("FAILED", "C_BATCH_RECON not all PASSED")


# ---------------------------------------------------------------------------
# Date range / summary
# ---------------------------------------------------------------------------
def date_range(start: str, end: str) -> List[str]:
    s = dt.date.fromisoformat(start)
    e = dt.date.fromisoformat(end)
    if e < s:
        raise ValueError(f"--end-date {end} < --start-date {start}")
    return [(s + dt.timedelta(days=i)).isoformat() for i in range((e - s).days + 1)]


def print_summary(results: List[Tuple[str, str, Optional[str]]]) -> int:
    log("===== SUMMARY =====")
    passed = sum(1 for _, s, _ in results if s == "PASSED")
    failed = sum(1 for _, s, _ in results if s == "FAILED")
    skipped = sum(1 for _, s, _ in results if s == "SKIPPED")
    # long runs: list every non-passed date, but only count the passed ones
    for ds, status, reason in results:
        if status != "PASSED":
            suffix = f"  ({reason})" if reason else ""
            log(f"  {ds}  {status}{suffix}")
    log(f"Totals: PASSED={passed} FAILED={failed} SKIPPED={skipped}")
    return 0 if failed == 0 else 1


def print_plan(plan: dict, args, dates: List[str], data_dir: str,
               default_data_dir: str, cfg, run_id: str):
    names = lambda files: ", ".join(f[0] for f in files)
    log(f"DRY-RUN plan for {len(dates)} dates ({dates[0]} -> {dates[-1]}):")
    log(f"  1. SETUP, once: {names(plan['setup'])}")
    log(f"  2. BRONZE, {args.bronze_workers} dates at a time: {names(plan['bronze'])}")
    if args.silver_parallel:
        flat = [f for step in plan["silver_steps"] for f in step]
        log(f"  3. SILVER (--silver-parallel), {args.silver_workers} dates at a time: {names(flat)}")
    else:
        log("  3. SILVER: runs chronologically inside step 4 (default)")
    log("  4. PER DATE, in date order, steps run one after another:")
    for f in plan["pre"]:
        log(f"       - {f[0]}")
    if not args.silver_parallel:
        for step in plan["silver_steps"]:
            tag = "together" if len(step) > 1 and args.phase_workers > 1 else "in order"
            log(f"       - [{tag}] {names(step)}")
    for f in plan["post_silver"]:
        log(f"       - {f[0]}")
    for step in plan["gold_steps"]:
        tag = "together" if len(step) > 1 and args.phase_workers > 1 else "in order"
        log(f"       - [{tag}] {names(step)}")
    for f in plan["post_gold"]:
        log(f"       - {f[0]}")
    # show the PUT rewrite for the first bronze file
    for fn, path, layer in plan["bronze"]:
        raw = read_sql_file(path, data_dir, default_data_dir)
        stmts = split_statements(render_sql(raw, make_ctx(cfg, dates[0], run_id)))
        first = next((s for s in stmts if "file://" in s), stmts[0] if stmts else "")
        log(f"  sample rendered statement from {fn}:\n    {first[:300]}")
        break


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def _run(args, start_date: str, end_date: str, pool: ConnPool,
         results: List[Tuple[str, str, Optional[str]]]) -> int:
    today = utcnow().date().isoformat()
    if end_date > today:
        log(f"NOTE: --end-date {end_date} is after today {today}; continuing "
            f"because the dataset is synthetic and extends past today.")
    if end_date > DATASET_LAST_DATE:
        log(f"WARNING: end date {end_date} is after the last dataset date {DATASET_LAST_DATE}; "
            f"those dates have no files. Set BACKFILL_END_DATE={DATASET_LAST_DATE}.")

    dates = date_range(start_date, end_date)
    log(f"Backfill {start_date} -> {end_date} ({len(dates)} dates)")

    if args.resume_from:
        resume = dt.date.fromisoformat(args.resume_from)
        dates = [d for d in dates if dt.date.fromisoformat(d) >= resume]
        log(f"--resume-from {args.resume_from}: {len(dates)} dates remain")
    if not dates:
        log("Nothing to do.")
        return 0

    cfg = load_config(args.project_root)
    default_data_dir = args.sql_data_dir
    data_dir = args.data_dir or cfg.DATA_DIR

    global DAILY_FILE_PREFIXES
    DAILY_FILE_PREFIXES = list(getattr(cfg, "EXPECTED_PREFIXES", DAILY_FILE_PREFIXES))
    log(f"PROJECT_ROOT={args.project_root}  DATA_DIR={data_dir}  "
        f"SQL_DATA_DIR(in SQL files)={default_data_dir}  DAG_ID={cfg.DAG_ID}")
    log(f"bronze_workers={args.bronze_workers} phase_workers={args.phase_workers} "
        f"silver_parallel={args.silver_parallel} silver_workers={args.silver_workers}")

    run_id = f"backfill_{start_date}_{end_date}_{utcnow().strftime('%Y%m%dT%H%M%SZ')}"
    log(f"RUN_ID={run_id}")

    plan = build_plan(cfg)

    # check_five_files for EVERY date up front, before touching Snowflake
    missing_by_date: Dict[str, List[str]] = {}
    if not args.skip_file_check:
        for ds in dates:
            m = check_five_files(data_dir, ds.replace("-", ""))
            if m:
                missing_by_date[ds] = m

    if args.dry_run:
        print_plan(plan, args, dates, data_dir, default_data_dir, cfg, run_id)
        if missing_by_date:
            log(f"  WARNING: {len(missing_by_date)} dates have missing files in {data_dir}, "
                f"first: {sorted(missing_by_date)[:5]}")
        return 0

    if missing_by_date:
        bad = sorted(missing_by_date)
        log(f"check_five_files: {len(bad)} dates have missing files in {data_dir} "
            f"(first: {bad[0]} -> {missing_by_date[bad[0]]})")
        if not args.continue_on_failure:
            log("ABORT: nothing was loaded. Fix the files, narrow the date range, or use "
                "--continue-on-failure to skip those dates.")
            return 1
        for ds in bad:
            results.append((ds, "FAILED", f"check_five_files: missing {missing_by_date[ds]}"))
        dates = [d for d in dates if d not in missing_by_date]
        if not dates:
            print_summary(results)
            return 1

    t_start = time.time()
    executor: Optional[ThreadPoolExecutor] = None
    try:
        conn = pool.get()  # main-thread connection (also validates the env vars)

        # resume: skip dates already fully PASSED
        if args.resume_from:
            keep = []
            for ds in dates:
                if recon_all_passed(conn, ds):
                    log(f"ds={ds} already PASSED - skipping (resume)")
                    results.append((ds, "SKIPPED", "already PASSED"))
                else:
                    keep.append(ds)
            dates = keep
            if not dates:
                log("Nothing left to run.")
                return 0

        # ---- 1. SETUP: DDL once ------------------------------------------------
        log("===== PHASE SETUP: DDL scripts, once =====")
        ctx0 = make_ctx(cfg, dates[0], run_id)
        for fn, path, layer in plan["setup"]:
            status, msg = exec_file(conn, run_id, dates[0], ctx0, fn, path, layer,
                                    data_dir, default_data_dir)
            if status == "FAILED":
                results.append((dates[0], "FAILED", f"setup: {msg}"))
                log("STOPPING: setup failed, nothing else was run")
                return 1

        failed: Dict[str, str] = {}

        # ---- 2. BRONZE: all dates in parallel --------------------------------------
        failed.update(run_parallel_phase(
            "bronze", dates, args.bronze_workers, plan["bronze"], cfg, run_id,
            data_dir, default_data_dir, pool, args.continue_on_failure))

        # ---- 3. SILVER (opt-in): all dates in parallel -------------------------------
        if args.silver_parallel:
            flat = [f for step in plan["silver_steps"] for f in step]
            ok_dates = [d for d in dates if d not in failed]
            failed.update(run_parallel_phase(
                "silver", ok_dates, args.silver_workers, flat, cfg, run_id,
                data_dir, default_data_dir, pool, args.continue_on_failure))

        # ---- 4. CHRONOLOGICAL: silver (default) + gold, date by date ------------------
        if args.phase_workers > 1:
            executor = ThreadPoolExecutor(max_workers=args.phase_workers,
                                          thread_name_prefix="phase")
        log(f"===== PHASE GOLD (chronological): {len(dates)} dates =====")
        for i, ds in enumerate(dates, 1):
            if ds in failed:
                results.append((ds, "FAILED", failed[ds]))
                if not args.continue_on_failure:
                    log(f"STOPPING: fail-fast on ds={ds} (failed in an earlier phase)")
                    break
                continue

            status, reason = run_date_chrono(ds, cfg, plan, run_id, data_dir,
                                             default_data_dir, pool, executor,
                                             silver_done=args.silver_parallel)
            results.append((ds, status, reason))

            elapsed = time.time() - t_start
            log(f"[gold] {i}/{len(dates)} dates, total elapsed {fmt_secs(elapsed)}")

            if status == "FAILED" and not args.continue_on_failure:
                log(f"STOPPING: fail-fast on ds={ds}")
                break
        return 0
    finally:
        if executor is not None:
            executor.shutdown(wait=True, cancel_futures=True)
        log(f"Total wall time: {fmt_secs(time.time() - t_start)}")
        # summary prints even on Ctrl+C or an unexpected error
        print_summary(results)


def main() -> int:
    args = parse_args()

    start_date = args.start_date or os.environ.get("BACKFILL_START_DATE")
    end_date = args.end_date or os.environ.get("BACKFILL_END_DATE")
    if not start_date or not end_date:
        sys.stderr.write(
            "ERROR: provide --start-date and --end-date "
            "(or set BACKFILL_START_DATE/BACKFILL_END_DATE in .env)\n"
        )
        return 2

    log_fh = None
    if args.log_file:
        log_fh = open(args.log_file, "a", encoding="utf-8")
        sys.stdout = Tee(sys.stdout, log_fh)
        sys.stderr = Tee(sys.stderr, log_fh)

    pool = ConnPool()
    results: List[Tuple[str, str, Optional[str]]] = []
    rc = 1  # if an exception escapes, the exit code stays 1
    try:
        rc = _run(args, start_date, end_date, pool, results)
    finally:
        pool.close_all()
        if log_fh:
            try:
                log_fh.close()
            except Exception:
                pass
    # the per-date summary is printed by _run; the exit code also reflects failed dates
    if rc == 0 and any(status == "FAILED" for _, status, _ in results):
        rc = 1
    return rc


if __name__ == "__main__":
    sys.exit(main())
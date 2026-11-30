"""ETL steps, kept free of Airflow so they can be tested on their own.

The DAG only wires these functions together; all the logic lives here.
"""

from __future__ import annotations

import json
import logging
import random
import re
from contextlib import contextmanager
from datetime import date
from importlib import resources
from pathlib import Path

from etl import generator

log = logging.getLogger(__name__)

TABLES = {
    "customers": generator.CUSTOMER_COLS,
    "products": generator.PRODUCT_COLS,
    "orders": generator.ORDER_COLS,
    "order_items": generator.ITEM_COLS,
}


@contextmanager
def _transaction(conn):
    """Commit on success, roll back on error. Works with psycopg2 and psycopg 3."""
    try:
        with conn.cursor() as cur:
            yield cur
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def _copy_from_file(cur, sql: str, fh) -> None:
    if hasattr(cur, "copy_expert"):  # psycopg2
        cur.copy_expert(sql, fh)
    else:  # psycopg 3
        with cur.copy(sql) as copy:
            while chunk := fh.read(1 << 16):
                copy.write(chunk)


def _statements(sql: str) -> list[str]:
    """Split a .sql file into statements (psycopg 3 runs one per execute)."""
    no_comments = re.sub(r"--[^\n]*", "", sql)
    return [s.strip() for s in no_comments.split(";") if s.strip()]


class SourceUnavailableError(ConnectionError):
    """Simulated outage of the source system (used to demo retries)."""


class DataQualityError(ValueError):
    """Batch failed a quality gate; nothing downstream should trust it."""


def extract(batch_date: date, landing_dir: str | Path,
            flaky_rate: float = 0.0, try_number: int = 1) -> dict[str, int]:
    """Pull the day's export from the source into the landing zone.

    flaky_rate > 0 makes the first attempt fail with that probability, so you
    can watch Airflow retry it (the retry then succeeds).
    """
    if try_number == 1 and flaky_rate > 0 and random.random() < flaky_rate:
        raise SourceUnavailableError(f"source export for {batch_date} timed out (simulated)")
    counts = generator.write_export(batch_date, landing_dir)
    log.info("extracted %s -> %s", batch_date, counts)
    return counts


def load_raw(conn, batch_date: date, landing_dir: str | Path) -> dict[str, int]:
    """Replace the batch_date partition of every raw table with the landed files.

    Delete + insert inside one transaction: either the whole day is reloaded
    or nothing changes. Running it twice leaves the same rows.
    """
    folder = Path(landing_dir) / f"dt={batch_date.isoformat()}"
    counts = {}
    with _transaction(conn) as cur:
        for table, cols in TABLES.items():
            col_list = ", ".join(cols)
            cur.execute(f"DELETE FROM raw.{table} WHERE batch_date = %s", (batch_date,))
            cur.execute(f"CREATE TEMP TABLE tmp_{table} ON COMMIT DROP AS "
                        f"SELECT {col_list} FROM raw.{table} WITH NO DATA")
            with (folder / f"{table}.csv").open(encoding="utf-8") as fh:
                _copy_from_file(cur, f"COPY tmp_{table} ({col_list}) FROM STDIN "
                                     "WITH (FORMAT csv, HEADER true)", fh)
            cur.execute(f"INSERT INTO raw.{table} ({col_list}, batch_date) "
                        f"SELECT {col_list}, %s FROM tmp_{table}", (batch_date,))
            counts[table] = cur.rowcount
    log.info("loaded raw %s -> %s", batch_date, counts)
    return counts


def transform(conn, batch_date: date) -> dict:
    """raw -> clean for one batch. Returns stats used by the quality gate."""
    sql = resources.files("etl").joinpath("sql/transform.sql").read_text(encoding="utf-8")
    params = {"batch_date": batch_date}
    with _transaction(conn) as cur:
        for stmt in _statements(sql):
            cur.execute(stmt, params if "%(" in stmt else None)
        stats = {}
        for table, stg in [("customers", "stg_customers"), ("products", "stg_products"),
                           ("orders", "stg_orders"), ("order_items", "stg_items")]:
            cur.execute(
                f"SELECT count(*), "
                f"count(*) FILTER (WHERE reject_reason IS NULL AND rn = 1) FROM {stg}")
            staged, accepted = cur.fetchone()
            stats[table] = {"staged": staged, "accepted": accepted}
        cur.execute("SELECT source_table, count(*) FROM audit.rejected_rows "
                    "WHERE batch_date = %s GROUP BY 1", (batch_date,))
        for table, n in cur.fetchall():
            stats[table]["rejected"] = n
    for s in stats.values():
        s.setdefault("rejected", 0)
    log.info("transformed %s -> %s", batch_date, stats)
    return stats


def quality_check(stats: dict, raw_counts: dict[str, int], max_reject_ratio: float = 0.10) -> None:
    """Fail the batch if numbers don't reconcile or too much data was rejected."""
    problems = []
    for table, s in stats.items():
        if s["staged"] != raw_counts[table]:
            problems.append(f"{table}: staged {s['staged']} != raw {raw_counts[table]}")
        if s["accepted"] + s["rejected"] != s["staged"]:
            problems.append(f"{table}: accepted {s['accepted']} + rejected {s['rejected']} "
                            f"!= staged {s['staged']}")
        if s["staged"] and s["rejected"] / s["staged"] > max_reject_ratio:
            problems.append(f"{table}: reject ratio {s['rejected'] / s['staged']:.1%} "
                            f"> {max_reject_ratio:.0%}")
    if stats["orders"]["accepted"] == 0:
        problems.append("orders: no valid rows in batch")
    if problems:
        raise DataQualityError("; ".join(problems))
    log.info("quality gate passed")


def record_run(conn, batch_date: date, run_id: str, raw_counts: dict, stats: dict) -> None:
    rejected = sum(s["rejected"] for s in stats.values())
    with _transaction(conn) as cur:
        cur.execute("""
            INSERT INTO audit.pipeline_runs
                (batch_date, run_id, raw_rows, rejected_rows, clean_orders, clean_items)
            VALUES (%s, %s, %s::jsonb, %s, %s, %s)
            ON CONFLICT (batch_date) DO UPDATE
            SET run_id = EXCLUDED.run_id, raw_rows = EXCLUDED.raw_rows,
                rejected_rows = EXCLUDED.rejected_rows, clean_orders = EXCLUDED.clean_orders,
                clean_items = EXCLUDED.clean_items, finished_at = now()
        """, (batch_date, run_id, json.dumps(raw_counts), rejected,
              stats["orders"]["accepted"], stats["order_items"]["accepted"]))


def record_failure(conn, dag_id: str, task_id: str, run_id: str, batch_date: date | None,
                   try_number: int | None, will_retry: bool, error: str) -> None:
    with _transaction(conn) as cur:
        cur.execute("""
            INSERT INTO audit.task_failures
                (dag_id, task_id, run_id, batch_date, try_number, will_retry, error)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, (dag_id, task_id, run_id, batch_date, try_number, will_retry, error[:2000]))

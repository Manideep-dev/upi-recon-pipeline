"""S4: copy the results that changed in this micro-batch to Postgres, for the API.

One transaction per micro-batch: readers see all of it or nothing.

Safe to repeat: the rows to copy are found by the _batch_id stored in the Delta table,
not by "what did I change just now". So if the job dies after writing Delta but before
Postgres, the repeated micro-batch still finds and copies the same rows.
"""
import os
from datetime import datetime

from pyspark.sql import functions as F

from pipeline.serving.db import connect
from pipeline.serving.load_postgres import copy_rows
from streaming.tables import ROOT, table_exists

SCHEMA_PATH = os.path.join(os.path.dirname(__file__), "schema.sql")
COLUMNS = [
    "rrn", "business_date", "txn_id", "merchant_id", "ledger_amount", "status", "reason", "is_final", "revision",
    "status_since", "sale_rows", "settled_sale_rows", "pending_sale_rows", "reversal_rows", "bank_credits",
    "settlement_amount_off", "bank_amount_off", "settlement_net_amount", "bank_credited_amount", "cutoff_date",
]


def ensure_stream_schema() -> None:
    conn = connect()
    try:
        with conn, conn.cursor() as cur, open(SCHEMA_PATH) as f:
            cur.execute(f.read())
    finally:
        conn.close()


def upsert_batch(spark, batch_id: int, removed: list, events: int, sim_now, started_at: datetime, root: str = ROOT) -> int:
    """Upsert the rows of recon_live last changed by this micro-batch. Returns how many."""
    path, written = f"{root}/gold/recon_live", 0
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS if c != "rrn")
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            if removed:  # payments whose ledger record was withdrawn
                cur.execute("DELETE FROM stream_recon_live WHERE rrn = ANY(%s)", (removed,))
            if table_exists(spark, path):
                changed = spark.read.format("delta").load(path).where(F.col("_batch_id") == batch_id)
                # COPY into a temporary table first (fast), then one upsert.
                cur.execute("CREATE TEMP TABLE staged (LIKE stream_recon_live) ON COMMIT DROP")
                written = copy_rows(cur, "staged", COLUMNS, changed)
                cur.execute(
                    f"INSERT INTO stream_recon_live ({', '.join(COLUMNS)}) SELECT {', '.join(COLUMNS)} FROM staged "
                    f"ON CONFLICT (rrn) DO UPDATE SET {updates}")
            cur.execute(
                """INSERT INTO stream_batches (batch_id, events, rows_written, sim_time, started_at, committed_at)
                   VALUES (%s, %s, %s, %s, %s, clock_timestamp())
                   ON CONFLICT (batch_id) DO UPDATE SET rows_written = EXCLUDED.rows_written,
                       sim_time = EXCLUDED.sim_time, committed_at = EXCLUDED.committed_at""",
                (batch_id, events, written, sim_now, started_at))
    finally:
        conn.close()
    return written

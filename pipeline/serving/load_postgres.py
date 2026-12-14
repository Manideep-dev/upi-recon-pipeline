"""D6: load gold results for business dates into the Postgres serving DB.

    gold/recon_results           -> recon_daily_summary     (status totals per date, computed here)
    gold/recon_exceptions        -> recon_exceptions        (only non-matched payments)
    gold/merchant_daily_summary  -> merchant_daily_summary

Idempotent and atomic: in ONE transaction it deletes the requested dates from
each table and inserts them again. A rerun gives the same rows, and the API
never sees a half-loaded day (readers see the old data until COMMIT).

Rows are streamed with Postgres COPY (fast bulk insert) via psycopg2, which is
already in the image, so no JDBC driver is needed.

Run (after reconcile.py and merchant_summary.py for the same dates):
    docker compose exec airflow-scheduler python /opt/project/pipeline/serving/load_postgres.py \
        --start-date 2026-11-01 --end-date 2026-11-07
"""
import argparse
import csv
import io
import time
from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.serving.db import connect, ensure_schema, table_columns
from pipeline.spark_session import get_spark, lake_path


def gold_frames(spark, start: date, end: date) -> dict:
    """Postgres table name -> Spark DataFrame holding exactly the rows to load."""
    in_range = F.col("business_date").between(F.lit(start), F.lit(end))
    gold = lambda name: spark.read.format("delta").load(lake_path("gold", name)).where(in_range)  # noqa: E731
    results = gold("recon_results")
    return {
        "recon_daily_summary": results.groupBy("business_date", "status").agg(
            F.count("*").alias("payments"), F.sum("ledger_amount").alias("ledger_amount")
        ),
        "recon_exceptions": gold("recon_exceptions"),
        "merchant_daily_summary": gold("merchant_daily_summary"),
    }


def copy_rows(cur, table: str, columns: list, df: DataFrame) -> int:
    """Stream a DataFrame into a table with COPY, in batches so memory stays flat."""
    sql = f"COPY {table} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv)"
    total, buf = 0, io.StringIO()
    writer = csv.writer(buf)

    def flush():
        buf.seek(0)
        cur.copy_expert(sql, buf)
        buf.seek(0)
        buf.truncate()

    for row in df.select(*columns).toLocalIterator():
        writer.writerow(row)
        total += 1
        if total % 100_000 == 0:
            flush()
    flush()
    return total


def load(spark, start: date, end: date) -> dict:
    frames = gold_frames(spark, start, end)
    loaded = {}
    conn = connect()
    try:
        ensure_schema(conn)
        conn.commit()
        with conn:  # one transaction: commits on success, rolls back on any error
            with conn.cursor() as cur:
                for table, df in frames.items():
                    cols = table_columns(conn, table)
                    cur.execute(f"DELETE FROM {table} WHERE business_date BETWEEN %s AND %s", (start, end))
                    loaded[table] = copy_rows(cur, table, cols, df)
    finally:
        conn.close()
    return loaded


def main() -> None:
    parser = argparse.ArgumentParser(description="Load gold tables into the Postgres serving DB.")
    parser.add_argument("--start-date", required=True, type=date.fromisoformat)
    parser.add_argument("--end-date", required=True, type=date.fromisoformat)
    args = parser.parse_args()
    if args.end_date < args.start_date:
        raise SystemExit("--end-date must be on or after --start-date")

    spark = get_spark("load-postgres")
    t0 = time.time()
    loaded = load(spark, args.start_date, args.end_date)
    for table, rows in loaded.items():
        print(f"  {table:<24} {rows:>9,} rows")
    print(f"Loaded {args.start_date}..{args.end_date} into Postgres in {time.time() - t0:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()

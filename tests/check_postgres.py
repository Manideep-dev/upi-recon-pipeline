"""D6 check: does the Postgres serving DB hold exactly what gold says?

Compares, for the business dates in Postgres, row counts and amounts against the
gold Delta tables, and looks at the pipeline run log. Prints a fingerprint of
the served exceptions: load the same dates again and it must not change.

Run (after load_postgres.py or a DAG run):
    docker compose exec airflow-scheduler python /opt/project/tests/check_postgres.py
Exits 1 if any check fails.
"""
import sys

from pyspark.sql import functions as F

from pipeline.serving.db import connect
from pipeline.spark_session import get_spark, lake_path


def pg(sql: str) -> list:
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()
    finally:
        conn.close()


def main() -> int:
    first, last = pg("SELECT min(business_date), max(business_date) FROM recon_daily_summary")[0]
    if first is None:
        print("FAIL  Postgres has no data. Run load_postgres.py or a recon DAG first.")
        return 1
    spark = get_spark("check-postgres")
    in_range = F.col("business_date").between(F.lit(first), F.lit(last))
    gold = lambda name: spark.read.format("delta").load(lake_path("gold", name)).where(in_range)  # noqa: E731

    results = gold("recon_results")
    g_status = {(r.business_date, r.status): (r.n, r.amt) for r in
                results.groupBy("business_date", "status").agg(F.count("*").alias("n"), F.sum("ledger_amount").alias("amt")).collect()}
    p_status = {(d, s): (n, amt) for d, s, n, amt in pg("SELECT business_date, status, payments, ledger_amount FROM recon_daily_summary")}

    g_exc = gold("recon_exceptions").agg(F.count("*").alias("n"), F.sum("ledger_amount").alias("amt")).first()
    p_exc = pg("SELECT count(*), sum(ledger_amount) FROM recon_exceptions")[0]
    g_sum = gold("merchant_daily_summary").agg(F.count("*").alias("n"), F.sum("ledger_amount").alias("amt"),
                                                F.sum("exception_payments").alias("exc")).first()
    p_sum = pg("SELECT count(*), sum(ledger_amount), sum(exception_payments) FROM merchant_daily_summary")[0]
    exc_no_matched = pg("SELECT count(*) FROM recon_exceptions WHERE status = 'matched'")[0][0]
    fingerprint = pg("SELECT md5(string_agg(rrn || ':' || status || ':' || ledger_amount, ',' ORDER BY rrn)) FROM recon_exceptions")[0][0]
    runs = pg("SELECT dag_id, status, data_start, data_end, finished_at - started_at FROM pipeline_runs ORDER BY started_at DESC LIMIT 5")
    spark.stop()

    checks = [
        ("daily status totals match gold (count and amount, every date x status)", g_status == p_status,
         f"{len(p_status)} date-status rows, {sum(n for n, _ in p_status.values()):,} payments"),
        ("exceptions match gold", (g_exc.n, g_exc.amt) == p_exc, f"{p_exc[0]:,} rows, INR {p_exc[1]:,}"),
        ("no matched payment in the exceptions table", exc_no_matched == 0, f"{exc_no_matched}"),
        ("merchant summary matches gold", (g_sum.n, g_sum.amt, g_sum.exc) == p_sum,
         f"{p_sum[0]:,} merchant-days, INR {p_sum[1]:,}"),
        ("pipeline run log has runs", len(runs) > 0, f"{len(runs)} recent"),
    ]
    print(f"Business dates in Postgres: {first}..{last}")
    failed = 0
    for name, ok, detail in checks:
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")
    print("\nRecent pipeline runs:")
    for dag_id, status, ds, de, took in runs:
        print(f"  {dag_id:<20} {status:<8} {ds}..{de}  took {took}")
    print(f"\nfingerprint={fingerprint}")
    print(f"{len(checks) - failed}/{len(checks)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

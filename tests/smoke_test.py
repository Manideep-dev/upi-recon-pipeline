"""D1 smoke test: proves every service in the stack works end to end.

Run inside the stack:
    docker compose exec airflow-scheduler python /opt/project/tests/smoke_test.py

Checks:
  1. Spark can write a Delta table to MinIO over s3a://, read it back, and
     an overwrite of the same table gives the same result (idempotency basics).
  2. Postgres "recon" serving DB accepts a connection and a query.
  3. Airflow webserver reports a healthy metadata DB and scheduler.
Exits 1 if any check fails.
"""
import json
import os
import sys
import urllib.request

import psycopg2

from pipeline.spark_session import get_spark, lake_path


def check_spark_delta_minio() -> str:
    spark = get_spark("d1-smoke-test")
    path = lake_path("_smoke", "delta_check")
    rows = [("rrn-001", 100.0), ("rrn-002", 250.5), ("rrn-003", 75.25)]
    df = spark.createDataFrame(rows, ["rrn", "amount"])

    # Write twice with overwrite: the table must still hold exactly 3 rows.
    df.write.format("delta").mode("overwrite").save(path)
    df.write.format("delta").mode("overwrite").save(path)

    back = spark.read.format("delta").load(path)
    count = back.count()
    total = back.agg({"amount": "sum"}).collect()[0][0]
    versions = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").count()
    spark.stop()

    assert count == 3, f"expected 3 rows, got {count}"
    assert abs(total - 425.75) < 1e-9, f"expected sum 425.75, got {total}"
    assert versions >= 2, f"expected >=2 Delta versions, got {versions}"
    return f"{path}: {count} rows, sum={total}, delta versions={versions}"


def check_postgres() -> str:
    with psycopg2.connect(os.environ["RECON_DB_URL"]) as conn, conn.cursor() as cur:
        cur.execute("SELECT current_database(), version()")
        db, version = cur.fetchone()
    assert db == "recon", f"connected to {db}, expected recon"
    return f"db={db}, {version.split(',')[0]}"


def check_airflow() -> str:
    with urllib.request.urlopen("http://airflow-webserver:8080/health", timeout=10) as resp:
        health = json.load(resp)
    meta = health["metadatabase"]["status"]
    sched = health["scheduler"]["status"]
    assert meta == "healthy" and sched == "healthy", f"metadatabase={meta}, scheduler={sched}"
    return f"metadatabase={meta}, scheduler={sched}"


def main() -> int:
    checks = [
        ("Spark + Delta + MinIO", check_spark_delta_minio),
        ("Postgres (recon DB)", check_postgres),
        ("Airflow", check_airflow),
    ]
    failed = 0
    for name, check in checks:
        try:
            print(f"PASS  {name}: {check()}")
        except Exception as exc:  # report every failure, not just the first
            failed += 1
            print(f"FAIL  {name}: {exc}")
    print(f"\n{len(checks) - failed}/{len(checks)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

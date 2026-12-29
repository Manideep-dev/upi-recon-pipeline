"""S2 check: is streaming silver the same as batch silver for the replayed payments?

Run (after stream_job.py has processed a finished replay):
    docker compose exec stream python /opt/project/tests/check_stream_silver.py
Exits 1 if any check fails.
"""
import sys

from pyspark.sql import functions as F

from pipeline.silver.rules import SOURCES
from pipeline.spark_session import get_spark, lake_path
from streaming.common import load_config
from streaming.replayer import select_rows
from streaming.tables import ROOT, table_exists


def main() -> int:
    spark = get_spark("check-stream-silver")
    spark.conf.set("spark.sql.shuffle.partitions", 16)
    payments = select_rows(spark, load_config()["replay"])["ledger"].select("rrn").distinct().cache()
    checks = []
    for source, spec in SOURCES.items():
        # Lineage and _copies are left out: they depend on how often an event was sent, not on the data.
        cols = [*spec["columns"], spec["date_col"]]
        stream = spark.read.format("delta").load(f"{ROOT}/silver/{source}").select(*cols).cache()
        batch = spark.read.format("delta").load(lake_path("silver", source)).join(
            payments, "rrn", "left_semi").select(*cols).cache()
        n_stream, n_batch = stream.count(), batch.count()
        missing, extra = batch.exceptAll(stream).count(), stream.exceptAll(batch).count()
        checks.append((f"{source}: streaming silver = batch silver", n_stream == n_batch > 0 and missing == extra == 0,
                       f"{n_stream:,} vs {n_batch:,} rows, {missing} missing, {extra} extra"))
        unique = stream.select(*spec["key"]).distinct().count()
        checks.append((f"{source}: one row per key", unique == n_stream, f"{unique:,} keys"))
        path = f"{ROOT}/silver/_quarantine/{source}"
        bad = spark.read.format("delta").load(path).count() if table_exists(spark, path) else 0
        checks.append((f"{source}: nothing quarantined, as in batch", bad == 0, f"{bad} rows"))

    failed = 0
    for name, ok, detail in checks:
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")
    print(f"\n{len(checks) - failed}/{len(checks)} checks passed")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

"""D2 check: is the bronze ledger complete and sane?

Run (after generate_ledger.py and `ingest.py --source ledger`):
    docker compose exec airflow-scheduler python /opt/project/tests/check_ledger_bronze.py

It also prints a fingerprint of the business columns. Run the generator and
ingest again, rerun this check, and the fingerprint and counts must be
identical: that is the idempotency proof.
Exits 1 if any check fails.
"""
import sys
from functools import reduce
from operator import or_

from pyspark.sql import functions as F

from generator.common import load_config
from pipeline.spark_session import get_spark, lake_path

BUSINESS_COLS = ["txn_id", "order_id", "rrn", "merchant_id", "payer_vpa", "amount", "currency", "status", "txn_ts"]


def main() -> int:
    cfg = load_config()["ledger"]
    spark = get_spark("check-ledger-bronze")
    df = spark.read.format("delta").load(lake_path("bronze", "ledger")).cache()

    total = df.count()
    per_day = {r.business_date: r["count"] for r in df.groupBy("business_date").count().collect()}
    stats = df.agg(
        F.countDistinct("rrn").alias("distinct_rrn"),
        F.countDistinct("txn_id").alias("distinct_txn_id"),
        F.sum(reduce(or_, [F.col(c).isNull() for c in BUSINESS_COLS]).cast("int")).alias("rows_with_nulls"),
        F.sum((~F.col("rrn").rlike(r"^\d{12}$")).cast("int")).alias("bad_rrn"),
        F.min(F.col("amount").cast("decimal(12,2)")).alias("min_amount"),
        F.max(F.col("amount").cast("decimal(12,2)")).alias("max_amount"),
        F.sum(F.col("amount").cast("decimal(12,2)").isNull().cast("int")).alias("bad_amount"),
        F.avg((F.col("status") == "FAILED").cast("int")).alias("failed_share"),
        F.sum(F.col("_source_file").isNull().cast("int")).alias("no_lineage"),
        # Fingerprint: order-independent hash sum of every business column of every row.
        F.sum(F.xxhash64(*BUSINESS_COLS) % 1_000_000_007).alias("fingerprint"),
    ).first()

    # Merchant skew: share of transactions held by the top 10% of merchants.
    merchants = df.groupBy("merchant_id").count().orderBy(F.desc("count")).collect()
    top_n = max(1, len(merchants) // 10)
    top_share = sum(m["count"] for m in merchants[:top_n]) / total

    expected_per_day = cfg["total_rows"] / cfg["num_days"]
    checks = [
        ("total rows == config total_rows", total == cfg["total_rows"], f"{total:,}"),
        ("one partition per configured day", len(per_day) == cfg["num_days"], f"{len(per_day)} days"),
        ("rows spread evenly across days", all(abs(c - expected_per_day) <= 1 for c in per_day.values()),
         ", ".join(f"{d}: {c:,}" for d, c in sorted(per_day.items()))),
        ("rrn is unique", stats.distinct_rrn == total, f"{stats.distinct_rrn:,} distinct"),
        ("txn_id is unique", stats.distinct_txn_id == total, f"{stats.distinct_txn_id:,} distinct"),
        ("rrn is 12 digits", stats.bad_rrn == 0, f"{stats.bad_rrn} bad"),
        ("no nulls in business columns", stats.rows_with_nulls == 0, f"{stats.rows_with_nulls} rows"),
        ("amounts parse and are in range",
         stats.bad_amount == 0 and cfg["amount_min"] <= stats.min_amount and stats.max_amount <= cfg["amount_max"],
         f"min={stats.min_amount}, max={stats.max_amount}"),
        ("failed share close to config", abs(stats.failed_share - cfg["failed_rate"]) < 0.005,
         f"{stats.failed_share:.4f} vs {cfg['failed_rate']}"),
        ("merchant volume is skewed", top_share > 0.30,
         f"top {top_n} of {len(merchants)} merchants hold {top_share:.1%} of txns"),
        ("every row has lineage (_source_file)", stats.no_lineage == 0, f"{stats.no_lineage} missing"),
    ]

    failed = 0
    for name, ok, detail in checks:
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")
    print(f"\nfingerprint={stats.fingerprint}")
    print(f"{len(checks) - failed}/{len(checks)} checks passed")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

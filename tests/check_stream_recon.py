"""S3 check: do the final live results equal the batch results and the answer key?

Run (after stream_job.py has processed a finished replay):
    docker compose exec stream python /opt/project/tests/check_stream_recon.py
Exits 1 if any check fails.
"""
import sys

from pyspark.sql import functions as F

from generator.common import load_config as load_generator_config
from pipeline.recon.reconcile import AMOUNT_COLS, COUNT_COLS, FLAG_COLS
from pipeline.spark_session import get_spark, lake_path
from streaming.common import load_config
from streaming.replayer import select_rows
from streaming.tables import ROOT


def main() -> int:
    spark = get_spark("check-stream-recon")
    spark.conf.set("spark.sql.shuffle.partitions", 16)
    payments = select_rows(spark, load_config()["replay"])["ledger"].select("rrn").distinct().cache()
    load = lambda path: spark.read.format("delta").load(path)  # noqa: E731

    live = load(f"{ROOT}/gold/recon_live").cache()
    batch = load(lake_path("gold", "recon_results")).join(payments, "rrn", "left_semi").cache()
    labels = load(lake_path(load_generator_config()["paths"]["ground_truth"])).join(payments, "rrn", "left_semi").cache()

    n_live, n_batch, n_labels = live.count(), batch.count(), labels.count()
    cols = ["business_date", "rrn", "txn_id", "merchant_id", "ledger_amount", "status", "reason",
            *COUNT_COLS, *FLAG_COLS, *AMOUNT_COLS, "cutoff_date"]
    missing = batch.select(*cols).exceptAll(live.select(*cols)).count()
    extra = live.select(*cols).exceptAll(batch.select(*cols)).count()
    scored = labels.join(live.select("rrn", "status"), "rrn", "left")
    correct = scored.where(F.col("status") == F.col("expected_status")).count()
    faults = scored.where(F.col("expected_status") != "matched")
    n_faults, caught = faults.count(), faults.where(F.col("status") == F.col("expected_status")).count()
    not_final = live.where(~F.col("is_final")).count()

    live.groupBy("status", "is_final").count().orderBy(F.desc("count")).show(truncate=False)
    live.groupBy("revision").count().orderBy("revision").show()

    checks = [
        ("one row per payment", live.select("rrn").distinct().count() == n_live, f"{n_live:,} rows"),
        ("every payment is final after the replay", not_final == 0, f"{not_final} not final"),
        ("live = batch: status, reason, evidence and amounts", n_live == n_batch > 0 and missing == extra == 0,
         f"{n_live:,} vs {n_batch:,} payments, {missing} missing, {extra} extra"),
        ("accuracy against the answer key 100%", correct == n_labels > 0, f"{correct:,}/{n_labels:,}"),
        ("all injected faults caught", caught == n_faults > 0, f"{caught:,}/{n_faults:,}"),
    ]
    failed = 0
    for name, ok, detail in checks:
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")
    print(f"\n{len(checks) - failed}/{len(checks)} checks passed")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

"""D5: merchant daily settlement summary, built from the recon results.

    gold/recon_results  ->  gold/merchant_daily_summary   one row per merchant per business date

What a merchant (or our ops team) wants to know for a day:
    how many payments and how much money the ledger says they took,
    how much of it was matched end to end,
    how much the network settled and the bank actually credited,
    how many payments ended in each exception status.

Idempotent: replaces only the requested business dates (Delta replaceWhere).

Run (after reconcile.py for the same dates):
    docker compose exec airflow-scheduler python /opt/project/pipeline/gold/merchant_summary.py \
        --start-date 2026-11-01 --end-date 2026-11-07
"""
import argparse
import time
from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.recon.reconcile import load_rules
from pipeline.spark_session import get_spark, lake_path


def build_summary(results: DataFrame, statuses: list) -> DataFrame:
    is_matched = F.col("status") == "matched"
    amount = F.col("ledger_amount")
    # One count column per status, in the rules file's order, e.g. payments_duplicate.
    per_status = [F.sum((F.col("status") == s).cast("int")).alias(f"payments_{s}") for s in statuses]
    return (
        results.groupBy("business_date", "merchant_id")
        .agg(
            F.count("*").alias("payments"),
            F.sum(amount).alias("ledger_amount"),
            F.sum(is_matched.cast("int")).alias("matched_payments"),
            F.sum(F.when(is_matched, amount).otherwise(0)).alias("matched_amount"),
            F.sum((~is_matched).cast("int")).alias("exception_payments"),
            F.sum(F.when(~is_matched, amount).otherwise(0)).alias("exception_amount"),
            F.sum("settlement_net_amount").alias("settled_amount"),
            F.sum("bank_credited_amount").alias("bank_credited_amount"),
            *per_status,
        )
        # Positive = the merchant received more than the ledger says (e.g. paid twice);
        # negative = money still owed to the merchant.
        .withColumn("bank_minus_ledger", F.col("bank_credited_amount") - F.col("ledger_amount"))
        .withColumn("match_rate", F.round(F.col("matched_payments") / F.col("payments"), 4))
    )


def run(spark, start: date, end: date) -> DataFrame:
    statuses = [r["status"] for r in load_rules()["statuses"]]
    results = (
        spark.read.format("delta").load(lake_path("gold", "recon_results"))
        .where(F.col("business_date").between(F.lit(start), F.lit(end)))
    )
    if results.isEmpty():
        raise SystemExit(f"No recon results for {start}..{end}. Run reconcile.py first.")
    summary = build_summary(results, statuses).cache()
    (
        summary.repartition("business_date")  # D8: one file per date, one writer per task
        .write.format("delta").mode("overwrite")
        .option("replaceWhere", f"business_date BETWEEN '{start}' AND '{end}'")
        .partitionBy("business_date")
        .save(lake_path("gold", "merchant_daily_summary"))
    )
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the merchant daily settlement summary.")
    parser.add_argument("--start-date", required=True, type=date.fromisoformat)
    parser.add_argument("--end-date", required=True, type=date.fromisoformat)
    args = parser.parse_args()

    spark = get_spark("merchant-summary")
    t0 = time.time()
    summary = run(spark, args.start_date, args.end_date)
    elapsed = time.time() - t0
    print("Largest merchants on the first day:")
    summary.where(F.col("business_date") == args.start_date).orderBy(F.desc("ledger_amount")).select(
        "merchant_id", "payments", "ledger_amount", "matched_amount", "exception_payments",
        "bank_credited_amount", "bank_minus_ledger", "match_rate",
    ).show(5, truncate=False)
    print(f"Merchant summary: {summary.count()} merchant-days in {elapsed:.1f}s -> {lake_path('gold', 'merchant_daily_summary')}")
    spark.stop()


if __name__ == "__main__":
    main()

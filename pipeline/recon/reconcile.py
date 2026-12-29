"""D5: the reconciliation engine. Gives every SUCCESS payment exactly one status.

    silver/ledger + silver/settlement + silver/bank  ->  gold/recon_results     every payment, its status and evidence
                                                         gold/recon_exceptions  only the payments that are not matched

Three steps, each in its own function:
  1. scope     which payments we reconcile (SUCCESS ledger payments for the dates)
  2. evidence  what the settlement report and bank statement show for each payment,
               up to the cutoff date (business date + settlement_lag_days)
  3. decide    apply the decision table from recon_rules.yaml: first matching rule wins

The join key is rrn, which links all three sources.

Idempotent: both gold tables replace only the requested business dates
(Delta replaceWhere), and the cutoff fixes which records count, so a rerun
gives the same statuses.

Run:
    docker compose exec airflow-scheduler python /opt/project/pipeline/recon/reconcile.py \
        --start-date 2026-11-01 --end-date 2026-11-07
"""
import argparse
import os
import time
from datetime import date, timedelta

import yaml
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.spark_session import get_spark, lake_path

RULES_PATH = os.path.join(os.path.dirname(__file__), "recon_rules.yaml")

# The seven statuses CLAUDE.md allows. The rules file may not invent others.
ALLOWED_STATUSES = {
    "matched", "amount_mismatch", "missing_in_settlement", "missing_in_bank",
    "duplicate", "reversed_or_refunded", "pending",
}

# Evidence columns the rules may use. Counts default to 0, flags to false.
COUNT_COLS = ["sale_rows", "settled_sale_rows", "pending_sale_rows", "reversal_rows", "bank_credits"]
FLAG_COLS = ["settlement_amount_off", "bank_amount_off"]
AMOUNT_COLS = ["settlement_net_amount", "bank_credited_amount"]


def load_rules(path: str = RULES_PATH) -> dict:
    with open(path) as f:
        rules = yaml.safe_load(f)
    statuses = [r["status"] for r in rules["statuses"]]
    unknown = set(statuses) - ALLOWED_STATUSES
    if unknown:
        raise ValueError(f"Unknown statuses in {path}: {sorted(unknown)}")
    if len(statuses) != len(set(statuses)):
        raise ValueError(f"A status appears twice in {path}")
    if rules["statuses"][-1]["when"].strip().lower() != "true":
        raise ValueError(f"The last rule in {path} must be a catch-all (when: \"true\")")
    return rules


# ------------------------------------------------------------------ 1. scope
def payments_in_scope(spark, start: date, end: date) -> DataFrame:
    """SUCCESS ledger payments for the business dates. One row per payment (rrn is unique)."""
    return (
        spark.read.format("delta").load(lake_path("silver", "ledger"))
        .where(F.col("business_date").between(F.lit(start), F.lit(end)))
        .where(F.col("status") == "SUCCESS")
        .select("business_date", "rrn", "txn_id", "merchant_id", F.col("amount").alias("ledger_amount"))
    )


# --------------------------------------------------------------- 2. evidence
def build_evidence(spark, payments: DataFrame, rules: dict, start: date, end: date) -> DataFrame:
    """Read the silver settlement and bank dates we need, then work out the evidence."""
    last_cutoff = end + timedelta(days=rules["settlement_lag_days"])

    def silver(source: str, date_col: str) -> DataFrame:
        df = spark.read.format("delta").load(lake_path("silver", source))
        return df.where(F.col(date_col).between(F.lit(start), F.lit(last_cutoff)))  # read only the files we need

    return evidence_from_records(payments, silver("settlement", "settlement_date"), silver("bank", "value_date"), rules)


def evidence_from_records(payments: DataFrame, settlement: DataFrame, bank: DataFrame, rules: dict) -> DataFrame:
    """One row per payment with counts and flags from settlement and bank, up to the cutoff.

    Works on any DataFrames with the silver columns, so the streaming project uses it too.
    """
    lag, tol = rules["settlement_lag_days"], rules["amount_tolerance_inr"]
    keys = payments.select("rrn", "business_date", "ledger_amount")
    cutoff = F.date_add("business_date", lag)  # the last day a record still counts for this payment

    def differs(amount_col: str):
        return F.abs(F.col(amount_col) - F.col("ledger_amount")) > tol

    # --- Settlement report: what the network says ---
    settlement = (
        settlement.join(keys, "rrn")                         # keep lines of payments in scope
        .where(F.col("settlement_date") <= cutoff)           # ignore lines after this payment's cutoff
    )
    is_sale, is_reversal = F.col("txn_type") == "SALE", F.col("txn_type") == "REVERSAL"
    is_settled = F.col("settlement_status") == "SETTLED"
    settlement_ev = settlement.groupBy("rrn").agg(
        F.sum(is_sale.cast("int")).alias("sale_rows"),
        F.sum((is_sale & is_settled).cast("int")).alias("settled_sale_rows"),
        F.sum((is_sale & (F.col("settlement_status") == "PENDING")).cast("int")).alias("pending_sale_rows"),
        F.sum(is_reversal.cast("int")).alias("reversal_rows"),
        F.max(is_sale & differs("amount")).alias("settlement_amount_off"),
        # Net money the network settled: settled sales minus reversals.
        F.sum(F.when(is_sale & is_settled, F.col("amount")).when(is_reversal, -F.col("amount")).otherwise(0))
        .alias("settlement_net_amount"),
    )

    # --- Bank statement: what actually reached the merchant ---
    bank = bank.join(keys, "rrn").where(F.col("value_date") <= cutoff)
    bank_ev = bank.groupBy("rrn").agg(
        F.count("*").alias("bank_credits"),
        F.max(differs("amount")).alias("bank_amount_off"),
        F.sum("amount").alias("bank_credited_amount"),
    )

    # Payments with no lines at all get 0 counts, false flags and 0 amounts.
    return (
        payments.join(settlement_ev, "rrn", "left")
        .join(bank_ev, "rrn", "left")
        .fillna(0, COUNT_COLS)
        .fillna(False, FLAG_COLS)
        .fillna(0, AMOUNT_COLS)
        .withColumn("cutoff_date", cutoff)
    )


# ----------------------------------------------------------------- 3. decide
def decide_status(evidence: DataFrame, rules: dict) -> DataFrame:
    """Turn the decision table into one CASE WHEN: rules in file order, first match wins."""
    status_sql = "CASE " + " ".join(f"WHEN ({r['when']}) THEN '{r['status']}'" for r in rules["statuses"]) + " END"
    reasons = F.create_map(*[F.lit(x) for r in rules["statuses"] for x in (r["status"], r["reason"])])
    return evidence.withColumn("status", F.expr(status_sql)).withColumn("reason", reasons[F.col("status")])


# --------------------------------------------------------------------- run
def run(spark, start: date, end: date) -> DataFrame:
    rules = load_rules()
    payments = payments_in_scope(spark, start, end)
    results = decide_status(build_evidence(spark, payments, rules, start, end), rules).select(
        "business_date", "rrn", "txn_id", "merchant_id", "ledger_amount", "status", "reason",
        *COUNT_COLS, *FLAG_COLS, *AMOUNT_COLS, "cutoff_date",
        F.current_timestamp().alias("_recon_run_at"),
    ).cache()

    dates = f"business_date BETWEEN '{start}' AND '{end}'"
    for name, df in [("recon_results", results), ("recon_exceptions", results.where(F.col("status") != "matched"))]:
        (
            df.repartition("business_date")  # D8: one file per date, one writer per task
            .write.format("delta").mode("overwrite")
            .option("replaceWhere", dates)
            .partitionBy("business_date")
            .save(lake_path("gold", name))
        )
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Reconcile ledger, settlement and bank for business dates.")
    parser.add_argument("--start-date", required=True, type=date.fromisoformat)
    parser.add_argument("--end-date", required=True, type=date.fromisoformat)
    args = parser.parse_args()
    if args.end_date < args.start_date:
        raise SystemExit("--end-date must be on or after --start-date")

    spark = get_spark("recon")
    t0 = time.time()
    results = run(spark, args.start_date, args.end_date)
    elapsed = time.time() - t0
    results.groupBy("status").agg(F.count("*").alias("payments"), F.sum("ledger_amount").alias("ledger_amount")) \
        .orderBy(F.desc("payments")).show(truncate=False)
    print(f"Recon for {args.start_date}..{args.end_date} in {elapsed:.1f}s -> {lake_path('gold', 'recon_results')}")
    spark.stop()


if __name__ == "__main__":
    main()

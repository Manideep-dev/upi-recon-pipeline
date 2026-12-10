"""D3 check: do the settlement and bank files really contain the faults the labels claim?

For every labelled payment it collects the evidence from bronze settlement and
bank (how many rows, PENDING / REVERSAL flags, amounts vs the ledger), and
checks the evidence matches the injected fault. If this passes, the labels are
a trustworthy answer key for recon in D5.

Run (after generate_downstream.py and ingest.py for settlement and bank):
    docker compose exec airflow-scheduler python /opt/project/tests/check_downstream.py
Exits 1 if any check fails.
"""
import sys

from pyspark.sql import functions as F

from generator.common import load_config
from pipeline.spark_session import get_spark, lake_path


def main() -> int:
    cfg = load_config()
    spark = get_spark("check-downstream")

    labels = spark.read.format("delta").load(lake_path(cfg["paths"]["ground_truth"])).cache()
    ledger = spark.read.format("delta").load(lake_path("bronze", "ledger"))
    settle = spark.read.format("delta").load(lake_path("bronze", "settlement")).withColumn(
        "amount", F.col("amount").cast("decimal(12,2)")
    )
    bank = spark.read.format("delta").load(lake_path("bronze", "bank")).withColumn(
        "amount", F.col("amount").cast("decimal(12,2)")
    )
    ledger_amount = labels.select("rrn", F.col("amount").alias("ledger_amount"))

    # --- Evidence per rrn from the settlement report ---
    s = settle.join(ledger_amount, "rrn", "left")
    s_ev = s.groupBy("rrn").agg(
        F.count("*").alias("s_rows"),
        F.countDistinct("settlement_id").alias("s_ids"),
        F.max((F.col("settlement_status") == "PENDING").cast("int")).alias("s_pending"),
        F.max((F.col("txn_type") == "REVERSAL").cast("int")).alias("s_reversal"),
        F.max(((F.col("txn_type") == "SALE") & (F.col("amount") != F.col("ledger_amount"))).cast("int")).alias("s_amount_off"),
        F.min(F.when(F.col("settlement_status") == "PENDING", F.col("settlement_date"))).alias("s_pending_date"),
        F.max(F.when(F.col("settlement_status") == "SETTLED", F.col("settlement_date"))).alias("s_settled_date"),
    )
    # --- Evidence per rrn from the bank statement ---
    b = bank.join(ledger_amount, "rrn", "left")
    b_ev = b.groupBy("rrn").agg(
        F.count("*").alias("b_rows"),
        F.countDistinct("bank_txn_id").alias("b_ids"),
        F.max((F.col("amount") != F.col("ledger_amount")).cast("int")).alias("b_amount_off"),
        F.max("value_date").alias("b_value_date"),
    )

    ev = labels.join(s_ev, "rrn", "left").join(b_ev, "rrn", "left").fillna(0, ["s_rows", "s_ids", "b_rows", "b_ids"])
    c = F.col
    t1 = F.date_add("business_date", cfg["downstream"]["settlement_lag_days"])  # normal settlement date
    from_settlement = c("fault_source") == "settlement"

    # What the files must show for each fault (mirrors the table in generate_downstream.py).
    evidence_ok = (
        F.when(c("injected_fault") == "none",
               (c("s_rows") == 1) & (c("s_pending") == 0) & (c("s_reversal") == 0) & (c("s_amount_off") == 0)
               & (c("b_rows") == 1) & (c("b_amount_off") == 0))
        .when(c("injected_fault") == "missing_in_settlement", (c("s_rows") == 0) & (c("b_rows") == 0))
        .when(c("injected_fault") == "missing_in_bank", (c("s_rows") == 1) & (c("s_pending") == 0) & (c("b_rows") == 0))
        .when(c("injected_fault") == "amount_mismatch",
              (c("s_rows") == 1) & (c("b_rows") == 1) & (c("b_amount_off") == 1)
              & (c("s_amount_off") == from_settlement.cast("int")))
        .when(c("injected_fault") == "duplicate", (c("s_rows") == 2) & (c("s_ids") == 2) & (c("b_rows") == 2) & (c("b_ids") == 2))
        .when(c("injected_fault") == "reversed", (c("s_reversal") == 1) & (c("b_rows") == 0))
        .when(c("injected_fault") == "late_arrival",
              (c("s_pending") == 1) & (c("s_pending_date") == t1) & (c("s_settled_date") > t1)
              & (c("b_rows") == 1) & (c("b_value_date") > t1))
        .when(c("injected_fault") == "exact_duplicate_row",
              F.when(from_settlement, (c("s_rows") == 2) & (c("s_ids") == 1) & (c("b_rows") == 1))
              .otherwise((c("s_rows") == 1) & (c("b_rows") == 2) & (c("b_ids") == 1)))
        .otherwise(False)
    )
    per_fault = {
        r.injected_fault: (r.n, r.bad)
        for r in ev.groupBy("injected_fault")
        .agg(F.count("*").alias("n"), F.sum((~evidence_ok).cast("int")).alias("bad"))
        .collect()
    }

    total_labels = labels.count()
    success_in_ledger = ledger.where(c("status") == "SUCCESS").count()
    orphans_s = settle.join(labels, "rrn", "left_anti").count()  # downstream rows with no SUCCESS payment
    orphans_b = bank.join(labels, "rrn", "left_anti").count()
    fingerprint = sum(
        df.select(F.sum(F.xxhash64(*cols) % 1_000_000_007)).first()[0]
        for df, cols in [
            (labels, ["rrn", "injected_fault", "expected_status"]),
            (settle, ["settlement_id", "rrn", "txn_type", "amount", "settlement_status", "settlement_date"]),
            (bank, ["bank_txn_id", "rrn", "amount", "value_date"]),
        ]
    )

    checks = [
        ("one label per SUCCESS ledger payment", total_labels == success_in_ledger,
         f"{total_labels:,} labels vs {success_in_ledger:,} SUCCESS payments"),
        ("no settlement rows without a SUCCESS payment", orphans_s == 0, f"{orphans_s} orphans"),
        ("no bank rows without a SUCCESS payment", orphans_b == 0, f"{orphans_b} orphans"),
    ]
    for fault, rate in [("none", None), *cfg["faults"].items()]:
        n, bad = per_fault.get(fault, (0, 0))
        share = n / total_labels
        # Rate within 10% of config (random sampling noise is ~2% at these sizes).
        rate_ok = rate is None or abs(share - rate) <= 0.1 * rate
        rate_txt = "" if rate is None else f", share {share:.4f} vs {rate}"
        checks.append((f"{fault}: files match labels", n > 0 and bad == 0 and rate_ok, f"{n:,} payments, {bad} wrong{rate_txt}"))

    failed = 0
    for name, ok, detail in checks:
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")
    print(f"\nfingerprint={fingerprint}")
    print(f"{len(checks) - failed}/{len(checks)} checks passed")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

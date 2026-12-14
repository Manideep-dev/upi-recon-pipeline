"""D3: generate the settlement report and bank statement, with injected faults,
plus the ground-truth labels that say what recon SHOULD find.

Input:  the same ledger as D2 (rebuilt in memory from the same seed, so it is identical)
Output:
    s3a://lake/landing/settlement/settlement_date=YYYY-MM-DD/*.csv   what the network settled
    s3a://lake/landing/bank/value_date=YYYY-MM-DD/*.csv              what reached the merchant's bank
    s3a://lake/ground_truth/recon_labels   (Delta)                   expected status per payment

Only SUCCESS payments go downstream. FAILED payments moved no money, so they
never appear in settlement or bank files and are not part of recon.

Each SUCCESS payment gets at most one fault (rates in config.yaml):
    fault                  settlement report                    bank statement           expected status
    none                   1 SALE row, SETTLED                  1 credit                 matched
    missing_in_settlement  nothing                              nothing                  missing_in_settlement
    missing_in_bank        1 SALE row, SETTLED                  nothing                  missing_in_bank
    amount_mismatch        amount 1-10% off (if source=settl.)  credit of the wrong amt  amount_mismatch
                           (if source=bank: settlement is right, only the bank credit is off)
    duplicate              2 SALE rows, 2 settlement ids        2 credits                duplicate
    reversed               SALE row + REVERSAL row              nothing (nets to zero)   reversed_or_refunded
    late_arrival           T+1: PENDING row; later: SETTLED row  credit on the later day  pending (at T+1)
    exact_duplicate_row    same line twice in one file (settlement or bank)               matched

Run:
    docker compose exec airflow-scheduler python /opt/project/generator/generate_downstream.py
"""
import time

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from generator.common import load_config, uniform
from generator.generate_ledger import build_ledger
from pipeline.spark_session import get_spark, lake_path

# What recon should conclude for each injected fault.
FAULT_TO_STATUS = {
    "none": "matched",
    "missing_in_settlement": "missing_in_settlement",
    "missing_in_bank": "missing_in_bank",
    "amount_mismatch": "amount_mismatch",
    "duplicate": "duplicate",
    "reversed": "reversed_or_refunded",
    "late_arrival": "pending",
    "exact_duplicate_row": "matched",  # a delivery glitch, not a money problem: silver removes the copy
}


def assign_faults(spark, cfg: dict) -> DataFrame:
    """Return SUCCESS ledger payments with the fault each one gets, plus helper columns."""
    seed, down = cfg["seed"], cfg["downstream"]
    txns = build_ledger(spark, cfg).where(F.col("status") == "SUCCESS")

    # Pick a fault with one random number per payment and cumulative bands:
    # u < r1 -> fault 1, u < r1+r2 -> fault 2, ... otherwise "none".
    u = uniform(seed, "fault", key="rrn")
    fault, upper = None, 0.0
    for name, rate in cfg["faults"].items():
        upper += rate
        fault = F.when(u < upper, name) if fault is None else fault.when(u < upper, name)
    txns = txns.withColumn("fault", fault.otherwise("none"))

    # For faults that can sit in either file, pick which one (50/50).
    txns = txns.withColumn(
        "fault_source",
        F.when(
            F.col("fault").isin("amount_mismatch", "exact_duplicate_row"),
            F.when(uniform(seed, "fault_source", key="rrn") < 0.5, "settlement").otherwise("bank"),
        ),
    )

    # Wrong amount for mismatches: 1%-10% higher or lower than the ledger amount.
    pct = F.lit(down["mismatch_pct_min"]) + uniform(seed, "mismatch_pct", key="rrn") * (
        down["mismatch_pct_max"] - down["mismatch_pct_min"]
    )
    sign = F.when(uniform(seed, "mismatch_sign", key="rrn") < 0.5, -1).otherwise(1)
    txns = txns.withColumn("wrong_amount", F.round(F.col("amount") * (1 + sign * pct), 2).cast("decimal(12,2)"))

    # Dates: normal settlement is T+1; late ones settle 1..late_extra_days_max days after that.
    lag = down["settlement_lag_days"]
    extra = 1 + F.floor(uniform(seed, "late_days", key="rrn") * down["late_extra_days_max"]).cast("int")
    txns = txns.withColumn("settle_date", F.date_add("business_date", lag)).withColumn(
        "late_settle_date", F.date_add("business_date", lag + extra)
    )

    status_map = F.create_map(*[F.lit(x) for kv in FAULT_TO_STATUS.items() for x in kv])
    return txns.withColumn("expected_status", status_map[F.col("fault")]).cache()


def settlement_rows(df: DataFrame, seq: int, txn_type: str, status: Column, date_col: str, amount: Column) -> DataFrame:
    """One settlement report line per input row."""
    return df.select(
        F.concat(F.lit("STL"), "rrn", F.lit(f"-{seq}")).alias("settlement_id"),
        "rrn",
        "merchant_id",
        F.lit(txn_type).alias("txn_type"),
        amount.cast("decimal(12,2)").alias("amount"),
        status.alias("settlement_status"),
        F.col("business_date").alias("txn_date"),
        F.col(date_col).alias("settlement_date"),
    )


def bank_rows(df: DataFrame, seq: int, date_col: str, amount: Column) -> DataFrame:
    """One bank statement credit line per input row."""
    return df.select(
        F.concat(F.lit("BNK"), "rrn", F.lit(f"-{seq}")).alias("bank_txn_id"),
        F.concat(F.lit("ACC"), F.substring("merchant_id", 2, 5)).alias("account_no"),
        "rrn",
        amount.cast("decimal(12,2)").alias("amount"),
        F.lit("CR").alias("dr_cr"),
        F.concat(F.lit("UPI SETTLEMENT RRN "), "rrn").alias("narration"),
        F.col(date_col).alias("value_date"),
    )


def build_settlement(txns: DataFrame) -> DataFrame:
    fault, source = F.col("fault"), F.col("fault_source")
    settled_amount = F.when((fault == "amount_mismatch") & (source == "settlement"), F.col("wrong_amount")).otherwise(
        F.col("amount")
    )
    # Main line for every payment the network knows about. Late ones are only PENDING at T+1.
    main = settlement_rows(
        txns.where(fault != "missing_in_settlement"),
        1,
        "SALE",
        F.when(fault == "late_arrival", "PENDING").otherwise("SETTLED"),
        "settle_date",
        settled_amount,
    )
    late = settlement_rows(txns.where(fault == "late_arrival"), 2, "SALE", F.lit("SETTLED"), "late_settle_date", F.col("amount"))
    dup = settlement_rows(txns.where(fault == "duplicate"), 2, "SALE", F.lit("SETTLED"), "settle_date", F.col("amount"))
    rev = settlement_rows(txns.where(fault == "reversed"), 2, "REVERSAL", F.lit("SETTLED"), "settle_date", F.col("amount"))
    exact_copy = settlement_rows(
        txns.where((fault == "exact_duplicate_row") & (source == "settlement")),
        1, "SALE", F.lit("SETTLED"), "settle_date", F.col("amount"),
    )  # identical to its main line
    return main.unionByName(late).unionByName(dup).unionByName(rev).unionByName(exact_copy)


def build_bank(txns: DataFrame) -> DataFrame:
    fault, source = F.col("fault"), F.col("fault_source")
    # For any mismatch the bank receives the wrong amount: either the network settled it
    # wrong (and paid that), or the bank credit itself is off.
    credited = F.when(fault == "amount_mismatch", F.col("wrong_amount")).otherwise(F.col("amount"))
    no_credit_at_t1 = ["missing_in_settlement", "missing_in_bank", "reversed", "late_arrival"]
    main = bank_rows(txns.where(~fault.isin(no_credit_at_t1)), 1, "settle_date", credited)
    late = bank_rows(txns.where(fault == "late_arrival"), 1, "late_settle_date", F.col("amount"))
    dup = bank_rows(txns.where(fault == "duplicate"), 2, "settle_date", F.col("amount"))
    exact_copy = bank_rows(
        txns.where((fault == "exact_duplicate_row") & (source == "bank")), 1, "settle_date", F.col("amount")
    )
    return main.unionByName(late).unionByName(dup).unionByName(exact_copy)


def write_csv_by_date(df: DataFrame, date_col: str, path: str) -> None:
    """One CSV per date; only the dates present are replaced (idempotent)."""
    (
        df.repartition(date_col)
        .write.mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .option("header", True)
        .partitionBy(date_col)
        .csv(path)
    )


def main() -> None:
    cfg = load_config()
    paths = cfg["paths"]
    spark = get_spark("generate-downstream")
    t0 = time.time()

    txns = assign_faults(spark, cfg)

    write_csv_by_date(build_settlement(txns), "settlement_date", lake_path(paths["landing_settlement"]))
    write_csv_by_date(build_bank(txns), "value_date", lake_path(paths["landing_bank"]))

    labels = txns.select(
        "business_date", "rrn", "txn_id", "merchant_id", "amount",
        F.col("fault").alias("injected_fault"), "fault_source", "expected_status",
    )
    labels.repartition("business_date").write.format("delta").mode("overwrite").partitionBy("business_date").save(lake_path(paths["ground_truth"]))

    print(f"Wrote settlement, bank and labels in {time.time() - t0:.1f}s")
    labels_df = spark.read.format("delta").load(lake_path(paths["ground_truth"]))
    labels_df.groupBy("injected_fault", "expected_status").count().orderBy(F.desc("count")).show(truncate=False)
    for name, col in [("settlement", "settlement_date"), ("bank", "value_date")]:
        print(f"{name} rows per {col}:")
        spark.read.option("header", True).csv(lake_path(paths[f"landing_{name}"])).groupBy(col).count().orderBy(col).show()
    spark.stop()


if __name__ == "__main__":
    main()

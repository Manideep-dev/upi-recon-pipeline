"""D2: generate the synthetic platform ledger and drop it as daily CSV exports.

What it writes:
    s3a://lake/landing/ledger/business_date=YYYY-MM-DD/part-*.csv
One CSV per business date, like a daily export from the platform's database.

Ledger = what OUR platform says it processed. Every row is one UPI payment:
    txn_id, order_id, rrn, merchant_id, payer_vpa, amount, currency, status, txn_ts

Clean data only. Faults (duplicates, missing records, mismatches, reversals)
are injected in D3, into the settlement and bank files.

Run:
    docker compose exec airflow-scheduler python /opt/project/generator/generate_ledger.py
"""
import math
import time

from pyspark.sql import functions as F

from generator.common import load_config, uniform
from pipeline.spark_session import get_spark, lake_path

# Fake UPI handles for payer VPAs (e.g. user004211@okbank). Synthetic, not real banks.
PAYER_HANDLES = ["okbank", "paysafe", "upiwallet", "fastpay", "ybl-demo"]


def build_ledger(spark, cfg: dict):
    seed = cfg["seed"]
    led = cfg["ledger"]

    # One row per transaction. "id" = 0 .. total_rows-1 is the base for everything else.
    df = spark.range(led["total_rows"])

    # Spread rows evenly over the days: row 0 -> day 0, row 1 -> day 1, ...
    df = df.withColumn(
        "business_date",
        F.date_add(F.lit(led["start_date"]).cast("date"), (F.col("id") % led["num_days"]).cast("int")),
    )

    # Time of day: a random second within the business date (IST).
    seconds_into_day = F.floor(uniform(seed, "time") * 86400)
    df = df.withColumn(
        "txn_ts",
        F.timestamp_seconds(F.unix_timestamp(F.col("business_date").cast("timestamp")) + seconds_into_day),
    )

    # IDs. All derived from the row id, so they are unique by construction.
    df = (
        df.withColumn("txn_id", F.concat(F.lit("TXN"), F.lpad(F.col("id").cast("string"), 10, "0")))
        .withColumn("order_id", F.concat(F.lit("ORD"), F.lpad(F.col("id").cast("string"), 10, "0")))
        # RRN = 12 digits: last digit of year (1) + day of year (3) + sequence (8).
        # Loosely modelled on real RRNs; unique while total_rows < 100M.
        .withColumn(
            "rrn",
            F.concat(
                (F.year("business_date") % 10).cast("string"),
                F.lpad(F.dayofyear("business_date").cast("string"), 3, "0"),
                F.lpad(F.col("id").cast("string"), 8, "0"),
            ),
        )
    )

    # Merchant: u ** skew pushes values toward 0, so low merchant numbers get
    # many more transactions (a few big merchants, a long tail of small ones).
    merchant_idx = F.floor(F.pow(uniform(seed, "merchant"), F.lit(led["merchant_skew"])) * led["num_merchants"])
    df = df.withColumn("merchant_id", F.concat(F.lit("M"), F.lpad((merchant_idx + 1).cast("string"), 5, "0")))

    # Payer VPA, e.g. user004211@okbank.
    payer_num = F.floor(uniform(seed, "payer") * 200_000)
    handle_idx = F.floor(uniform(seed, "handle") * len(PAYER_HANDLES)).cast("int")
    df = df.withColumn(
        "payer_vpa",
        F.concat(
            F.lit("user"),
            F.lpad(payer_num.cast("string"), 6, "0"),
            F.lit("@"),
            F.element_at(F.array(*[F.lit(h) for h in PAYER_HANDLES]), handle_idx + 1),
        ),
    )

    # Amount: log-uniform between min and max, so many small payments and few large ones.
    log_min, log_max = math.log(led["amount_min"]), math.log(led["amount_max"])
    amount = F.exp(F.lit(log_min) + uniform(seed, "amount") * (log_max - log_min))
    df = df.withColumn("amount", F.round(amount, 2).cast("decimal(12,2)"))

    df = df.withColumn("currency", F.lit("INR"))

    # Status: a small share of payments FAILED (no money moved, so they never settle).
    df = df.withColumn(
        "status", F.when(uniform(seed, "status") < led["failed_rate"], "FAILED").otherwise("SUCCESS")
    )

    return df.select(
        "txn_id",
        "order_id",
        "rrn",
        "merchant_id",
        "payer_vpa",
        "amount",
        "currency",
        "status",
        F.date_format("txn_ts", "yyyy-MM-dd HH:mm:ss").alias("txn_ts"),
        "business_date",
    )


def main() -> None:
    cfg = load_config()
    spark = get_spark("generate-ledger")
    start = time.time()

    ledger = build_ledger(spark, cfg)
    out = lake_path(cfg["paths"]["landing_ledger"])

    # repartition by date -> all rows of one date sit in one task -> one CSV file per date.
    # Dynamic partition overwrite replaces only the dates being written (idempotent reruns).
    (
        ledger.repartition("business_date")
        .write.mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .option("header", True)
        .partitionBy("business_date")
        .csv(out)
    )

    elapsed = time.time() - start
    print(f"Wrote ledger CSVs to {out} in {elapsed:.1f}s")
    spark.read.option("header", True).csv(out).groupBy("business_date").count().orderBy("business_date").show()
    spark.stop()


if __name__ == "__main__":
    main()

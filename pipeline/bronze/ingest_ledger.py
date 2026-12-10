"""D2: load the platform ledger CSV exports into the bronze Delta table.

    landing/ledger/business_date=.../*.csv  ->  bronze/ledger (Delta, partitioned by business_date)

Bronze rule: keep the data exactly as received. Every column stays a string,
so a bad value (e.g. amount "12,O0") is kept, not lost; typing and quality
checks happen in silver (D4). Two lineage columns are added:
    _source_file   which CSV the row came from
    _ingested_at   when this load ran

Idempotent: only the requested dates are replaced (Delta replaceWhere), so
rerunning a date range gives the same rows, never duplicates.

Run:
    docker compose exec airflow-scheduler python /opt/project/pipeline/bronze/ingest_ledger.py \
        --start-date 2026-11-01 --end-date 2026-11-07
"""
import argparse
import time
from datetime import date, timedelta

from pyspark.sql import functions as F

from pipeline.spark_session import get_spark, lake_path

LANDING = lake_path("landing", "ledger")
BRONZE = lake_path("bronze", "ledger")


def ingest(spark, start: date, end: date) -> int:
    # Read business_date from the folder name as plain text, not a guessed type.
    spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")

    raw = (
        spark.read.option("header", True)
        .option("inferSchema", False)  # bronze keeps everything as strings
        .csv(LANDING)
        .withColumn("business_date", F.to_date("business_date"))
        .where(F.col("business_date").between(F.lit(start), F.lit(end)))  # only reads those folders
    )

    # Fail loudly if an expected daily export is missing, instead of silently loading less.
    expected = {start + timedelta(days=i) for i in range((end - start).days + 1)}
    found = {r.business_date for r in raw.select("business_date").distinct().collect()}
    missing = sorted(expected - found)
    if missing:
        raise SystemExit(f"Missing ledger exports for: {', '.join(map(str, missing))}")

    bronze = raw.withColumn("_source_file", F.col("_metadata.file_path")).withColumn(
        "_ingested_at", F.current_timestamp()
    )

    # Overwrite ONLY the partitions for these dates; other dates in the table are untouched.
    (
        bronze.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"business_date BETWEEN '{start}' AND '{end}'")
        .partitionBy("business_date")
        .save(BRONZE)
    )
    return spark.read.format("delta").load(BRONZE).where(F.col("business_date").between(start, end)).count()


def main() -> None:
    parser = argparse.ArgumentParser(description="Load ledger CSV exports into bronze Delta.")
    parser.add_argument("--start-date", required=True, type=date.fromisoformat)
    parser.add_argument("--end-date", required=True, type=date.fromisoformat)
    args = parser.parse_args()
    if args.end_date < args.start_date:
        raise SystemExit("--end-date must be on or after --start-date")

    spark = get_spark("bronze-ingest-ledger")
    t0 = time.time()
    rows = ingest(spark, args.start_date, args.end_date)
    print(f"Bronze ledger: {rows} rows for {args.start_date}..{args.end_date} in {time.time() - t0:.1f}s -> {BRONZE}")
    spark.stop()


if __name__ == "__main__":
    main()

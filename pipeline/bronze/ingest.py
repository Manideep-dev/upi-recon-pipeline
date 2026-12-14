"""Load raw CSV files from the landing zone into bronze Delta tables.

    landing/<source>/<date_col>=YYYY-MM-DD/*.csv  ->  bronze/<source> (Delta, partitioned by <date_col>)

Sources:
    ledger      platform ledger          one folder per business_date
    settlement  NPCI/acquirer report     one folder per settlement_date
    bank        bank statement credits   one folder per value_date

Bronze rule: keep the data exactly as received. Every column stays a string,
so a bad value is kept, not lost; typing, dedup and quality checks happen in
silver (D4). Even exact duplicate lines are kept here. Two lineage columns are added:
    _source_file   which CSV the row came from
    _ingested_at   when this load ran

Idempotent: only the requested dates are replaced (Delta replaceWhere), so
rerunning a date range gives the same rows, never duplicates.

Run:
    docker compose exec airflow-scheduler python /opt/project/pipeline/bronze/ingest.py \
        --source ledger --start-date 2026-11-01 --end-date 2026-11-07
"""
import argparse
import time
from datetime import date, timedelta

from pyspark.sql import functions as F

from pipeline.spark_session import get_spark, lake_path

# source name -> the date column its files are partitioned by
SOURCES = {
    "ledger": "business_date",
    "settlement": "settlement_date",
    "bank": "value_date",
}


def ingest(spark, source: str, start: date, end: date) -> int:
    date_col = SOURCES[source]
    landing, bronze_path = lake_path("landing", source), lake_path("bronze", source)

    # Read the date from the folder name as plain text, not a guessed type.
    spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")

    raw = (
        spark.read.option("header", True)
        .option("inferSchema", False)  # bronze keeps everything as strings
        .csv(landing)
        .withColumn(date_col, F.to_date(date_col))
        .where(F.col(date_col).between(F.lit(start), F.lit(end)))  # only reads those folders
    )

    # Fail loudly if an expected daily file is missing, instead of silently loading less.
    expected = {start + timedelta(days=i) for i in range((end - start).days + 1)}
    found = {r[0] for r in raw.select(date_col).distinct().collect()}
    missing = sorted(expected - found)
    if missing:
        raise SystemExit(f"Missing {source} files for: {', '.join(map(str, missing))}")

    bronze = raw.withColumn("_source_file", F.col("_metadata.file_path")).withColumn(
        "_ingested_at", F.current_timestamp()
    )

    # Overwrite ONLY the partitions for these dates; other dates in the table are untouched.
    (
        # D8: one task per date -> one file per date, one open Parquet writer per task.
        bronze.repartition(date_col)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"{date_col} BETWEEN '{start}' AND '{end}'")
        .partitionBy(date_col)
        .save(bronze_path)
    )
    return spark.read.format("delta").load(bronze_path).where(F.col(date_col).between(start, end)).count()


def main() -> None:
    parser = argparse.ArgumentParser(description="Load landing CSV files into a bronze Delta table.")
    parser.add_argument("--source", required=True, choices=sorted(SOURCES))
    parser.add_argument("--start-date", required=True, type=date.fromisoformat)
    parser.add_argument("--end-date", required=True, type=date.fromisoformat)
    args = parser.parse_args()
    if args.end_date < args.start_date:
        raise SystemExit("--end-date must be on or after --start-date")

    spark = get_spark(f"bronze-ingest-{args.source}")
    t0 = time.time()
    rows = ingest(spark, args.source, args.start_date, args.end_date)
    print(
        f"Bronze {args.source}: {rows} rows for {args.start_date}..{args.end_date} "
        f"in {time.time() - t0:.1f}s -> {lake_path('bronze', args.source)}"
    )
    spark.stop()


if __name__ == "__main__":
    main()

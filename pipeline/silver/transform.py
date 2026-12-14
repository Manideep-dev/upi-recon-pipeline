"""D4: bronze -> silver. Type the data, quarantine bad rows, remove duplicates,
and write a data quality report.

    bronze/<source>                ->  silver/<source>                (typed, one row per key)
                                       silver/_quarantine/<source>    (bad rows, raw strings + reasons)
                                       silver/_dq_report              (one row per source, date and check)

Steps for each source (rules live in pipeline/silver/rules.py):
  1. Validate every bronze row against its contract: required columns, types,
     formats, allowed values, amount range, and a date sanity rule.
     A row that breaks any rule goes to quarantine with ALL its reasons.
  2. Cast the good rows to their silver types.
  3. Remove exact duplicate rows (same business values, e.g. a line delivered
     twice in a file). The copy count is kept in _copies.
  4. Key check: if one key (txn_id / settlement_id / bank_txn_id) still has
     two DIFFERENT versions, we cannot know which is true, so every version
     goes to quarantine. Silver never guesses.
  5. Referential sanity (settlement and bank only): count rows whose rrn is not
     in the silver ledger, or points to a FAILED payment, or a different merchant.
     These rows STAY in silver: they are exactly what recon must flag in D5.
     They are reported as warnings.

What dedup does NOT do: two settlement rows with different settlement_ids for the
same rrn are a business duplicate (paid twice). Both stay; recon flags them.

Idempotent: silver, quarantine and report replace only the requested dates
(Delta replaceWhere), so reruns give identical results.
Fails (exit 1) after writing everything if a day's quarantine share is above
MAX_QUARANTINE_SHARE.

Run (ledger first: settlement and bank are checked against silver ledger):
    docker compose exec airflow-scheduler python /opt/project/pipeline/silver/transform.py \
        --source ledger --start-date 2026-11-01 --end-date 2026-11-07
"""
import argparse
import time
from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from pipeline.silver.rules import MAX_QUARANTINE_SHARE, REFERENCE_LOOKBACK_DAYS, SOURCES
from pipeline.spark_session import get_spark, lake_path

LINEAGE_COLS = ["_source_file", "_ingested_at"]


# ---------------------------------------------------------------- 1. validate
def row_rules(source: str) -> list:
    """(error name, condition that is TRUE when the row is bad) for one source.

    Conditions work on the raw bronze strings. A null condition counts as "not bad",
    so a null value only fails the 'null:' rule, not the format rules too.
    """
    spec = SOURCES[source]
    raw = F.col
    rules = []
    for c in spec["required"]:
        rules.append((f"null:{c}", raw(c).isNull() | (F.trim(raw(c)) == "")))
    for c, t in spec["columns"].items():
        if t != "string":  # value present but does not parse as its type
            rules.append((f"bad_type:{c}", raw(c).isNotNull() & raw(c).cast(t).isNull()))
    for c, pattern in spec["patterns"].items():
        rules.append((f"bad_format:{c}", ~raw(c).rlike(pattern)))
    for c, values in spec["allowed"].items():
        rules.append((f"not_allowed:{c}", ~raw(c).isin(values)))

    amount = raw("amount").cast("decimal(12,2)")
    rules.append(("amount_not_positive", amount <= 0))
    rules.append(("amount_over_limit", amount > spec["amount_max"]))

    # One date sanity rule per source.
    if source == "ledger":
        rules.append(("txn_ts_not_on_business_date", F.to_date(raw("txn_ts").cast("timestamp")) != raw("business_date")))
    elif source == "settlement":
        rules.append(("settled_before_txn_date", raw("settlement_date") < raw("txn_date").cast("date")))
    return rules


def validate(bronze: DataFrame, source: str) -> DataFrame:
    """Adds _dq_errors: the list of rules this row breaks (empty list = good row)."""
    checks = [F.when(bad, F.lit(name)) for name, bad in row_rules(source)]
    return bronze.withColumn("_dq_errors", F.filter(F.array(*checks), lambda e: e.isNotNull()))


# ---------------------------------------------------- 2-4. type, dedup, keys
def to_silver(valid_raw: DataFrame, source: str):
    """Good raw rows -> (silver rows, raw rows of keys with conflicting versions)."""
    spec = SOURCES[source]
    date_col, key = spec["date_col"], spec["key"]
    business = list(spec["columns"]) + [date_col]

    typed = valid_raw.select(
        *[F.col(c).cast(t).alias(c) for c, t in spec["columns"].items()], date_col, *LINEAGE_COLS
    )

    # 3. Exact duplicates: identical business values collapse to one row.
    # min() picks the lineage deterministically, so reruns give the same row.
    deduped = typed.groupBy(*business).agg(
        F.min("_source_file").alias("_source_file"),
        F.min("_ingested_at").alias("_ingested_at"),
        F.count("*").alias("_copies"),
    )

    # 4. After exact dedup, a key must appear once. More than once = conflicting versions.
    versions = deduped.withColumn("_versions", F.count("*").over(Window.partitionBy(*key)))
    silver = versions.where("_versions = 1").drop("_versions").withColumn("_silver_loaded_at", F.current_timestamp())
    conflict_keys = versions.where("_versions > 1").select(*key).distinct()
    conflicts = valid_raw.join(conflict_keys, key, "left_semi").withColumn(
        "_dq_errors", F.array(F.lit("conflicting_versions_of_key"))
    )
    return silver, conflicts


# -------------------------------------------------------- 5. referential sanity
def referential_warnings(silver: DataFrame, source: str) -> DataFrame:
    """Per date: rows whose rrn does not line up with the silver ledger. Rows are NOT removed."""
    date_col = SOURCES[source]["date_col"]
    try:
        ledger = spark_of(silver).read.format("delta").load(lake_path("silver", "ledger"))
    except Exception as exc:  # AnalysisException when the table does not exist yet
        raise SystemExit("Silver ledger not found. Run --source ledger first.") from exc

    # D8 partition pruning: read only the ledger dates these records can refer to,
    # not the whole ledger. For a daily run that is ~8 days instead of the full history.
    first, last = silver.agg(F.min(date_col), F.max(date_col)).first()
    ledger = ledger.where(
        F.col("business_date").between(F.date_sub(F.lit(first), REFERENCE_LOOKBACK_DAYS), F.lit(last))
    )
    led = ledger.select("rrn", F.col("status").alias("_l_status"), F.col("merchant_id").alias("_l_merchant"))
    j = silver.join(led, "rrn", "left")
    if source == "settlement":
        merchant_differs = F.col("merchant_id") != F.col("_l_merchant")
    else:  # bank: account ACC00012 belongs to merchant M00012 (synthetic mapping)
        merchant_differs = F.regexp_replace("account_no", "^ACC", "M") != F.col("_l_merchant")
    warns = {
        "ref:rrn_not_in_ledger": F.col("_l_status").isNull(),
        "ref:rrn_is_failed_payment": F.col("_l_status") == "FAILED",
        "ref:merchant_differs_from_ledger": merchant_differs,
    }
    aggs = [F.sum(F.coalesce(cond, F.lit(False)).cast("int")).alias(name) for name, cond in warns.items()]
    per_date = j.groupBy(date_col).agg(*aggs)
    return unpivot(per_date, date_col, list(warns), "warn")


# ------------------------------------------------------------------- report
def unpivot(df: DataFrame, date_col: str, check_cols: list, severity: str) -> DataFrame:
    """Wide (date, check_a, check_b) -> long (data_date, check_name, severity, rows_failed)."""
    pairs = ", ".join(f"'{c}', `{c}`" for c in check_cols)
    return df.select(
        F.col(date_col).alias("data_date"),
        F.expr(f"stack({len(check_cols)}, {pairs}) as (check_name, rows_failed)"),
    ).withColumn("severity", F.lit(severity))


def build_report(source: str, validated: DataFrame, conflicts: DataFrame, silver: DataFrame) -> DataFrame:
    date_col = SOURCES[source]["date_col"]
    rule_names = [name for name, _ in row_rules(source)] + ["conflicting_versions_of_key"]

    # One count per rule per date, zeros included, so the report shows every rule that ran.
    errors = validated.select(date_col, F.explode("_dq_errors").alias("e")).unionByName(
        conflicts.select(date_col, F.explode("_dq_errors").alias("e"))
    )
    rule_counts = validated.select(date_col).distinct().crossJoin(
        spark_of(validated).createDataFrame([(n,) for n in rule_names], "e string")
    ).join(errors.groupBy(date_col, "e").count(), [date_col, "e"], "left")
    report = rule_counts.select(
        F.col(date_col).alias("data_date"),
        F.col("e").alias("check_name"),
        F.coalesce("count", F.lit(0)).alias("rows_failed"),
        F.lit("error").alias("severity"),
    )

    # Row counts and dedup stats (info: they never fail).
    quarantined = validated.where(F.size("_dq_errors") > 0).select(date_col).unionByName(conflicts.select(date_col))
    counts = (
        validated.groupBy(date_col).agg(F.count("*").alias("bronze_rows"))
        .join(quarantined.groupBy(date_col).agg(F.count("*").alias("quarantined_rows")), date_col, "left")
        .join(
            silver.groupBy(date_col).agg(
                F.count("*").alias("silver_rows"), F.sum(F.col("_copies") - 1).alias("exact_duplicate_copies_removed")
            ),
            date_col,
            "left",
        )
        .fillna(0)
    )
    report = report.unionByName(
        unpivot(counts, date_col, ["bronze_rows", "silver_rows", "quarantined_rows", "exact_duplicate_copies_removed"], "info")
    )
    # The circuit breaker, stored as a share in parts per million so the column stays an integer.
    share = counts.select(
        F.col(date_col).alias("data_date"),
        F.lit("quarantine_share_ppm").alias("check_name"),
        F.round(F.col("quarantined_rows") / F.col("bronze_rows") * 1_000_000).cast("long").alias("rows_failed"),
        F.lit("gate").alias("severity"),
    )
    report = report.unionByName(share)
    if source != "ledger":
        report = report.unionByName(referential_warnings(silver, source))

    passed = (
        F.when(F.col("severity") == "info", True)
        .when(F.col("severity") == "gate", F.col("rows_failed") <= int(MAX_QUARANTINE_SHARE * 1_000_000))
        .otherwise(F.col("rows_failed") == 0)
    )
    return report.select(
        F.lit(source).alias("source"),
        "data_date",
        "check_name",
        "severity",
        F.col("rows_failed").cast("long").alias("rows_failed"),
        passed.alias("passed"),
        F.current_timestamp().alias("_run_at"),
    )


def spark_of(df: DataFrame):
    return df.sparkSession


# --------------------------------------------------------------------- run
def run(spark, source: str, start: date, end: date) -> DataFrame:
    spec = SOURCES[source]
    date_col = spec["date_col"]
    in_range = F.col(date_col).between(F.lit(start), F.lit(end))

    bronze = spark.read.format("delta").load(lake_path("bronze", source)).where(in_range)
    if bronze.isEmpty():
        raise SystemExit(f"No bronze {source} rows for {start}..{end}. Run the bronze ingest first.")

    validated = validate(bronze, source).cache()
    bad = validated.where(F.size("_dq_errors") > 0)
    good_raw = validated.where(F.size("_dq_errors") == 0).drop("_dq_errors")

    silver, conflicts = to_silver(good_raw, source)
    silver = silver.cache()
    quarantine = bad.unionByName(conflicts).withColumn("_quarantined_at", F.current_timestamp())
    report = build_report(source, validated, conflicts, silver).cache()

    def save(df: DataFrame, path: str, partition_by: list, where: str) -> None:
        # D8: repartition by the partition column first, so each task writes ONE partition:
        # one healthy file per date instead of up to 200 tiny ones, and one open Parquet
        # writer per task instead of one per date (which ran out of heap at 5M rows).
        (df.repartition(*partition_by).write.format("delta").mode("overwrite")
         .option("replaceWhere", where).partitionBy(*partition_by).save(path))

    dates = f"{date_col} BETWEEN '{start}' AND '{end}'"
    save(silver, lake_path("silver", source), [date_col], dates)
    save(quarantine, lake_path("silver", "_quarantine", source), [date_col], dates)
    save(
        report,
        lake_path("silver", "_dq_report"),
        ["source"],
        f"source = '{source}' AND data_date BETWEEN '{start}' AND '{end}'",
    )
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Bronze -> silver with quarantine and a data quality report.")
    parser.add_argument("--source", required=True, choices=sorted(SOURCES))
    parser.add_argument("--start-date", required=True, type=date.fromisoformat)
    parser.add_argument("--end-date", required=True, type=date.fromisoformat)
    args = parser.parse_args()
    if args.end_date < args.start_date:
        raise SystemExit("--end-date must be on or after --start-date")

    spark = get_spark(f"silver-{args.source}")
    t0 = time.time()
    report = run(spark, args.source, args.start_date, args.end_date)
    elapsed = time.time() - t0

    rows = report.where("severity <> 'error' OR rows_failed > 0").orderBy("data_date", "severity", "check_name")
    rows.select("data_date", "severity", "check_name", "rows_failed", "passed").show(200, truncate=False)
    failed_gate = report.where("severity = 'gate' AND NOT passed").count()
    print(f"Silver {args.source} for {args.start_date}..{args.end_date} in {elapsed:.1f}s -> {lake_path('silver', args.source)}")
    spark.stop()
    if failed_gate:
        raise SystemExit(f"{failed_gate} day(s) quarantined more than {MAX_QUARANTINE_SHARE:.0%} of rows. See silver/_quarantine.")


if __name__ == "__main__":
    main()

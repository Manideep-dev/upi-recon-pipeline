"""D6: data quality gate between silver and recon.

Reads silver/_dq_report (written by transform.py) for the dates a run is about
to reconcile and stops the pipeline if any error or gate check failed, or if a
source has no report for a date at all. Warnings are printed, never fatal:
they are recon findings, not broken data.

    ledger              --start-date .. --end-date
    settlement and bank --start-date+lag .. --end-date+lag  (their files for the same cycle)

Run:
    docker compose exec airflow-scheduler python /opt/project/pipeline/silver/dq_gate.py \
        --start-date 2026-11-01 --end-date 2026-11-07
"""
import argparse
from datetime import date, timedelta

from pyspark.sql import functions as F

from pipeline.recon.reconcile import load_rules
from pipeline.spark_session import get_spark, lake_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Fail if silver data quality checks failed for these dates.")
    parser.add_argument("--start-date", required=True, type=date.fromisoformat)
    parser.add_argument("--end-date", required=True, type=date.fromisoformat)
    args = parser.parse_args()

    lag = load_rules()["settlement_lag_days"]
    ranges = {  # source -> (first, last) data_date the recon for these business dates relies on
        "ledger": (args.start_date, args.end_date),
        "settlement": (args.start_date + timedelta(days=lag), args.end_date + timedelta(days=lag)),
        "bank": (args.start_date + timedelta(days=lag), args.end_date + timedelta(days=lag)),
    }

    spark = get_spark("dq-gate")
    report = spark.read.format("delta").load(lake_path("silver", "_dq_report")).cache()
    problems = []
    for source, (first, last) in ranges.items():
        rows = report.where((F.col("source") == source) & F.col("data_date").between(first, last))
        days_with_report = {r.data_date for r in rows.select("data_date").distinct().collect()}
        expected_days = {first + timedelta(days=i) for i in range((last - first).days + 1)}
        for d in sorted(expected_days - days_with_report):
            problems.append(f"{source} {d}: no data quality report (silver not built?)")
        for r in rows.where("NOT passed").orderBy("data_date", "check_name").collect():
            line = f"{source} {r.data_date}: {r.severity} {r.check_name} rows_failed={r.rows_failed}"
            if r.severity == "warn":
                print(f"WARN  {line}")
            else:
                problems.append(line)
        print(f"{source:<10} {first}..{last}: {len(days_with_report)} day(s) checked")
    spark.stop()

    if problems:
        raise SystemExit("Data quality gate FAILED:\n  " + "\n  ".join(problems))
    print("Data quality gate passed")


if __name__ == "__main__":
    main()

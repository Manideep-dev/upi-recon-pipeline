"""D4 check: is silver complete, clean and deduplicated the RIGHT way?

Uses the D3 ground-truth labels as the answer key:
  - exact duplicate rows (a delivery glitch) must be gone from silver
  - business duplicates (paid twice, different ids) must still be there for recon
  - nothing on clean data should be quarantined
It also reads the data quality report.

Run (after transform.py for ledger, settlement and bank):
    docker compose exec airflow-scheduler python /opt/project/tests/check_silver.py

Prints a fingerprint of the silver business columns: rerun the silver jobs and
this check, and it must not change (idempotency).
Exits 1 if any check fails.
"""
import sys

from pyspark.sql import functions as F

from generator.common import load_config
from pipeline.silver.rules import SOURCES
from pipeline.spark_session import get_spark, lake_path


def main() -> int:
    cfg = load_config()
    spark = get_spark("check-silver")
    load = lambda *p: spark.read.format("delta").load(lake_path(*p))  # noqa: E731
    labels = load(cfg["paths"]["ground_truth"]).cache()
    report = load("silver", "_dq_report").cache()
    c = F.col

    checks, fingerprint = [], 0
    for source, spec in SOURCES.items():
        bronze, silver, quarantine = load("bronze", source), load("silver", source).cache(), load("silver", "_quarantine", source)
        key = spec["key"][0]
        n_bronze, n_silver, n_quar = bronze.count(), silver.count(), quarantine.count()
        n_keys = silver.select(key).distinct().count()

        # How many extra copies D3 planted in this source's files.
        planted = 0 if source == "ledger" else labels.where(
            (c("injected_fault") == "exact_duplicate_row") & (c("fault_source") == source)
        ).count()
        wrong_types = [
            f"{col}={dict(silver.dtypes)[col]}" for col, t in spec["columns"].items() if dict(silver.dtypes)[col] != t
        ]
        checks += [
            (f"{source}: silver = bronze - planted exact copies", n_silver == n_bronze - planted,
             f"{n_silver:,} = {n_bronze:,} - {planted:,}"),
            (f"{source}: one row per {key}", n_keys == n_silver, f"{n_keys:,} keys"),
            (f"{source}: nothing quarantined on clean data", n_quar == 0, f"{n_quar} rows"),
            (f"{source}: columns have silver types", not wrong_types, ", ".join(wrong_types) or "all typed"),
        ]
        fingerprint += silver.select(F.sum(F.xxhash64(*spec["columns"], spec["date_col"]) % 1_000_000_007)).first()[0]

    # Business duplicates must survive dedup: 2 settlement rows and 2 bank credits per rrn.
    dup_rrns = labels.where(c("injected_fault") == "duplicate").select("rrn")
    for source in ["settlement", "bank"]:
        per_rrn = load("silver", source).join(dup_rrns, "rrn", "left_semi").groupBy("rrn").count()
        bad = per_rrn.where("count <> 2").count() + dup_rrns.join(per_rrn, "rrn", "left_anti").count()
        checks.append((f"{source}: business duplicates kept (2 rows each)", bad == 0,
                       f"{dup_rrns.count():,} rrns, {bad} wrong"))

    # The data quality report: every rule and gate passed, every warning is zero.
    failed_checks = report.where("NOT passed").select("source", "data_date", "check_name", "rows_failed").collect()
    sources_in_report = {r.source for r in report.select("source").distinct().collect()}
    checks += [
        ("report covers all 3 sources", sources_in_report == set(SOURCES), f"{sorted(sources_in_report)}"),
        ("report: every check passed", not failed_checks, f"{len(failed_checks)} failed: {failed_checks[:5]}"),
    ]

    failed = 0
    for name, ok, detail in checks:
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")
    print("\nDQ report summary (info rows):")
    report.where("severity = 'info'").groupBy("source", "check_name").agg(F.sum("rows_failed").alias("rows")).orderBy(
        "source", "check_name"
    ).show(truncate=False)
    print(f"fingerprint={fingerprint}")
    print(f"{len(checks) - failed}/{len(checks)} checks passed")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

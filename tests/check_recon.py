"""D5 check: score the recon results against the D3 ground-truth labels.

For every payment: did recon give the status the answer key expects?
Prints a confusion matrix (expected vs actual), recall and precision per status,
the detection rate (injected faults caught) and false alarms (clean payments
flagged). Also checks the gold tables agree with each other.

Run (after reconcile.py and merchant_summary.py):
    docker compose exec airflow-scheduler python /opt/project/tests/check_recon.py
Prints a fingerprint of (rrn, status): rerun recon and it must not change.
Exits 1 if any check fails.
"""
import sys

from pyspark.sql import functions as F

from generator.common import load_config
from pipeline.recon.reconcile import load_rules
from pipeline.spark_session import get_spark, lake_path


def main() -> int:
    cfg = load_config()
    statuses = [r["status"] for r in load_rules()["statuses"]]
    spark = get_spark("check-recon")
    load = lambda *p: spark.read.format("delta").load(lake_path(*p))  # noqa: E731

    labels = load(cfg["paths"]["ground_truth"]).select("rrn", "injected_fault", "expected_status")
    results = load("gold", "recon_results").cache()
    exceptions = load("gold", "recon_exceptions")
    summary = load("gold", "merchant_daily_summary")

    scored = labels.join(results.select("rrn", "status"), "rrn", "full_outer").cache()
    n_labels, n_results = labels.count(), results.count()
    missing_from_results = scored.where(F.col("status").isNull()).count()
    not_in_labels = scored.where(F.col("expected_status").isNull()).count()
    correct = scored.where(F.col("status") == F.col("expected_status")).count()

    # Faults = payments the answer key says are NOT matched.
    faults = scored.where(F.col("expected_status") != "matched")
    n_faults = faults.count()
    caught = faults.where(F.col("status") == F.col("expected_status")).count()
    false_alarms = scored.where((F.col("expected_status") == "matched") & (F.col("status") != "matched")).count()

    print("Confusion matrix: rows = expected status (answer key), columns = recon status")
    scored.groupBy("expected_status").pivot("status", statuses).count().fillna(0) \
        .orderBy("expected_status").show(truncate=False)

    print("Per status:")
    per_status = []
    for s in statuses:
        expected = scored.where(F.col("expected_status") == s).count()
        predicted = scored.where(F.col("status") == s).count()
        hit = scored.where((F.col("expected_status") == s) & (F.col("status") == s)).count()
        recall = hit / expected if expected else 1.0
        precision = hit / predicted if predicted else 1.0
        per_status.append((s, expected, predicted, recall, precision))
        print(f"  {s:<22} expected {expected:>8,}  recon {predicted:>8,}  recall {recall:7.2%}  precision {precision:7.2%}")

    print("\nBy injected fault (what D3 planted -> what recon said):")
    scored.groupBy("injected_fault", "expected_status", "status").count().orderBy("injected_fault").show(truncate=False)

    # Gold tables must agree with each other.
    n_exceptions = exceptions.count()
    n_unmatched = results.where(F.col("status") != "matched").count()
    res_tot = results.agg(F.count("*").alias("n"), F.sum("ledger_amount").alias("amt")).first()
    sum_tot = summary.agg(F.sum("payments").alias("n"), F.sum("ledger_amount").alias("amt"),
                          *[F.sum(f"payments_{s}").alias(s) for s in statuses]).first()
    res_by_status = {r.status: r["count"] for r in results.groupBy("status").count().collect()}
    summary_by_status_ok = all(sum_tot[s] == res_by_status.get(s, 0) for s in statuses)
    fingerprint = results.select(F.sum(F.xxhash64("rrn", "status") % 1_000_000_007)).first()[0]

    checks = [
        ("every labelled payment has a recon result", missing_from_results == 0 and n_results == n_labels,
         f"{n_results:,} results vs {n_labels:,} labels, {missing_from_results} missing"),
        ("no recon result without a label", not_in_labels == 0, f"{not_in_labels} extra"),
        ("one status per payment", results.select("rrn").distinct().count() == n_results, "rrn unique"),
        ("accuracy 100%", correct == n_labels, f"{correct:,}/{n_labels:,} = {correct / n_labels:.4%}"),
        ("detection rate 100% (injected faults caught)", caught == n_faults,
         f"{caught:,}/{n_faults:,} = {caught / n_faults:.2%}"),
        ("no false alarms on clean payments", false_alarms == 0, f"{false_alarms:,}"),
        *[(f"{s}: recall and precision 100%", r == 1.0 and p == 1.0, f"{e:,} expected, {pr:,} flagged")
          for s, e, pr, r, p in per_status],
        ("exceptions table = non-matched results", n_exceptions == n_unmatched, f"{n_exceptions:,} vs {n_unmatched:,}"),
        ("summary payments and amount = results", sum_tot.n == res_tot.n and sum_tot.amt == res_tot.amt,
         f"{sum_tot.n:,} payments, INR {sum_tot.amt:,}"),
        ("summary status counts = results", summary_by_status_ok, ""),
    ]

    failed = 0
    print()
    for name, ok, detail in checks:
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")
    print(f"\nfingerprint={fingerprint}")
    print(f"{len(checks) - failed}/{len(checks)} checks passed")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

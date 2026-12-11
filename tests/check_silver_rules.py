"""D4 unit check: do the silver rules do the right thing on tiny hand-made rows?

No MinIO or Delta needed: it builds bronze-like rows in memory (every column a
string, like bronze) and runs the same validate / to_silver / build_report
functions the real job uses. Each row is planted to hit one rule.

Run:
    docker compose exec airflow-scheduler python /opt/project/tests/check_silver_rules.py
Exits 1 if any check fails.
"""
import sys
from datetime import date, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.silver.transform import build_report, to_silver, validate

D = date(2026, 11, 1)
FILE, AT = "s3a://lake/landing/ledger/business_date=2026-11-01/part-0.csv", datetime(2026, 12, 11, 10, 0)

LEDGER_COLS = ["txn_id", "order_id", "rrn", "merchant_id", "payer_vpa", "amount", "currency", "status", "txn_ts"]


def ledger_row(txn, rrn="610500000001", amount="250.00", status="SUCCESS", ts="2026-11-01 10:15:00", merchant="M00001"):
    return (txn, "ORD" + txn[3:], rrn, merchant, "user000001@okbank", amount, "INR", status, ts, D, FILE, AT)


def ledger_df(spark, rows):
    schema = ", ".join(f"{c} string" for c in LEDGER_COLS) + ", business_date date, _source_file string, _ingested_at timestamp"
    return spark.createDataFrame(rows, schema)


def main() -> int:
    spark = SparkSession.builder.master("local[1]").config("spark.sql.session.timeZone", "Asia/Kolkata").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    checks = []

    # ---------------- ledger ----------------
    rows = [
        ledger_row("TXN0000000001", rrn="610500000001"),                      # good
        ledger_row("TXN0000000002", rrn="610500000002"),                      # good ...
        ledger_row("TXN0000000002", rrn="610500000002"),                      # ... and its exact copy
        ledger_row("TXN0000000003", rrn="610500000003", amount="12x"),        # bad_type:amount
        ledger_row("TXN0000000004", rrn="610500000004", amount="-5.00"),      # amount_not_positive
        ledger_row("TXN0000000005", rrn=None),                                # null:rrn
        ledger_row("TXN0000000006", rrn="610500000006", status="PAID"),       # not_allowed:status
        ledger_row("TXN0000000007", rrn="610500000007", amount="150000.00"),  # amount_over_limit
        ledger_row("TXN0000000008", rrn="610500000008", ts="2026-11-02 00:05:00"),  # txn_ts_not_on_business_date
        ledger_row("TXN0000000009", rrn="61050000009"),                       # bad_format:rrn (11 digits)
        ledger_row("TXN0000000010", rrn="610500000010", amount="100.00"),     # same key, two different amounts
        ledger_row("TXN0000000010", rrn="610500000010", amount="110.00"),     # -> both quarantined
    ]
    bronze = ledger_df(spark, rows)
    validated = validate(bronze, "ledger").cache()
    errors = {r.txn_id: sorted(r._dq_errors) for r in validated.collect()}
    good = validated.where(F.size("_dq_errors") == 0).drop("_dq_errors")
    silver, conflicts = to_silver(good, "ledger")
    silver_ids = sorted(r.txn_id for r in silver.collect())
    copies = {r.txn_id: r._copies for r in silver.collect()}

    expect = {
        "TXN0000000003": ["bad_type:amount"],
        "TXN0000000004": ["amount_not_positive"],
        "TXN0000000005": ["null:rrn"],
        "TXN0000000006": ["not_allowed:status"],
        "TXN0000000007": ["amount_over_limit"],
        "TXN0000000008": ["txn_ts_not_on_business_date"],
        "TXN0000000009": ["bad_format:rrn"],
    }
    for txn, want in expect.items():
        checks.append((f"ledger {txn} quarantined for {want}", errors[txn] == want, f"got {errors[txn]}"))
    checks += [
        ("good rows have no errors", errors["TXN0000000001"] == [] and errors["TXN0000000002"] == [], ""),
        ("silver keeps only good, unique rows", silver_ids == ["TXN0000000001", "TXN0000000002"], f"{silver_ids}"),
        ("exact copy collapsed, _copies=2", copies.get("TXN0000000002") == 2, f"{copies}"),
        ("conflicting key: both versions quarantined", conflicts.count() == 2
         and {r.txn_id for r in conflicts.collect()} == {"TXN0000000010"}, f"{conflicts.count()} rows"),
        ("silver amount is decimal(12,2)", dict(silver.dtypes)["amount"] == "decimal(12,2)", dict(silver.dtypes)["amount"]),
        ("silver txn_ts is a timestamp", dict(silver.dtypes)["txn_ts"] == "timestamp", dict(silver.dtypes)["txn_ts"]),
    ]

    report = {r.check_name: (r.rows_failed, r.passed) for r in build_report("ledger", validated, conflicts, silver).collect()}
    checks += [
        ("report: bronze_rows=12", report["bronze_rows"][0] == 12, f"{report['bronze_rows']}"),
        ("report: silver_rows=2", report["silver_rows"][0] == 2, f"{report['silver_rows']}"),
        ("report: quarantined_rows=9", report["quarantined_rows"][0] == 9, f"{report['quarantined_rows']}"),
        ("report: 1 exact copy removed", report["exact_duplicate_copies_removed"][0] == 1, f"{report['exact_duplicate_copies_removed']}"),
        ("report: a rule with no failures shows 0 and passes", report["not_allowed:currency"] == (0, True), f"{report['not_allowed:currency']}"),
        ("report: gate fails at 75% quarantined", report["quarantine_share_ppm"][1] is False, f"{report['quarantine_share_ppm']}"),
    ]

    # ---------------- settlement ----------------
    s_schema = ("settlement_id string, rrn string, merchant_id string, txn_type string, amount string, "
                "settlement_status string, txn_date string, settlement_date date, _source_file string, _ingested_at timestamp")
    sd = date(2026, 11, 2)
    s_rows = [
        ("STL610500000001-1", "610500000001", "M00001", "SALE", "250.00", "SETTLED", "2026-11-01", sd, FILE, AT),
        # business duplicate: same rrn, different settlement ids -> BOTH stay in silver (recon flags it)
        ("STL610500000002-1", "610500000002", "M00001", "SALE", "250.00", "SETTLED", "2026-11-01", sd, FILE, AT),
        ("STL610500000002-2", "610500000002", "M00001", "SALE", "250.00", "SETTLED", "2026-11-01", sd, FILE, AT),
        # exact duplicate row -> one silver row
        ("STL610500000003-1", "610500000003", "M00001", "SALE", "99.00", "SETTLED", "2026-11-01", sd, FILE, AT),
        ("STL610500000003-1", "610500000003", "M00001", "SALE", "99.00", "SETTLED", "2026-11-01", sd, FILE, AT),
        # late payment: PENDING is a valid status, not an error
        ("STL610500000004-1", "610500000004", "M00001", "SALE", "75.00", "PENDING", "2026-11-01", sd, FILE, AT),
        ("STL610500000005-1", "610500000005", "M00001", "REFUND", "10.00", "SETTLED", "2026-11-01", sd, FILE, AT),  # not_allowed
        ("STL610500000006-1", "610500000006", "M00001", "SALE", "10.00", "SETTLED", "2026-11-05", sd, FILE, AT),    # settled before txn
    ]
    s_val = validate(spark.createDataFrame(s_rows, s_schema), "settlement").cache()
    s_err = {r.settlement_id: sorted(r._dq_errors) for r in s_val.collect()}
    s_silver, s_conf = to_silver(s_val.where(F.size("_dq_errors") == 0).drop("_dq_errors"), "settlement")
    s_ids = sorted(r.settlement_id for r in s_silver.collect())
    checks += [
        ("settlement: REFUND not allowed", s_err["STL610500000005-1"] == ["not_allowed:txn_type"], f"{s_err['STL610500000005-1']}"),
        ("settlement: settled before txn date", s_err["STL610500000006-1"] == ["settled_before_txn_date"], f"{s_err['STL610500000006-1']}"),
        ("settlement: business duplicate keeps both ids",
         {"STL610500000002-1", "STL610500000002-2"} <= set(s_ids), f"{s_ids}"),
        ("settlement: exact copy collapsed", s_ids.count("STL610500000003-1") == 1, f"{s_ids}"),
        ("settlement: PENDING row kept", "STL610500000004-1" in s_ids, f"{s_ids}"),
        ("settlement: silver has 5 rows, no conflicts", len(s_ids) == 5 and s_conf.count() == 0, f"{len(s_ids)} rows"),
    ]

    failed = 0
    for name, ok, detail in checks:
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f": {detail}" if detail else ""))
    print(f"{len(checks) - failed}/{len(checks)} checks passed")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

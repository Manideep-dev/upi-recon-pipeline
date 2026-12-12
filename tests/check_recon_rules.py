"""D5 unit check: does the decision table give the right status on hand-made evidence?

No MinIO or Delta needed: builds evidence rows in memory and runs the same
decide_status() and load_rules() the real recon job uses. Includes the tricky
cases where more than one thing is wrong, to prove the rule order (priority).

Run:
    docker compose exec airflow-scheduler python /opt/project/tests/check_recon_rules.py
Exits 1 if any check fails.
"""
import os
import sys
import tempfile

import yaml
from pyspark.sql import SparkSession

from pipeline.recon.reconcile import decide_status, load_rules

# (case, sale_rows, settled_sale_rows, pending_sale_rows, reversal_rows, settlement_amount_off,
#  bank_credits, bank_amount_off, expected status)
CASES = [
    ("clean payment",                          1, 1, 0, 0, False, 1, False, "matched"),
    ("no settlement, no bank",                 0, 0, 0, 0, False, 0, False, "missing_in_settlement"),
    ("settled, no bank credit",                1, 1, 0, 0, False, 0, False, "missing_in_bank"),
    ("settlement amount off",                  1, 1, 0, 0, True,  1, False, "amount_mismatch"),
    ("bank amount off",                        1, 1, 0, 0, False, 1, True,  "amount_mismatch"),
    ("settled twice, credited twice",          2, 2, 0, 0, False, 2, False, "duplicate"),
    ("credited twice, settled once",           1, 1, 0, 0, False, 2, False, "duplicate"),
    ("reversed, no bank credit",               2, 1, 0, 1, False, 0, False, "reversed_or_refunded"),
    ("pending at cutoff, no bank yet",         1, 0, 1, 0, False, 0, False, "pending"),
    # Priority cases: two things wrong at once, the higher rule must win.
    ("duplicate AND amount off -> duplicate",  2, 2, 0, 0, True,  2, True,  "duplicate"),
    ("reversed AND credited -> reversed",      2, 1, 0, 1, False, 1, False, "reversed_or_refunded"),
    ("amount off AND no bank -> mismatch",     1, 1, 0, 0, True,  0, False, "amount_mismatch"),
    ("pending then settled before cutoff",     2, 1, 1, 0, False, 1, False, "matched"),
]
SCHEMA = (
    "case string, sale_rows int, settled_sale_rows int, pending_sale_rows int, reversal_rows int, "
    "settlement_amount_off boolean, bank_credits int, bank_amount_off boolean, expected string"
)


def rules_file_error(edit) -> str:
    """Load a broken copy of the rules file and return the error message (or '' if it loaded)."""
    rules = load_rules()
    edit(rules)
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
        yaml.safe_dump(rules, f)
    try:
        load_rules(f.name)
        return ""
    except ValueError as exc:
        return str(exc)
    finally:
        os.remove(f.name)


def main() -> int:
    spark = SparkSession.builder.master("local[1]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    rules = load_rules()

    evidence = spark.createDataFrame([c for c in CASES], SCHEMA)
    decided = decide_status(evidence, rules).collect()
    checks = [(f"{r.case}: {r.expected}", r.status == r.expected, f"got {r.status}") for r in decided]
    checks.append(("every exception has a reason", all(r.reason for r in decided if r.status != "matched"), ""))

    # The rules file is guarded: bad edits fail loudly instead of mislabelling payments.
    def add_unknown_status(r):
        r["statuses"].insert(0, {"status": "lost", "when": "true", "reason": "x"})

    def drop_catch_all(r):
        r["statuses"].pop()

    for name, edit in [("unknown status rejected", add_unknown_status), ("missing catch-all rejected", drop_catch_all)]:
        err = rules_file_error(edit)
        checks.append((f"rules file: {name}", bool(err), err))

    failed = 0
    for name, ok, detail in checks:
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f" ({detail})" if detail and not ok else ""))
    print(f"\n{len(checks) - failed}/{len(checks)} checks passed")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

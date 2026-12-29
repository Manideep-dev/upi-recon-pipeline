"""S2 + S3 edge cases: hand-made events through the real micro-batch code, no Kafka needed.

Each payment (named A, B, C ...) shows one situation the clean replay does not contain:
late, retried, conflicting, broken and out-of-order events. Uses its own lake folder,
s3a://lake/streaming_test/, which it empties first.

Run:
    docker compose exec stream python /opt/project/tests/check_stream_cases.py
Exits 1 if any check fails.
"""
import json
import sys
from datetime import datetime

from pipeline.recon.reconcile import load_rules
from pipeline.spark_session import get_spark, lake_path
from streaming.common import load_config
from streaming.process import process_batch
from streaming.reset import delete_path

ROOT = lake_path("streaming_test")
SCHEMA = "topic string, partition int, offset long, timestamp timestamp, value string"
NAMES = "ABCDEFGHIJ"


def rrn(p: str) -> str:
    return f"6305{NAMES.index(p):08d}"


# All payments are for INR 100.00 on 1 Nov, so the cutoff date is 2 Nov and, with
# 60 minutes grace, the deadline is 3 Nov 01:00.
def ledger(p):
    return "ledger", dict(txn_id=f"T{p}", order_id=f"O{p}", rrn=rrn(p), merchant_id="M00001", payer_vpa="user1@okbank",
                          amount="100.00", currency="INR", status="SUCCESS", txn_ts="2026-11-01 10:00:00",
                          business_date="2026-11-01")


def settled(p, n=1):
    return "settlement", dict(settlement_id=f"S{p}{n}", rrn=rrn(p), merchant_id="M00001", txn_type="SALE",
                              amount="100.00", settlement_status="SETTLED", txn_date="2026-11-01",
                              settlement_date="2026-11-02")


def credit(p, n=1, amount="100.00", day="2026-11-02"):
    return "bank", dict(bank_txn_id=f"B{p}{n}", account_no="ACC00001", rrn=rrn(p), amount=amount, dr_cr="CR",
                        narration="x", value_date=day)


def clock(t):
    return "clock", t


BATCHES = [
    # 0: only ledger events. H's settlement and credit come before its ledger event.
    [*[ledger(p) for p in "ABCDEFGIJ"], settled("H"), credit("H"), clock("2026-11-01 12:00:00")],
    # 1: settlement and first credits
    [ledger("H"), *[settled(p) for p in "ABDEFGIJ"], credit("A"), credit("E"), credit("F"), credit("G"),
     credit("I", amount="abc"), ("bank", "this is not json"), clock("2026-11-02 14:00:00")],
    # 2: E's credit is delivered again, F is paid twice, G's credit comes back with another amount
    [credit("E"), credit("F", 2), credit("G", amount="90.00"), clock("2026-11-02 20:00:00")],
    # 3: only time passes: before the deadline, then past it
    [clock("2026-11-03 00:00:00")],
    [clock("2026-11-03 01:00:00")],
    # 5: after the deadline. D's credit is dated within the cutoff but delivered late; J's is dated too late.
    [credit("D"), credit("J", day="2026-11-03"), clock("2026-11-03 14:00:00")],
]

# payment -> what (status, is_final, revision) must be after each micro-batch
P, F_ = ("pending", False, 0), True
EXPECTED = {
    "A clean payment":                     [P, ("matched", False, 0), None, None, ("matched", F_, 0), None],
    "B settled, never credited":           [P, P, P, P, ("missing_in_bank", F_, 0), None],
    "C nothing ever arrives":              [P, P, P, P, ("missing_in_settlement", F_, 0), None],
    "D credit delivered after deadline":   [P, P, P, P, ("missing_in_bank", F_, 0), ("matched", F_, 1)],
    "E same event delivered twice":        [P, ("matched", False, 0), None, None, ("matched", F_, 0), None],
    "F paid twice":                        [P, ("matched", False, 0), ("duplicate", False, 0), None,
                                            ("duplicate", F_, 0), None],
    "G two versions of one credit":        [P, ("matched", False, 0), P, P, ("missing_in_bank", F_, 0), None],
    "H settlement before ledger":          [None, ("matched", False, 0), None, None, ("matched", F_, 0), None],
    "I credit with a broken amount":       [P, P, P, P, ("missing_in_bank", F_, 0), None],
    "J credit dated after the cutoff":     [P, P, P, P, ("missing_in_bank", F_, 0), None],
}


def main() -> int:
    cfg, rules = load_config(), load_rules()
    spark = get_spark("check-stream-cases")
    spark.conf.set("spark.sql.shuffle.partitions", 2)
    delete_path(spark, ROOT)
    offset, frames = 0, []
    for batch in BATCHES:
        rows = []
        for source, body in batch:
            if source == "clock":
                value = json.dumps({"sim_time": body})
            else:
                value = body if isinstance(body, str) else json.dumps({"event_time": "x", "data": body})
            rows.append((cfg["topics"][source], 0, offset, datetime(2026, 11, 1), value))
            offset += 1
        frames.append(spark.createDataFrame(rows, SCHEMA))

    def live():
        rows = spark.read.format("delta").load(f"{ROOT}/gold/recon_live").collect()
        return {r.rrn: r for r in rows}

    checks, expected_now = [], {}
    for i, frame in enumerate(frames):
        process_batch(frame, i, "test", cfg, rules, ROOT)
        state, wrong = live(), []
        for case, steps in EXPECTED.items():
            if steps[i] is not None:
                expected_now[case] = steps[i]
            row = state.get(rrn(case[0]))
            got = (row.status, row.is_final, row.revision) if row else None
            if got != expected_now.get(case):
                wrong.append(f"{case}: expected {expected_now.get(case)}, got {got}")
        checks.append((f"after micro-batch {i}: all {len(EXPECTED)} payments as expected", not wrong, "; ".join(wrong)))

    # Spark repeats a micro-batch after a crash: same events, same batch id. Nothing may change.
    before = live()
    n_bronze = spark.read.format("delta").load(f"{ROOT}/bronze/bank").count()
    process_batch(frames[-1], len(frames) - 1, "test", cfg, rules, ROOT)
    same_bronze = spark.read.format("delta").load(f"{ROOT}/bronze/bank").count() == n_bronze
    checks.append(("repeating the last micro-batch changes nothing", live() == before and same_bronze, ""))

    bad = {r._source_file: list(r._dq_errors) for r in
           spark.read.format("delta").load(f"{ROOT}/silver/_quarantine/bank").collect()}
    reasons = sorted(",".join(e) for e in bad.values())
    checks.append(("broken and conflicting credits are quarantined with reasons",
                   len(bad) == 4 and reasons.count("conflicting_versions_of_key") == 2
                   and "bad_type:amount" in reasons and any("null:date" in r for r in reasons), str(reasons)))

    failed = 0
    for name, ok, detail in checks:
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}{': ' + detail if detail else ''}")
    print(f"\n{len(checks) - failed}/{len(checks)} checks passed")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

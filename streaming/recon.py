"""S3: live reconciliation. Keeps one row per payment in streaming/gold/recon_live.

The evidence and the decision table are the batch ones (pipeline/recon). Streaming adds
only the question batch never has: "is it too early to say that something is missing?"

    before the deadline   is_final = false. A missing record is shown as `pending`,
                          any other result (matched, duplicate, ...) is shown at once.
    after the deadline    is_final = true, and the decision table counts in full.

Deadline of a payment = end of its cutoff date (business date + settlement_lag_days) + grace_minutes.

If an event dated within the cutoff is delivered after the deadline, the payment is
worked out again and `revision` goes up by 1. Records dated after the cutoff never count,
exactly as in batch.
"""
from datetime import timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.recon.reconcile import AMOUNT_COLS, COUNT_COLS, FLAG_COLS, decide_status, evidence_from_records
from streaming.tables import ROOT, sync_keys, table_exists

WAITING_REASON = "Still waiting for a settlement or bank record; the deadline has not passed"
# If one of these changes, the result of the payment changed.
RESULT_COLS = ["merchant_id", "ledger_amount", "status", *COUNT_COLS, *FLAG_COLS, *AMOUNT_COLS]


def is_closed(sim_now, grace_minutes: int):
    """True when the simulated clock has reached the payment's deadline."""
    if sim_now is None:
        return F.lit(False)
    end_of_cutoff_day = F.unix_timestamp(F.date_add("cutoff_date", 1).cast("timestamp"))
    return end_of_cutoff_day + grace_minutes * 60 <= F.unix_timestamp(F.lit(sim_now).cast("timestamp"))


def add_deadline(results: DataFrame, sim_now, grace_minutes: int) -> DataFrame:
    """Before the deadline, 'missing' only means 'not here yet', so show it as pending."""
    too_early = ~F.col("is_final") & F.col("status").isin("missing_in_settlement", "missing_in_bank")
    return (
        results.withColumn("is_final", is_closed(sim_now, grace_minutes))
        .withColumn("reason", F.when(too_early, WAITING_REASON).otherwise(F.col("reason")))
        .withColumn("status", F.when(too_early, "pending").otherwise(F.col("status")))
    )


def update(spark, changes: list, sim_now, rules: dict, grace_minutes: int, batch_id: int, root: str = ROOT) -> int:
    """Recompute the payments in `changes` and those whose deadline has just passed.

    changes: one Change per source, from silver.update().
    Returns the number of payments that closed on their deadline.
    """
    lag, live_path = timedelta(days=rules["settlement_lag_days"]), f"{root}/gold/recon_live"

    # 1. Which payments? Those with new records. A record dated V can only matter to a payment of
    #    V - lag .. V (later records are past the cutoff), so other dates need not be read.
    rrns = [c.rrns for c in changes]
    dates = [d for c in changes for d in (c.first - lag, c.last)]
    #    Plus payments that are not final yet but have reached their deadline. No event announces these.
    n_due = 0
    if table_exists(spark, live_path):
        due = spark.read.format("delta").load(live_path).where(~F.col("is_final") & is_closed(sim_now, grace_minutes))
        n_due, first, last = due.agg(F.count("*"), F.min("business_date"), F.max("business_date")).first()
        if n_due:
            rrns.append(due.select("rrn"))
            dates += [first, last]
    if not rrns:
        return 0
    touched = rrns[0]
    for more in rrns[1:]:
        touched = touched.unionByName(more)
    touched = touched.distinct().cache()
    start, end = min(dates), max(dates)

    # 2. Same scope, evidence and decision as batch, only for these payments.
    def silver(source: str, date_col: str, last_date) -> DataFrame:
        path = f"{root}/silver/{source}"
        return spark.read.format("delta").load(path).where(F.col(date_col).between(F.lit(start), F.lit(last_date)))

    payments = (
        silver("ledger", "business_date", end).join(touched, "rrn", "left_semi").where(F.col("status") == "SUCCESS")
        .select("business_date", "rrn", "txn_id", "merchant_id", F.col("amount").alias("ledger_amount"))
    )
    evidence = evidence_from_records(
        payments, silver("settlement", "settlement_date", end + lag), silver("bank", "value_date", end + lag), rules)
    results = add_deadline(decide_status(evidence, rules), sim_now, grace_minutes).select(
        "business_date", "rrn", "txn_id", "merchant_id", "ledger_amount", "status", "reason", "is_final",
        *COUNT_COLS, *FLAG_COLS, *AMOUNT_COLS, "cutoff_date",
        F.lit(0).alias("revision"),
        F.lit(sim_now).cast("string").alias("status_since"),  # simulated time this status first showed
        F.lit(batch_id).cast("long").alias("_batch_id"),       # last micro-batch that changed the row
        F.current_timestamp().alias("_updated_at"),
    )

    # 3. Write only real changes. A change to a payment that was already final is a revision.
    changed = "(" + " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in RESULT_COLS) + ")"
    sync_keys(
        spark, live_path, touched, results, ["rrn"], "business_date", (start, end),
        update_when=f"{changed} OR t.is_final <> s.is_final",
        update_set={
            "revision": f"t.revision + CASE WHEN t.is_final AND {changed} THEN 1 ELSE 0 END",
            "status_since": "CASE WHEN t.status = s.status THEN t.status_since ELSE s.status_since END",
        },
    )
    return n_due

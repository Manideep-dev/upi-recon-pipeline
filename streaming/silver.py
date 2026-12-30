"""S2: streaming bronze -> streaming silver, with the SAME rules as the batch project.

    streaming/silver/<source>              typed, one row per key
    streaming/silver/_quarantine/<source>  bad events with their reasons

validate() and to_silver() are imported from the batch code. The only difference:
batch runs them on whole days, streaming on the keys that appear in this micro-batch.

For each such key we go back to bronze and take ALL its events of that date, not just
the new one. So a copy that arrives an hour later is still removed, and a second,
different version of a record still sends both versions to quarantine.
(Like a daily batch run, this looks for copies within one date.)
"""
from collections import namedtuple

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.silver.rules import SOURCES
from pipeline.silver.transform import to_silver, validate
from streaming.tables import ROOT, create_if_missing, sync_keys

# What one micro-batch changed in one source, for the recon step:
#   rrns          payments whose records may have changed
#   first, last   dates of those records
#   removed       rrns whose ledger record was withdrawn (two conflicting versions)
Change = namedtuple("Change", "rrns first last removed")


def check(bronze: DataFrame, source: str) -> DataFrame:
    """Batch rules, plus one: a file always has a date (its folder), an event may lack one."""
    no_date = F.when(F.col(SOURCES[source]["date_col"]).isNull(), F.array(F.lit("null:date"))).otherwise(
        F.array().cast("array<string>"))
    return validate(bronze, source).withColumn("_dq_errors", F.concat("_dq_errors", no_date))


def quarantine(spark, bad: DataFrame, path: str, date_col: str) -> None:
    """Insert bad events once each (_source_file identifies the event)."""
    bad = bad.withColumn("_quarantined_at", F.current_timestamp())
    create_if_missing(spark, path, bad, date_col)
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(bad.alias("s"), "t._source_file = s._source_file").whenNotMatchedInsertAll().execute()
    )


def update(spark, new_events: DataFrame, source: str, root: str = ROOT):
    """Bring silver up to date with this micro-batch (parsed bronze rows).

    Returns a Change, or None if there was no usable event.
    """
    spec = SOURCES[source]
    date_col, keys = spec["date_col"], [*spec["key"], spec["date_col"]]
    checked = check(new_events, source).cache()
    bad = checked.where(F.size("_dq_errors") > 0).cache()
    good = checked.where(F.size("_dq_errors") == 0)
    path, quarantine_path = f"{root}/silver/{source}", f"{root}/silver/_quarantine/{source}"

    # Recon reads all three silver tables, so each must exist from the first micro-batch on.
    create_if_missing(spark, path, to_silver(good.drop("_dq_errors"), source)[0], date_col)
    if not bad.isEmpty():
        quarantine(spark, bad, quarantine_path, date_col)
    first, last = good.agg(F.min(date_col), F.max(date_col)).first()
    if first is None:
        return None  # no usable event in this micro-batch

    touched = good.select(*keys).distinct()
    history = (
        spark.read.format("delta").load(f"{root}/bronze/{source}")
        .where(F.col(date_col).between(F.lit(first), F.lit(last)))
        .join(F.broadcast(touched), keys, "left_semi")
    )
    history = check(history, source).where(F.size("_dq_errors") == 0).drop("_dq_errors").cache()
    rows, conflicts = to_silver(history, source)
    conflicts = conflicts.cache()

    sync_keys(spark, path, touched, rows, keys, date_col, (first, last), update_when="t._copies <> s._copies")
    removed = []
    if not conflicts.isEmpty():
        quarantine(spark, conflicts, quarantine_path, date_col)
        if source == "ledger":
            removed = [r.rrn for r in conflicts.select("rrn").distinct().collect()]
    return Change(history.select("rrn").distinct(), first, last, removed)

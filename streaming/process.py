"""What happens to one micro-batch: bronze -> silver -> live recon.

Spark may run a micro-batch again after a crash. Every write below tolerates that:
bronze skips a batch id it already has, and silver and gold are recomputed and merged.
"""
from pyspark.sql import DataFrame

from pipeline.silver.rules import SOURCES
from streaming import bronze, recon, silver
from streaming.tables import ROOT, table_exists


def process_batch(events: DataFrame, batch_id: int, query_id: str, cfg: dict, rules: dict, root: str = ROOT) -> dict:
    """events: Kafka rows (topic, partition, offset, timestamp, value as text). Returns counts for the log."""
    spark, topics = events.sparkSession, cfg["topics"]
    events = events.cache()
    counts = {r["topic"]: r["count"] for r in events.groupBy("topic").count().collect()}

    clock = bronze.parse_clock(events.where(events.topic == topics["clock"]))
    bronze.append(clock, "clock", query_id, batch_id, root)

    changes = []
    for source, spec in SOURCES.items():
        # A source without events is skipped, except once to create its empty tables.
        is_new = not table_exists(spark, f"{root}/silver/{source}")
        if not counts.get(topics[source]) and not is_new:
            continue
        rows = bronze.parse(events.where(events.topic == topics[source]), source).cache()
        bronze.append(rows, source, query_id, batch_id, root, partition_col=spec["date_col"])
        change = silver.update(spark, rows, source, root)
        if change:
            changes.append(change)

    sim_now = bronze.simulated_now(spark, root)
    n_due = recon.update(spark, changes, sim_now, rules, cfg["recon"]["grace_minutes"], root)
    spark.catalog.clearCache()  # drop this micro-batch's cached tables
    return {"events": sum(counts.values()), "sim_time": sim_now, "closed": n_due}

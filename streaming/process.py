"""What happens to one micro-batch: bronze -> silver -> live recon -> Postgres.

Spark may run a micro-batch again after a crash. Every write below tolerates that:
bronze skips a batch id it already has, silver and gold are recomputed and merged,
and Postgres is an upsert of the rows this batch id changed.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from time import time

from pyspark import inheritable_thread_target
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.silver.rules import SOURCES
from streaming import bronze, recon, serving, silver
from streaming.common import CLOCK_KEY
from streaming.tables import ROOT, table_exists


def process_batch(events: DataFrame, batch_id: int, query_id: str, cfg: dict, rules: dict, root: str = ROOT) -> dict:
    """events: Kafka rows (topic, partition, offset, timestamp, key, value). Returns counts for the log."""
    spark, topics, started_at = events.sparkSession, cfg["topics"], datetime.now(timezone.utc)
    is_clock = F.coalesce(F.col("key") == CLOCK_KEY, F.lit(False))
    events = events.withColumn("is_clock", is_clock).cache()
    data = events.where(~F.col("is_clock"))
    counts = {r["topic"]: r["count"] for r in data.groupBy("topic").count().collect()}

    def store_clock():
        bronze.append(bronze.parse_clock(events.where("is_clock")), "clock", query_id, batch_id, root)

    def store_source(source: str):
        """Bronze and silver of one source. Returns what changed, or None."""
        # A source without events is skipped, except once to create its empty tables.
        if not counts.get(topics[source]) and table_exists(spark, f"{root}/silver/{source}"):
            return None
        rows = bronze.parse(data.where(F.col("topic") == topics[source]), source, batch_id).cache()
        bronze.append(rows, source, query_id, batch_id, root, partition_col=SOURCES[source]["date_col"])
        return silver.update(spark, rows, source, root)

    t0 = time()
    # The three sources and the clock do not depend on each other, so they run at the same time.
    with ThreadPoolExecutor(4) as pool:
        clock_done = pool.submit(inheritable_thread_target(store_clock))
        running = [pool.submit(inheritable_thread_target(store_source), s) for s in SOURCES]
        changes = [c for c in (r.result() for r in running) if c]  # result() raises if a step failed
        clock_done.result()

    t1 = time()
    sim_now = bronze.simulated_now(spark, cfg, root)
    n_due = recon.update(spark, changes, sim_now, rules, cfg["recon"]["grace_minutes"], batch_id, root)
    t2 = time()
    removed = [rrn for c in changes for rrn in c.removed]
    n_events = sum(counts.values())
    written = serving.upsert_batch(spark, batch_id, removed, n_events, sim_now, started_at, root)
    spark.catalog.clearCache()  # drop this micro-batch's cached tables
    steps = f"bronze+silver {t1 - t0:.1f}s, recon {t2 - t1:.1f}s, Postgres {time() - t2:.1f}s"
    return {"events": n_events, "sim_time": sim_now, "closed": n_due, "written": written, "steps": steps}

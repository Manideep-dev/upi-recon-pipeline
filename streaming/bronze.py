"""S2: Kafka events -> streaming bronze. Append only, every column still a string.

    streaming/bronze/<source>   the CSV columns, plus where and when Kafka got the event
    streaming/bronze/clock      the simulated time ticks
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.silver.rules import SOURCES
from streaming.tables import ROOT


def parse(events: DataFrame, source: str, batch_id: int) -> DataFrame:
    """Kafka rows of one topic -> the columns batch bronze has, so the batch silver rules work on them."""
    spec = SOURCES[source]
    date_col = spec["date_col"]
    fields = ", ".join(f"`{c}`:string" for c in [*spec["columns"], date_col])
    parsed = events.withColumn("e", F.from_json("value", f"event_time string, data struct<{fields}>"))
    return parsed.select(
        *[F.col(f"e.data.{c}").alias(c) for c in spec["columns"]],
        F.to_date(f"e.data.{date_col}").alias(date_col),
        F.col("e.event_time").alias("_event_time"),
        # Topic, partition and offset identify an event for ever: the streaming version of a file name.
        F.concat_ws("/", F.lit("kafka"), "topic", "partition", "offset").alias("_source_file"),
        F.col("timestamp").alias("_ingested_at"),
        F.col("value").alias("_raw_value"),  # kept, so a broken event can be inspected and replayed
        F.lit(batch_id).cast("long").alias("_batch_id"),  # links the event to its commit time (latency)
    )


def append(df: DataFrame, name: str, query_id: str, batch_id: int, root: str = ROOT, partition_col: str = None) -> None:
    writer = (
        df.coalesce(1).write.format("delta").mode("append")
        # Delta remembers the last batch id of this query and skips a batch it already has,
        # so a retried micro-batch does not append its events twice.
        .option("txnAppId", query_id).option("txnVersion", batch_id)
    )
    if partition_col:
        writer = writer.partitionBy(partition_col)
    writer.save(f"{root}/bronze/{name}")


def parse_clock(events: DataFrame) -> DataFrame:
    return events.select("topic", "partition", F.get_json_object("value", "$.sim_time").alias("sim_time"))


def simulated_now(spark, cfg: dict, root: str = ROOT):
    """The time that EVERY Kafka partition has reached, as text; None until all of them have a tick.

    Per partition the latest tick counts (max), so an old tick can never turn time back.
    Over the partitions the slowest one counts (min): a payment may still be waiting there.
    """
    per_partition = spark.read.format("delta").load(f"{root}/bronze/clock").groupBy("topic", "partition").agg(
        F.max("sim_time").alias("reached"))
    slowest, n = per_partition.agg(F.min("reached"), F.count("*")).first()
    return slowest if n == len(cfg["topics"]) * cfg["partitions"] else None

"""The streaming job (S2-S4). Reads Kafka and keeps bronze, silver, live recon and Postgres up to date.

Run (stays running until Ctrl+C; start the replayer in another window):
    docker compose exec stream python /opt/project/streaming/stream_job.py
Process what is in Kafka now and stop:
    docker compose exec stream python /opt/project/streaming/stream_job.py --available-now

The checkpoint remembers which Kafka offsets are done, so a restart carries on where it stopped.
"""
import argparse
import time

from pyspark.sql import functions as F

from pipeline.recon.reconcile import load_rules
from pipeline.spark_session import get_spark
from streaming.common import kafka_bootstrap, load_config
from streaming.process import process_batch
from streaming.serving import ensure_stream_schema
from streaming.tables import ROOT, optimize


def main() -> None:
    parser = argparse.ArgumentParser(description="Streaming bronze, silver and live reconciliation.")
    parser.add_argument("--available-now", action="store_true", help="process the current backlog, then stop")
    args = parser.parse_args()

    cfg, rules = load_config(), load_rules()
    ensure_stream_schema()
    spark = get_spark("stream-job")
    # Micro-batches are small: 8 shuffle partitions instead of 200, or tiny tasks take all the time.
    spark.conf.set("spark.sql.shuffle.partitions", cfg["stream"]["shuffle_partitions"])
    # Same idea for Delta: it reads its own transaction log with 50 tasks by default, on every table, every time.
    spark.conf.set("spark.databricks.delta.snapshotPartitions", cfg["stream"]["delta_log_partitions"])

    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap())
        .option("subscribe", ",".join(cfg["topics"].values()))
        .option("startingOffsets", "earliest")  # only for the first start; after that the checkpoint decides
        .option("maxOffsetsPerTrigger", cfg["stream"]["max_events_per_batch"])
        .load()
        .select("topic", "partition", "offset", "timestamp", F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"))
    )

    def handle(batch, batch_id: int) -> None:
        t0 = time.time()
        # The query id is stored in the checkpoint, so it is the same after a restart.
        query_id = batch.sparkSession.sparkContext.getLocalProperty("sql.streaming.queryId")
        info = process_batch(batch, batch_id, query_id, cfg, rules)
        print(f"batch {batch_id}: {info['events']:,} events, {info['closed']:,} payments reached their deadline, "
              f"{info['written']:,} rows to Postgres, simulated time {info['sim_time']}, took {time.time() - t0:.1f}s "
              f"({info['steps']})",
              flush=True)
        if batch_id and batch_id % cfg["stream"]["optimize_every"] == 0:
            t0 = time.time()
            optimize(batch.sparkSession)
            print(f"  compacted small files in {time.time() - t0:.1f}s", flush=True)

    writer = events.writeStream.foreachBatch(handle).option("checkpointLocation", f"{ROOT}/_checkpoint")
    if args.available_now:
        writer = writer.trigger(availableNow=True)
    writer.start().awaitTermination()
    spark.stop()


if __name__ == "__main__":
    main()

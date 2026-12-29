"""S1 check: did Kafka receive exactly the selected landing rows, and is a replay repeatable?

Run (after running streaming/replayer.py twice, --no-wait is fine):
    docker compose -f docker-compose.yml -f docker-compose.streaming.yml exec stream \
        python /opt/project/tests/check_stream_replay.py

Looks at the two newest finished replays. Exits 1 if any check fails.
"""
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

from pipeline.spark_session import get_spark
from streaming.common import kafka_bootstrap, load_config
from streaming.replayer import select_rows


def main() -> int:
    cfg = load_config()
    topics = cfg["topics"]
    spark = get_spark("check-stream-replay")
    raw = (
        spark.read.format("kafka").option("kafka.bootstrap.servers", kafka_bootstrap())
        .option("subscribe", ",".join(topics.values())).option("includeHeaders", "true")
        .option("startingOffsets", "earliest").load()
    )
    events = raw.select(
        "topic", "partition", "offset", F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        F.expr("cast(filter(headers, h -> h.key = 'replay_id')[0].value as string)").alias("replay_id"),
    )
    # A finished replay has sent the final clock tick; one that was stopped early has not.
    ticks = events.where(F.col("topic") == topics["clock"]).groupBy("replay_id").agg(
        F.max(F.get_json_object("value", "$.sim_time")).alias("last_tick")).collect()
    final_tick = max((r.last_tick for r in ticks), default=None)
    ids = sorted((r.replay_id for r in ticks if r.last_tick == final_tick), reverse=True)[:2]
    print(f"{len(ticks)} replays in Kafka, comparing finished replays {ids}")
    if len(ids) < 2:
        print("FAIL  need two finished replays in Kafka: run the replayer twice first")
        return 1
    events = events.where(F.col("replay_id").isin(ids)).cache()
    newest = events.where(F.col("replay_id") == ids[0])

    checks = []

    # 1. The data in the events is exactly the landing rows: nothing lost, added or changed.
    for source, rows in select_rows(spark, cfg["replay"]).items():
        cols = sorted(rows.columns)
        schema = f"source string, event_time string, data struct<{', '.join(f'`{c}`:string' for c in cols)}>"
        sent = newest.where(F.col("topic") == topics[source]).select(
            F.from_json("value", schema).alias("e")).select("e.data.*").select(*cols).cache()
        expected = rows.select(*cols).cache()
        n_sent, n_expected = sent.count(), expected.count()
        missing, extra = expected.exceptAll(sent).count(), sent.exceptAll(expected).count()
        checks.append((f"{source}: events equal the selected landing rows",
                       n_sent == n_expected > 0 and missing == 0 and extra == 0,
                       f"{n_sent:,} sent, {n_expected:,} expected, {missing} missing, {extra} extra"))

    # 2. Replaying twice sends identical events (order-independent hash of every key and value).
    data = events.where(F.col("topic") != topics["clock"])
    prints = {r.replay_id: (r.n, r.fp) for r in data.groupBy("replay_id").agg(
        F.count("*").alias("n"), F.sum(F.xxhash64("topic", "key", "value") % 1_000_000_007).alias("fp")).collect()}
    checks.append(("two replays send identical events", prints[ids[0]] == prints[ids[1]],
                   f"{ids[1]}: {prints[ids[1]]}, {ids[0]}: {prints[ids[0]]}"))

    # 3. Each payment's events are in time order on its topic.
    timed = newest.where(F.col("topic") != topics["clock"]).withColumn(
        "event_time", F.get_json_object("value", "$.event_time"))
    prev = F.lag("event_time").over(Window.partitionBy("topic", "key").orderBy("offset"))
    disorder = timed.withColumn("prev", prev).where("event_time < prev").count()
    split = timed.groupBy("topic", "key").agg(F.countDistinct("partition").alias("p")).where("p > 1").count()
    checks.append(("each payment's events are in time order", disorder == 0 and split == 0,
                   f"{disorder} out of order, {split} payments split over partitions"))

    # 4. The clock only moves forward and ends after the last event.
    clock = [r[0] for r in newest.where(F.col("topic") == topics["clock"]).orderBy("offset")
             .select(F.get_json_object("value", "$.sim_time")).collect()]
    last_event = timed.agg(F.max("event_time")).first()[0]
    checks.append(("clock moves forward and passes the last event",
                   clock == sorted(set(clock)) and clock[-1] > last_event,
                   f"{len(clock)} ticks, last {clock[-1]}, last event {last_event}"))

    failed = 0
    for name, ok, detail in checks:
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")
    print(f"\n{len(checks) - failed}/{len(checks)} checks passed")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

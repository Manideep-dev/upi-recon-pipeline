"""S1: replay the batch landing files as live Kafka events, in simulated time.

    landing/<source>/<date>/*.csv  ->  Kafka topics upi.ledger, upi.settlement, upi.bank

Why replay instead of generating new data: batch and streaming then see exactly
the same records, so their results can be compared payment by payment.

How it works:
  1. select   the same sample of payments (by rrn) from all three sources
  2. time     give every record an event_time: the ledger has one (txn_ts); settlement
              and bank only have a date, so they get a repeatable time on that date
  3. send     one slice of simulated time after another. After each slice, a clock tick
              goes into EVERY partition: "everything up to this time is in front of me"

Why a tick per partition: Kafka keeps order only inside a partition, and Spark reads the
partitions at different speeds. A single clock topic could be read ahead of the payments,
and then payments would look overdue. (Flink watermarks work the same way.)

An event:
    key      rrn, so all records of a payment on a topic stay in order (same partition)
    value    {"source": "bank", "event_time": "...", "data": {the CSV row, all strings}}
    header   replay_id, which run sent it. It is not in the value, so replaying twice
             sends identical events.

Run (real-time pacing, seconds_per_day in config.yaml):
    docker compose -f docker-compose.yml -f docker-compose.streaming.yml exec stream \
        python /opt/project/streaming/replayer.py
Add --no-wait to send everything as fast as possible (for tests), and --chaos to deliver
some events late, some twice, and all of them out of order within a slice.
"""
import argparse
import time
from datetime import datetime, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from generator.common import load_config as load_generator_config
from generator.common import uniform
from pipeline.bronze.ingest import SOURCES
from pipeline.spark_session import get_spark, lake_path
from streaming.common import CLOCK_KEY, kafka_bootstrap, load_config

TIME_FORMAT = "yyyy-MM-dd HH:mm:ss"
KAFKA_TASKS = 4  # parallel senders, one per topic partition is enough


# ------------------------------------------------------------------ 1. select
def read_landing(spark, source: str) -> DataFrame:
    """The raw daily files, every column a string, exactly as batch bronze reads them."""
    # Keep the date in the folder name as text instead of letting Spark guess a type.
    spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
    return spark.read.option("header", True).option("inferSchema", False).csv(lake_path("landing", source))


def select_rows(spark, replay: dict) -> dict:
    """source name -> the landing rows to replay."""
    # A hash of the rrn picks the sample, so all records of a payment are in or out together.
    in_sample = F.pmod(F.xxhash64("rrn"), F.lit(100)) < replay["sample_percent"]
    ledger = read_landing(spark, "ledger").where(in_sample).where(
        F.col("business_date").between(replay["start_date"], replay["end_date"])
    )
    payments = ledger.select("rrn").distinct()
    rows = {"ledger": ledger}
    for source in ("settlement", "bank"):  # every record of those payments, whatever its date
        rows[source] = read_landing(spark, source).where(in_sample).join(payments, "rrn", "left_semi")
    return rows


# -------------------------------------------------------------------- 2. time
def time_on_date(date_col: str, id_col: str, hours: list, seed: int):
    """A repeatable time on the record's date, between hours[0] and hours[1]."""
    start, end = hours[0] * 3600, hours[1] * 3600
    seconds = F.floor(start + uniform(seed, "event_time", key=id_col) * (end - start))
    return F.timestamp_seconds(F.unix_timestamp(F.col(date_col).cast("timestamp")) + seconds)


def build_events(rows: dict, replay: dict, seed: int) -> DataFrame:
    """All sources as one table of events: source, rrn, event_time, value."""
    hours = replay["hours"]
    event_time = {
        "ledger": F.col("txn_ts").cast("timestamp"),
        "settlement": F.when(
            F.col("txn_type") == "REVERSAL",
            time_on_date("settlement_date", "settlement_id", hours["settlement_reversal"], seed),
        ).otherwise(time_on_date("settlement_date", "settlement_id", hours["settlement_sale"], seed)),
        "bank": time_on_date("value_date", "bank_txn_id", hours["bank"], seed),
    }
    events = None
    for source, df in rows.items():
        # Sorted column names: the JSON text is the same however Spark orders the columns.
        data = F.struct(*sorted(df.columns))
        one = df.select(F.lit(source).alias("source"), "rrn", event_time[source].alias("event_time"), data.alias("data"))
        one = one.select(
            "source", "rrn", "event_time",
            F.to_json(F.struct(
                "source", F.date_format("event_time", TIME_FORMAT).alias("event_time"), "data",
            )).alias("value"),
        )
        events = one if events is None else events.unionByName(one)
    return events


def add_delivery(events: DataFrame, chaos: dict, seed: int) -> DataFrame:
    """Add delivered_at (when the event is sent) and send_order (its place within a slice).

    Normally an event is delivered when it happens. With chaos, some are late, some come
    twice, and the order is random. The choice is a hash, so every chaos replay is the same.
    """
    if not chaos:
        return events.withColumn("delivered_at", F.col("event_time")).withColumn("send_order", F.unix_timestamp("event_time"))

    def delay(salt: str):
        return F.floor(uniform(seed, salt, key="value") * chaos["late_hours_max"] * 3600)

    def deliver(df: DataFrame, delay_seconds) -> DataFrame:
        return df.withColumn("delivered_at", F.timestamp_seconds(F.unix_timestamp("event_time") + delay_seconds))

    is_late = uniform(seed, "late", key="value") < chaos["late_share"]
    first = deliver(events, F.when(is_late, delay("late_by")).otherwise(0))
    second = deliver(events.where(uniform(seed, "twice", key="value") < chaos["twice_share"]), delay("twice_by"))
    return first.unionByName(second).withColumn("send_order", F.xxhash64("value", "delivered_at"))


# -------------------------------------------------------------------- 3. send
def to_kafka(df: DataFrame, replay_id: str) -> None:
    """Send rows of (topic, key, value, partition). Returns when Kafka has confirmed all of them.

    partition null = Kafka picks it from the key, so a payment always goes to the same one.
    """
    header = F.array(F.struct(F.lit("replay_id").alias("key"), F.lit(replay_id).cast("binary").alias("value")))
    (
        df.select("topic", "key", "value", "partition", header.alias("headers"))
        .write.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap())
        .option("includeHeaders", "true")
        .save()
    )


def clock_ticks(spark, cfg: dict, sim_time: str) -> DataFrame:
    """One tick for every partition of every topic."""
    topics = F.explode(F.array(*[F.lit(t) for t in cfg["topics"].values()])).alias("topic")
    return spark.range(cfg["partitions"]).select(
        topics, F.lit(CLOCK_KEY).alias("key"), F.to_json(F.struct(F.lit(sim_time).alias("sim_time"))).alias("value"),
        F.col("id").cast("int").alias("partition"),
    )


def replay_events(spark, events: DataFrame, cfg: dict, slice_minutes: int, wait_per_slice: float, replay_id: str) -> int:
    topics = cfg["topics"]
    topic = F.create_map(*[F.lit(x) for kv in topics.items() for x in kv])[F.col("source")]
    # All events of a payment in one task, in time order, so Kafka receives them in order.
    ready = (
        events.withColumn("topic", topic).withColumn("key", F.col("rrn")).withColumn("partition", F.lit(None).cast("int"))
        .repartition(KAFKA_TASKS, "rrn").sortWithinPartitions("send_order", "value").cache()
    )
    total, last = ready.agg(F.count("*"), F.date_format(F.max("delivered_at"), TIME_FORMAT)).first()
    if not total:
        raise SystemExit("Nothing to replay. Generate the landing files first (generator/).")

    now = datetime.fromisoformat(cfg["replay"]["start_date"])
    # Run to the end of the last day, so the clock also passes that day's deadlines.
    end = datetime.fromisoformat(last[:10]) + timedelta(days=1)
    print(f"Replay {replay_id}: {total:,} events, simulated {now} to {end}", flush=True)
    while now < end:
        started = time.time()
        upto = min(now + timedelta(minutes=slice_minutes), end)
        # Text -> timestamp in Spark, so both sides use the session time zone (IST).
        in_slice = (F.col("delivered_at") >= F.lit(str(now)).cast("timestamp")) & (
            F.col("delivered_at") < F.lit(str(upto)).cast("timestamp")
        )
        to_kafka(ready.where(in_slice), replay_id)
        # Ticks are sent only after the slice is confirmed, so in each partition they come after its events.
        to_kafka(clock_ticks(spark, cfg, str(upto)), replay_id)
        if upto.hour == 0 and upto.minute == 0:
            print(f"  simulated time {upto}", flush=True)
        now = upto
        time.sleep(max(0.0, wait_per_slice - (time.time() - started)))
    return total


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay landing files as Kafka events in simulated time.")
    parser.add_argument("--no-wait", action="store_true", help="send one day per slice without pausing")
    parser.add_argument("--chaos", action="store_true", help="deliver events late, twice and out of order")
    args = parser.parse_args()

    cfg = load_config()
    replay = cfg["replay"]
    slice_minutes = 1440 if args.no_wait else replay["slice_minutes"]
    wait = 0.0 if args.no_wait else replay["seconds_per_day"] * slice_minutes / 1440
    replay_id = datetime.now().strftime("%Y%m%dT%H%M%S")

    spark = get_spark("replayer")
    t0 = time.time()
    seed = load_generator_config()["seed"]
    events = add_delivery(build_events(select_rows(spark, replay), replay, seed), replay["chaos"] if args.chaos else None, seed)
    total = replay_events(spark, events, cfg, slice_minutes, wait, replay_id)
    print(f"Replay {replay_id} done: {total:,} events in {time.time() - t0:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()

"""S6: measure the last streaming run and save the numbers to docs/metrics/.

    latency     per event: from the time Kafka received it to the Postgres commit of its micro-batch (real seconds)
    throughput  events per second of processing time, over all micro-batches after the first
                (the first one also creates the tables)
    early       how much earlier a problem was visible than in the daily batch, in simulated hours.
                Batch for date D can run at the earliest when the files of its cutoff date are complete,
                so at the end of that day.

Run (after a replay has been processed):
    docker compose exec stream python /opt/project/streaming/measure.py --label stream_live
"""
import argparse
import json
import os
from datetime import datetime

from pyspark.sql import functions as F

from pipeline.serving.db import connect
from pipeline.spark_session import get_spark
from streaming.tables import ROOT

METRICS_DIR = "/opt/project/docs/metrics"


def main() -> None:
    parser = argparse.ArgumentParser(description="Measure latency and throughput of the last streaming run.")
    parser.add_argument("--label", required=True, help="name of the metrics file")
    args = parser.parse_args()

    conn = connect()
    with conn, conn.cursor() as cur:
        cur.execute("SELECT batch_id, events, extract(epoch FROM started_at)::float8, extract(epoch FROM committed_at)::float8 "
                    "FROM stream_batches ORDER BY batch_id")
        batches = cur.fetchall()
    conn.close()

    spark = get_spark("stream-measure")
    spark.conf.set("spark.sql.shuffle.partitions", 16)
    commits = F.broadcast(spark.createDataFrame([(b[0], b[3]) for b in batches], "_batch_id long, committed double"))
    events = None
    for source in ("ledger", "settlement", "bank"):
        df = spark.read.format("delta").load(f"{ROOT}/bronze/{source}").select("_batch_id", "_ingested_at")
        events = df if events is None else events.unionByName(df)
    seconds = F.col("committed") - F.col("_ingested_at").cast("double")
    lat = events.join(commits, "_batch_id").agg(
        F.percentile_approx(seconds, F.array(F.lit(0.5), F.lit(0.95)), 10000).alias("p"), F.max(seconds).alias("max")).first()

    timed = [(events_, end - begin) for _, events_, begin, end in batches if events_]
    later = timed[1:] or timed
    durations = sorted(s for _, s in timed)

    live = spark.read.format("delta").load(f"{ROOT}/gold/recon_live")
    batch_ready = F.unix_timestamp(F.date_add("cutoff_date", 1).cast("timestamp"))
    hours = (batch_ready - F.unix_timestamp(F.col("status_since").cast("timestamp"))) / 3600
    early = live.where(F.col("status").isin("duplicate", "amount_mismatch", "reversed_or_refunded")).groupBy("status").agg(
        F.count("*").alias("n"), F.percentile_approx(hours, 0.5).alias("median")).collect()

    result = {
        "label": args.label,
        "finished_at": datetime.now().isoformat(timespec="seconds"),
        "events": sum(b[1] for b in batches),
        "micro_batches_with_events": len(timed),
        "micro_batch_seconds": {"median": round(durations[len(durations) // 2], 1), "max": round(durations[-1], 1)},
        "latency_seconds": {"p50": round(lat["p"][0], 1), "p95": round(lat["p"][1], 1), "max": round(lat["max"], 1)},
        "events_per_second_processing": round(sum(e for e, _ in later) / sum(s for _, s in later)),
        "results_revised_after_deadline": live.where("revision > 0").count(),
        "visible_earlier_than_batch_simulated_hours_median": {r["status"]: round(r["median"], 1) for r in early},
        "files": {name: spark.sql(f"DESCRIBE DETAIL delta.`{ROOT}/{name}`").first()["numFiles"] for name in
                  ("bronze/ledger", "silver/ledger", "silver/settlement", "silver/bank", "gold/recon_live")},
    }
    os.makedirs(METRICS_DIR, exist_ok=True)
    with open(os.path.join(METRICS_DIR, f"{args.label}.json"), "w") as f:
        json.dump(result, f, indent=2)
    print(json.dumps(result, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()

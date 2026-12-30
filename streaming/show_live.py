"""Look at the live results while the streaming job runs.

Run:
    docker compose exec stream python /opt/project/streaming/show_live.py               # counts per status
    docker compose exec stream python /opt/project/streaming/show_live.py --rrn <rrn>   # one payment
"""
import argparse

from pyspark.sql import functions as F

from pipeline.spark_session import get_spark
from streaming.bronze import simulated_now
from streaming.common import load_config
from streaming.tables import ROOT


def main() -> None:
    parser = argparse.ArgumentParser(description="Show live reconciliation results.")
    parser.add_argument("--rrn", help="show this payment only")
    args = parser.parse_args()
    spark = get_spark("show-live")
    live = spark.read.format("delta").load(f"{ROOT}/gold/recon_live")
    print(f"Clock received: {simulated_now(spark, load_config())} (results can be one micro-batch behind)")
    if args.rrn:
        live.where(F.col("rrn") == args.rrn).show(vertical=True, truncate=False)
    else:
        live.groupBy("business_date").pivot("is_final", [False, True]).count().withColumnsRenamed(
            {"false": "provisional", "true": "final"}).orderBy("business_date").show()
        live.groupBy("status", "is_final").count().orderBy("is_final", F.desc("count")).show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

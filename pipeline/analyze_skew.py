"""D8: measure data skew and what it does to Spark's shuffle partitions.

The merchant mix is deliberately skewed (a few big merchants, a long tail).
This script measures:
  1. how concentrated payments are by merchant
  2. how evenly rows land in shuffle partitions when Spark shuffles by
     merchant_id (merchant summary) and by rrn (every recon/silver join),
     as max / median rows per partition (1.0 = perfectly even)
  3. how many rows the merchant aggregation actually shuffles, thanks to
     map-side partial aggregation

Run:
    docker compose exec airflow-scheduler python /opt/project/pipeline/analyze_skew.py
"""
from pyspark.sql import functions as F

from pipeline.spark_session import get_spark, lake_path

PARTITIONS = 200  # spark.sql.shuffle.partitions default


def partition_balance(df, key: str) -> dict:
    """Rows per shuffle partition if Spark hash-partitions df by `key` into 200 partitions."""
    sizes = (
        df.groupBy(F.pmod(F.hash(key), F.lit(PARTITIONS)).alias("p")).count()
        .agg(F.max("count").alias("max"), F.percentile_approx("count", 0.5).alias("median"),
             F.count("*").alias("non_empty"))
        .first()
    )
    return {"max": sizes["max"], "median": sizes["median"], "non_empty": sizes["non_empty"],
            "max_over_median": round(sizes["max"] / sizes["median"], 2)}


def main() -> None:
    spark = get_spark("analyze-skew")
    results = spark.read.format("delta").load(lake_path("gold", "recon_results")).cache()
    total = results.count()

    per_merchant = results.groupBy("merchant_id").count().orderBy(F.desc("count")).collect()
    top1 = per_merchant[0]
    top10 = sum(r["count"] for r in per_merchant[:10])
    top_10pct = sum(r["count"] for r in per_merchant[: max(1, len(per_merchant) // 10)])
    median_merchant = per_merchant[len(per_merchant) // 2]["count"]

    print(f"Payments: {total:,} across {len(per_merchant)} merchants")
    print(f"  biggest merchant {top1['merchant_id']}: {top1['count']:,} payments = {top1['count'] / total:.1%}"
          f" ({top1['count'] / median_merchant:.0f}x the median merchant)")
    print(f"  top 10 merchants: {top10 / total:.1%};  top 10% of merchants: {top_10pct / total:.1%}")

    for key in ["merchant_id", "rrn"]:
        b = partition_balance(results, key)
        print(f"Shuffle by {key:<12}: {b['non_empty']} non-empty partitions, max {b['max']:,} rows, "
              f"median {b['median']:,}, max/median = {b['max_over_median']}")

    # Map-side partial aggregation: each input task pre-aggregates per merchant-day before the
    # shuffle, so only (tasks x merchant-days) rows cross the network, not one row per payment.
    tasks = results.rdd.getNumPartitions()
    merchant_days = results.select("business_date", "merchant_id").distinct().count()
    print(f"Merchant summary shuffle: at most {tasks} tasks x {merchant_days:,} merchant-days ="
          f" {tasks * merchant_days:,} partial rows instead of {total:,} payments")
    spark.stop()


if __name__ == "__main__":
    main()

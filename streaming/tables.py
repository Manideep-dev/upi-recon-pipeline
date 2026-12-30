"""Delta table helpers for the streaming project. All its tables live under s3a://lake/streaming/."""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.spark_session import lake_path

ROOT = lake_path("streaming")  # kept apart from the batch tables


def table_exists(spark, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def create_if_missing(spark, path: str, like: DataFrame, partition_col: str) -> None:
    """Create an empty table with the columns of `like`."""
    if not table_exists(spark, path):
        like.limit(0).write.format("delta").partitionBy(partition_col).save(path)


def optimize(spark, root: str = ROOT) -> None:
    """Merge the many small files that micro-batches leave behind into larger ones.

    Called by the streaming job between two micro-batches, so it never competes with its own MERGE.
    """
    names = [f"bronze/{s}" for s in ("ledger", "settlement", "bank", "clock")]
    names += [f"silver/{s}" for s in ("ledger", "settlement", "bank")] + ["gold/recon_live"]
    for name in names:
        if table_exists(spark, f"{root}/{name}"):
            DeltaTable.forPath(spark, f"{root}/{name}").optimize().executeCompaction()


def sync_keys(spark, path: str, touched: DataFrame, new_rows: DataFrame, keys: list, partition_col: str,
              date_range: tuple, update_when: str, update_set: dict = None) -> None:
    """Make the table hold exactly `new_rows` for the `touched` keys. Other keys are not looked at.

        key in table and in new_rows      -> update, if update_when says it really changed
        key in table, not in new_rows     -> delete (e.g. two conflicting versions turned up)
        key not in table, in new_rows     -> insert

    Running it twice with the same input changes nothing the second time, which is
    what makes a retried micro-batch safe. date_range limits the scan to those partitions.
    """
    create_if_missing(spark, path, new_rows, partition_col)
    source = touched.join(new_rows.withColumn("_found", F.lit(True)), keys, "left")
    match = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    columns = {c: f"s.{c}" for c in new_rows.columns}
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(source.alias("s"), f"{match} AND t.{partition_col} BETWEEN '{date_range[0]}' AND '{date_range[1]}'")
        .whenMatchedDelete("s._found IS NULL")
        .whenMatchedUpdate(update_when, {**columns, **(update_set or {})})
        .whenNotMatchedInsert("s._found", columns)
        .execute()
    )

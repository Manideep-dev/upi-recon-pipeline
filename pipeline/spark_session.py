"""Builds the one SparkSession every pipeline job uses.

Delta Lake and the s3a filesystem (for MinIO) are configured here so jobs
never repeat this setup. The jars are already baked into the Docker image.
"""
import os

from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
        # UPI runs on Indian time: dates and timestamps are interpreted in IST.
        .config("spark.sql.session.timeZone", "Asia/Kolkata")
        # Delta Lake: SQL extension + catalog so Delta tables, MERGE and history work.
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # s3a -> MinIO. Path-style access because MinIO does not use bucket subdomains.
        .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


def lake_path(*parts: str) -> str:
    """s3a://<bucket>/<parts...>, e.g. lake_path("bronze", "ledger")."""
    return "s3a://" + "/".join([os.environ.get("LAKE_BUCKET", "lake"), *parts])

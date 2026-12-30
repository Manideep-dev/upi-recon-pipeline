"""Start the streaming project from zero: empty its Kafka topics, delete its lake and Postgres tables.

Touches only the upi.* topics, s3a://lake/streaming/ and the stream_* tables. Batch data is never touched.
Stop the streaming job and the replayer first.

Run:
    docker compose exec stream python /opt/project/streaming/reset.py
"""
import time

from pipeline.serving.db import connect
from pipeline.spark_session import get_spark
from streaming.common import kafka_bootstrap, load_config
from streaming.serving import ensure_stream_schema
from streaming.tables import ROOT


def delete_path(spark, path: str) -> None:
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration()).delete(hadoop_path, True)


def recreate_topics(spark, topics: list) -> None:
    """Delete the topics and create them again, empty, with the same number of partitions."""
    jvm = spark._jvm
    admin_api = jvm.org.apache.kafka.clients.admin  # comes with the Spark connector
    props = jvm.java.util.Properties()
    props.put("bootstrap.servers", kafka_bootstrap())
    admin = admin_api.AdminClient.create(props)
    try:
        names = jvm.java.util.ArrayList()
        for t in topics:
            names.add(t)
        described = admin.describeTopics(names).allTopicNames().get()
        new_topics = jvm.java.util.ArrayList()
        for t in topics:
            new_topics.add(admin_api.NewTopic(t, described.get(t).partitions().size(), 1))
        admin.deleteTopics(names).all().get()
        # Kafka deletes in the background, so wait until the names are free again.
        for _ in range(60):
            if not set(topics) & set(admin.listTopics().names().get()):
                break
            time.sleep(0.5)
        admin.createTopics(new_topics).all().get()
    finally:
        admin.close()


def main() -> None:
    spark = get_spark("stream-reset")
    topics = list(load_config()["topics"].values())
    recreate_topics(spark, topics)
    delete_path(spark, ROOT)
    conn = connect()
    with conn, conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS stream_recon_live, stream_batches")
    conn.close()
    ensure_stream_schema()  # empty tables, so the API answers "nothing yet" instead of failing
    print(f"Emptied topics {topics}, {ROOT} and the stream_* tables in Postgres")
    spark.stop()


if __name__ == "__main__":
    main()

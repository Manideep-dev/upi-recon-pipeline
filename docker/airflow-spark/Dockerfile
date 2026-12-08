# One image for Airflow and PySpark.
# Spark runs in local mode inside the Airflow containers (no separate Spark cluster),
# which is enough for 1M-10M rows on a laptop and keeps the stack small.
FROM apache/airflow:2.10.5-python3.11

# Spark needs a Java runtime.
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow
# Versions must line up:
#   pyspark 3.5.3   -> built against Hadoop 3.3.4 and Scala 2.12
#   delta-spark 3.2 -> the Delta release for Spark 3.5
#   hadoop-aws 3.3.4 + aws-java-sdk-bundle 1.12.262 -> the s3a:// filesystem used to talk to MinIO
ARG PYSPARK_VERSION=3.5.3
ARG DELTA_VERSION=3.2.1
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262

RUN pip install --no-cache-dir "pyspark==${PYSPARK_VERSION}" "delta-spark==${DELTA_VERSION}"

# Put the Delta and S3A jars straight into pyspark's jars folder at build time,
# so Spark never has to download them when a job starts.
RUN JARS_DIR="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
    && MVN=https://repo1.maven.org/maven2 \
    && curl -fsSL -o "$JARS_DIR/delta-spark_2.12-${DELTA_VERSION}.jar"     "$MVN/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar" \
    && curl -fsSL -o "$JARS_DIR/delta-storage-${DELTA_VERSION}.jar"        "$MVN/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar" \
    && curl -fsSL -o "$JARS_DIR/hadoop-aws-${HADOOP_AWS_VERSION}.jar"      "$MVN/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
    && curl -fsSL -o "$JARS_DIR/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar" "$MVN/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar"

# Project code is mounted at /opt/project (see docker-compose.yml).
ENV PYTHONPATH=/opt/project

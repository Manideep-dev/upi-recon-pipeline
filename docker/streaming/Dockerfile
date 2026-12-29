# The batch Spark image plus the Kafka connector. The batch image itself is not changed.
FROM upi-recon/airflow-spark:d1

# These are the exact versions Spark 3.5.3 is built with.
ARG PYSPARK_VERSION=3.5.3
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL_VERSION=2.11.1

RUN JARS_DIR="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
    && MVN=https://repo1.maven.org/maven2 \
    && for a in spark-sql-kafka-0-10_2.12 spark-token-provider-kafka-0-10_2.12; do \
         curl -fsSL -o "$JARS_DIR/$a-${PYSPARK_VERSION}.jar" "$MVN/org/apache/spark/$a/${PYSPARK_VERSION}/$a-${PYSPARK_VERSION}.jar" || exit 1; \
       done \
    && curl -fsSL -o "$JARS_DIR/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" "$MVN/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
    && curl -fsSL -o "$JARS_DIR/commons-pool2-${COMMONS_POOL_VERSION}.jar" "$MVN/org/apache/commons/commons-pool2/${COMMONS_POOL_VERSION}/commons-pool2-${COMMONS_POOL_VERSION}.jar"

# Apache Flink + the jars it needs to read Kafka and write the Iceberg REST
# catalog over MinIO (S3). These versions are mutually compatible:
#   Flink 1.20 · Iceberg 1.9.2 · flink-sql-connector-kafka 3.3.0-1.20
FROM flink:1.20.0-scala_2.12-java17

ARG ICEBERG=1.9.2
ARG FLINK_MINOR=1.20
ARG KAFKA_CONN=3.3.0-1.20
ARG HADOOP=2.8.3-10.0
ARG MVN=https://repo1.maven.org/maven2

RUN set -eux; cd /opt/flink/lib; \
    curl -fsSLO ${MVN}/org/apache/iceberg/iceberg-flink-runtime-${FLINK_MINOR}/${ICEBERG}/iceberg-flink-runtime-${FLINK_MINOR}-${ICEBERG}.jar; \
    curl -fsSLO ${MVN}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG}/iceberg-aws-bundle-${ICEBERG}.jar; \
    curl -fsSLO ${MVN}/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONN}/flink-sql-connector-kafka-${KAFKA_CONN}.jar; \
    # Iceberg's Flink runtime references org.apache.hadoop.conf.Configuration even
    # for the REST catalog, so Flink needs Hadoop on the classpath.
    curl -fsSLO ${MVN}/org/apache/flink/flink-shaded-hadoop-2-uber/${HADOOP}/flink-shaded-hadoop-2-uber-${HADOOP}.jar

# Spark imajı: resmi apache/spark + Kafka bağlayıcısı + PyYAML
# Kafka jar'ları imaja gömülür; böylece iş her başladığında internetten paket indirmez.
FROM apache/spark:3.5.3

USER root

ARG SPARK_VERSION=3.5.3
ARG SCALA_VERSION=2.12
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG POOL2_VERSION=2.11.1
ARG MAVEN=https://repo1.maven.org/maven2

RUN cd /opt/spark/jars \
 && wget -q ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar \
 && wget -q ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar \
 && wget -q ${MAVEN}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar \
 && wget -q ${MAVEN}/org/apache/commons/commons-pool2/${POOL2_VERSION}/commons-pool2-${POOL2_VERSION}.jar \
 && pip3 install --no-cache-dir "pyyaml==6.0.2" \
 && mkdir -p /opt/yazlab/checkpoint && chown -R spark:spark /opt/yazlab

USER spark

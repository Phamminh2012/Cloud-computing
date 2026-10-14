# Flink 1.20 + PyFlink + Kafka/Avro-registry/Iceberg connectors. Same image locally and on the AWS session box.
FROM flink:1.20.3-scala_2.12-java17

# PyFlink has no aarch64 wheels: pemja compiles against JDK headers (the base image only has a JRE).
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-pip python3-dev build-essential \
      gettext-base openjdk-17-jdk-headless \
    && ln -sf /usr/bin/python3 /usr/bin/python \
    && JAVA_HOME=$(dirname $(dirname $(readlink -f $(which javac)))) pip3 install --no-cache-dir apache-flink==1.20.3 \
    && apt-get purge -y openjdk-17-jdk-headless build-essential && apt-get autoremove -y && rm -rf /var/lib/apt/lists/*

ARG M=https://repo1.maven.org/maven2
RUN cd /opt/flink/lib && for jar in \
      org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar \
      org/apache/flink/flink-sql-avro-confluent-registry/1.20.3/flink-sql-avro-confluent-registry-1.20.3.jar \
      org/apache/iceberg/iceberg-flink-runtime-1.20/1.9.2/iceberg-flink-runtime-1.20-1.9.2.jar \
      org/apache/iceberg/iceberg-aws-bundle/1.9.2/iceberg-aws-bundle-1.9.2.jar \
      org/apache/hadoop/hadoop-client-api/3.3.6/hadoop-client-api-3.3.6.jar \
      org/apache/hadoop/hadoop-client-runtime/3.3.6/hadoop-client-runtime-3.3.6.jar; \
    do wget -q "$M/$jar"; done

COPY features /opt/pipeline/features
COPY schemas /opt/pipeline/schemas
COPY flink/jobs /opt/pipeline/jobs
ENV PYTHONPATH=/opt/pipeline

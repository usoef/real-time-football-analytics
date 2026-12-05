# Flink with PyFlink, the Kafka and JDBC connectors, S3 support and the Parquet format.
# Connector versions must match the Flink version; check Maven Central if a download fails.
FROM flink:1.18.1-scala_2.12

RUN apt-get update -y && \
    apt-get install -y --no-install-recommends python3 python3-pip python3-dev curl && \
    ln -sf /usr/bin/python3 /usr/bin/python && \
    rm -rf /var/lib/apt/lists/*

RUN pip3 install --no-cache-dir apache-flink==1.18.1

# S3 plugin (shipped in opt/) for checkpoints and Parquet on Silo
RUN mkdir -p /opt/flink/plugins/s3-fs-hadoop && \
    cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/

# Kafka and JDBC connectors, PostgreSQL driver
RUN curl -fSL -o /opt/flink/lib/flink-sql-connector-kafka-3.1.0-1.18.jar \
      https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar && \
    curl -fSL -o /opt/flink/lib/flink-connector-jdbc-3.1.2-1.18.jar \
      https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.1.2-1.18/flink-connector-jdbc-3.1.2-1.18.jar && \
    curl -fSL -o /opt/flink/lib/postgresql-42.7.3.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar

# Parquet format, plus the Hadoop classes the Parquet writer needs.
# The Hadoop uber jar bundles an old commons-cli, which breaks 'flink cancel' (use the REST API instead).
RUN curl -fSL -o /opt/flink/lib/flink-sql-parquet-1.18.1.jar \
      https://repo1.maven.org/maven2/org/apache/flink/flink-sql-parquet/1.18.1/flink-sql-parquet-1.18.1.jar && \
    curl -fSL -o /opt/flink/lib/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar \
      https://repo1.maven.org/maven2/org/apache/flink/flink-shaded-hadoop-2-uber/2.8.3-10.0/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar

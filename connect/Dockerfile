# syntax=docker/dockerfile:1
FROM scratch AS plugin
ADD --chmod=0644 --checksum=sha256:fc24f6f644820758d81414d18cdc3fca0271080230290cf4ffdb1d238e1f1b1a https://repo.maven.apache.org/maven2/io/debezium/debezium-connector-postgres/3.0.0.Final/debezium-connector-postgres-3.0.0.Final-plugin.tar.gz /postgres.tgz

FROM apache/kafka:3.9.1
RUN --mount=from=plugin,source=/postgres.tgz,target=/tmp/postgres.tgz \
    mkdir -p /tmp/kafka-connect-plugins && \
    tar -xzf /tmp/postgres.tgz -C /tmp/kafka-connect-plugins

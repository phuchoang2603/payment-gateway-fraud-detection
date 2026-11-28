FROM quay.io/strimzi/kafka:1.3.1-kafka-4.3.2

ARG DEBEZIUM_VERSION=3.7.1.Final
ARG DEBEZIUM_POSTGRES_SHA512=d118c8eb994153c9cb687ee9071d09d07b5a03aafc03f5d898bd8ffa86ba801342be30723736f8d2803ae4a708a33295335f54d9f1af99d8c348461579a85868

USER root
RUN mkdir -p /opt/kafka/plugins/debezium-connector-postgres && \
  curl -fsSL -o /tmp/debezium-postgres.tar.gz \
    "https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz" && \
  echo "${DEBEZIUM_POSTGRES_SHA512}  /tmp/debezium-postgres.tar.gz" | sha512sum -c - && \
  tar -xzf /tmp/debezium-postgres.tar.gz -C /opt/kafka/plugins/debezium-connector-postgres --strip-components=1 && \
  rm /tmp/debezium-postgres.tar.gz && \
  chown -R 1001:0 /opt/kafka/plugins/debezium-connector-postgres

USER 1001

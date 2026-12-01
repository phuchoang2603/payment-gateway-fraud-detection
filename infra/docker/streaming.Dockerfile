FROM maven:3.10.0-eclipse-temurin-17 AS jvm-build
WORKDIR /workspace
COPY contracts ./contracts
COPY src/data-pipeline/streaming/jvm/pom.xml ./src/data-pipeline/streaming/jvm/pom.xml
COPY src/data-pipeline/streaming/jvm/src ./src/data-pipeline/streaming/jvm/src
RUN mvn -B -f src/data-pipeline/streaming/jvm/pom.xml -Dmaven.test.skip=true package

FROM flink:2.3.0-java17 AS plugins
RUN mkdir -p /opt/flink/plugins/s3-fs-native \
    && cp /opt/flink/opt/flink-s3-fs-native-2.3.0.jar /opt/flink/plugins/s3-fs-native/

FROM flink:2.3.0-java17
COPY --from=jvm-build /workspace/src/data-pipeline/streaming/jvm/target/fraud-streaming-1.0.0.jar /opt/flink/opt/fraud-streaming.jar
COPY --from=plugins /opt/flink/plugins/s3-fs-native /opt/flink/plugins/s3-fs-native
COPY contracts/features/fraud-snapshot-v3.yaml /contracts/features/
USER flink
WORKDIR /opt/flink

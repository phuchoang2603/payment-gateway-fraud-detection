package dev.fraud.stream;

import static org.junit.jupiter.api.Assertions.*;

import features.v3.Features;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

class PackagedJobIT {
  static Schema silver() {
    var total = Types.StructType.of(NestedField.optional(20, "minor_units", Types.LongType.get()));
    var snapshot = Types.StructType.of(NestedField.optional(21, "total", total));
    var customer =
        Types.StructType.of(NestedField.optional(22, "customer_id", Types.StringType.get()));
    var merchant =
        Types.StructType.of(NestedField.optional(23, "merchant_id", Types.StringType.get()));
    var context =
        Types.StructType.of(
            NestedField.optional(24, "merchant", merchant),
            NestedField.optional(25, "customer", customer),
            NestedField.optional(26, "snapshot", snapshot));
    var method =
        Types.StructType.of(NestedField.optional(27, "fingerprint", Types.StringType.get()));
    var signals =
        Types.StructType.of(
            NestedField.optional(28, "payment_method", method),
            NestedField.optional(29, "device_fingerprint", Types.StringType.get()),
            NestedField.optional(30, "attempted_at", Types.TimestampType.withZone()));
    var started =
        Types.StructType.of(
            NestedField.optional(31, "attempt_id", Types.StringType.get()),
            NestedField.optional(32, "signals", signals),
            NestedField.optional(33, "context", context));
    var declined =
        Types.StructType.of(
            NestedField.optional(34, "attempt_id", Types.StringType.get()),
            NestedField.optional(35, "source", Types.StringType.get()));
    var succeeded =
        Types.StructType.of(NestedField.optional(36, "attempt_id", Types.StringType.get()));
    return new Schema(
        NestedField.required(1, "event_id", Types.StringType.get()),
        NestedField.required(2, "payment_id", Types.StringType.get()),
        NestedField.required(3, "integration_id", Types.StringType.get()),
        NestedField.required(4, "occurred_at", Types.TimestampType.withZone()),
        NestedField.required(5, "recorded_at", Types.TimestampType.withZone()),
        NestedField.optional(6, "attempt_started", started),
        NestedField.optional(7, "attempt_declined", declined),
        NestedField.optional(8, "payment_succeeded", succeeded),
        NestedField.optional(9, "payload_case", Types.StringType.get()));
  }

  static TimestampData at(long micros) {
    return TimestampData.fromEpochMillis(
        Math.floorDiv(micros, 1000), (int) Math.floorMod(micros, 1000) * 1000);
  }

  static StringData text(String value) {
    return StringData.fromString(value);
  }

  @Test
  @Timeout(420)
  void shadedJobReadsSilverHistoryThenKafkaAndWritesBothJournals() throws Exception {
    long now = Instant.now().getEpochSecond() * Wire.SECOND;
    try (Network network = Network.newNetwork();
        KafkaContainer kafka =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.1"))
                .withNetwork(network)
                .withNetworkAliases("kafka")
                .withListener("kafka:19092")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");
        GenericContainer<?> storage =
            new GenericContainer<>("rustfs/rustfs:1.0.6")
                .withNetwork(network)
                .withNetworkAliases("rustfs")
                .withEnv("RUSTFS_ACCESS_KEY", "admin")
                .withEnv("RUSTFS_SECRET_KEY", "password")
                .withExposedPorts(9000)
                .waitingFor(Wait.forListeningPort());
        GenericContainer<?> rest =
            new GenericContainer<>("apache/iceberg-rest-fixture:1.10.0")
                .withNetwork(network)
                .withNetworkAliases("rest")
                .withExposedPorts(8181)
                .withEnv("CATALOG_WAREHOUSE", "s3://warehouse/")
                .withEnv("CATALOG_IO__IMPL", "org.apache.iceberg.aws.s3.S3FileIO")
                .withEnv("CATALOG_S3_ENDPOINT", "http://rustfs:9000")
                .withEnv("CATALOG_S3_PATH__STYLE__ACCESS", "true")
                .withEnv("AWS_ACCESS_KEY_ID", "admin")
                .withEnv("AWS_SECRET_ACCESS_KEY", "password")
                .withEnv("AWS_REGION", "us-east-1")) {
      kafka.start();
      storage.start();
      rest.start();
      String endpoint = "http://" + storage.getHost() + ":" + storage.getMappedPort(9000);
      try (S3Client s3 =
          S3Client.builder()
              .endpointOverride(URI.create(endpoint))
              .region(Region.US_EAST_1)
              .forcePathStyle(true)
              .credentialsProvider(
                  StaticCredentialsProvider.create(AwsBasicCredentials.create("admin", "password")))
              .build()) {
        s3.createBucket(request -> request.bucket("warehouse"));
      }
      Map<String, String> props = new HashMap<>();
      props.put("uri", "http://" + rest.getHost() + ":" + rest.getMappedPort(8181));
      props.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
      props.put("s3.endpoint", endpoint);
      props.put("s3.path-style-access", "true");
      props.put("s3.access-key-id", "admin");
      props.put("s3.secret-access-key", "password");
      props.put("client.region", "us-east-1");
      CatalogLoader loader = CatalogLoader.rest("rest", new Configuration(), props);
      long snapshot;
      try (RESTCatalog catalog = new RESTCatalog()) {
        catalog.initialize("rest", props);
        catalog.createNamespace(Namespace.of("silver"));
        catalog.createTable(TableIdentifier.of("silver", "payment_events"), silver());
        var write = StreamExecutionEnvironment.getExecutionEnvironment();
        write.setParallelism(1);
        GenericRowData start =
            GenericRowData.of(
                text("history-start"),
                text("history-payment"),
                text("integration"),
                at(now - Wire.HOUR),
                at(now - Wire.HOUR),
                GenericRowData.of(
                    text("history-attempt"),
                    GenericRowData.of(
                        GenericRowData.of(text("method")), text("device"), at(now - Wire.HOUR)),
                    GenericRowData.of(
                        GenericRowData.of(text("merchant")),
                        GenericRowData.of(text("customer")),
                        GenericRowData.of(GenericRowData.of(100L)))),
                null,
                null,
                text("attempt_started"));
        GenericRowData decline =
            GenericRowData.of(
                text("history-decline"),
                text("history-payment"),
                text("integration"),
                at(now - Wire.HOUR + Wire.MINUTE),
                at(now - Wire.HOUR + Wire.MINUTE),
                null,
                GenericRowData.of(text("history-attempt"), text("DECLINE_SOURCE_RISK")),
                null,
                text("attempt_declined"));
        FlinkSink.forRowData(
                write.fromData(
                    TypeInformation.of(RowData.class), (RowData) start, (RowData) decline))
            .tableLoader(
                TableLoader.fromCatalog(loader, TableIdentifier.of("silver", "payment_events")))
            .append();
        write.execute("seed-silver");
        snapshot =
            catalog
                .loadTable(TableIdentifier.of("silver", "payment_events"))
                .currentSnapshot()
                .snapshotId();
      }

      try (Admin admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
        admin
            .createTopics(
                List.of(
                    new NewTopic(Topics.PAYMENTS, 1, (short) 1),
                    new NewTopic(Topics.JOURNAL, 1, (short) 1),
                    new NewTopic(Topics.REJECTS, 1, (short) 1)))
            .all()
            .get();
      }
      Properties producer = new Properties();
      producer.put("bootstrap.servers", kafka.getBootstrapServers());
      producer.put("key.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
      producer.put("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
      var live = KafkaPipelineTest.start("live-start", now).toBuilder();
      live.setPaymentId("live-payment").getAttemptStartedBuilder().setAttemptId("live-attempt");
      live.getAttemptStartedBuilder()
          .getContextBuilder()
          .getCustomerBuilder()
          .setCustomerId("customer");
      try (KafkaProducer<byte[], byte[]> out = new KafkaProducer<>(producer)) {
        out.send(new ProducerRecord<>(Topics.PAYMENTS, Wire.deterministic(live.build()))).get();
        out.send(new ProducerRecord<>(Topics.PAYMENTS, new byte[] {(byte) 255})).get();
      }

      Path root = Path.of(".").toAbsolutePath();
      try (GenericContainer<?> flink =
          new GenericContainer<>(DockerImageName.parse("flink:2.3.0-java17"))
              .withNetwork(network)
              .withLogConsumer(frame -> System.out.print("[flink] " + frame.getUtf8String()))
              .withEnv("KAFKA_BROKERS", "kafka:19092")
              .withEnv("FEATURE_RUN_ID", "it")
              .withEnv(
                  "FEATURE_HISTORY_START",
                  java.time.LocalDate.now(java.time.ZoneOffset.UTC).minusDays(31).toString())
              .withEnv("FEATURE_HISTORY_SNAPSHOT", Long.toString(snapshot))
              .withEnv("ICEBERG_REST_URI", "http://rest:8181")
              .withEnv("S3_ENDPOINT", "http://rustfs:9000")
              .withEnv("S3_PATH_STYLE", "true")
              .withEnv("AWS_REGION", "us-east-1")
              .withEnv("AWS_ACCESS_KEY_ID", "admin")
              .withEnv("AWS_SECRET_ACCESS_KEY", "password")
              .withCopyFileToContainer(
                  MountableFile.forHostPath(root.resolve("target/fraud-streaming-1.0.0.jar")),
                  "/opt/flink/opt/fraud-streaming.jar")
              .withCommand(
                  "bash",
                  "-ec",
                  "/opt/flink/bin/jobmanager.sh start; /opt/flink/bin/taskmanager.sh start;"
                      + " /opt/flink/bin/flink run -d -Dstate.backend.type=rocksdb"
                      + " -c dev.fraud.stream.StreamJob /opt/flink/opt/fraud-streaming.jar"
                      + " --source-topic "
                      + Topics.PAYMENTS
                      + " --journal-topic "
                      + Topics.JOURNAL
                      + " --reject-topic "
                      + Topics.REJECTS
                      + "; tail -F /opt/flink/log/*.log")
              .waitingFor(
                  Wait.forLogMessage(".*Job has been submitted with JobID.*", 1)
                      .withStartupTimeout(Duration.ofSeconds(120)))) {
        try {
          flink.start();
        } catch (RuntimeException failure) {
          throw new AssertionError(flink.getLogs(), failure);
        }
        Properties consumer = new Properties();
        consumer.put("bootstrap.servers", kafka.getBootstrapServers());
        consumer.put("group.id", "verify");
        consumer.put("auto.offset.reset", "earliest");
        consumer.put("isolation.level", "read_committed");
        consumer.put(
            "key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        consumer.put(
            "value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        Features.SnapshotUpdate both = null;
        int rejects = 0;
        try (KafkaConsumer<byte[], byte[]> in = new KafkaConsumer<>(consumer)) {
          in.subscribe(List.of(Topics.JOURNAL, Topics.REJECTS));
          long until = System.nanoTime() + Duration.ofSeconds(180).toNanos();
          while (System.nanoTime() < until && (both == null || rejects == 0))
            for (var record : in.poll(Duration.ofMillis(500))) {
              if (record.topic().equals(Topics.REJECTS)) rejects++;
              else {
                var update = Features.SnapshotUpdate.parseFrom(record.value());
                if (update.getView() == Features.EntityView.ENTITY_VIEW_CUSTOMER
                    && update.getCustomer().getAttemptCount30D() == 2) both = update;
              }
            }
        }
        assertNotNull(both, flink.getLogs());
        assertEquals(1, rejects);
        assertEquals(1, both.getCustomer().getDeclinedCount30D());
        assertEquals(1, both.getCustomer().getRiskDeclinedCount30D());
        assertEquals(Features.Coverage.COVERAGE_COMPLETE, both.getCoverage().getThirtyDays());

        long rows = 0;
        long until = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (rows == 0 && System.nanoTime() < until) {
          try (RESTCatalog catalog = new RESTCatalog()) {
            catalog.initialize("rest", props);
            Table journal = catalog.loadTable(TableIdentifier.of("gold", "feat_customer_stream"));
            if (journal.currentSnapshot() != null)
              try (CloseableIterable<Record> records = IcebergGenerics.read(journal).build()) {
                for (Record record : records)
                  if (Long.valueOf(2).equals(record.getField("attempt_count_30d"))) rows++;
              }
          }
          if (rows == 0) Thread.sleep(2000);
        }
        assertTrue(rows > 0, flink.getLogs());
      }
    }
  }
}

package dev.fraud.stream;

import static dev.fraud.stream.Records.*;
import static org.junit.jupiter.api.Assertions.*;

import features.v3.Features;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import payments.v1.Events;

class KafkaPipelineTest {
  static final long BASE = 1_760_000_000_000_000L;

  static Events.PaymentEvent start(String eventId, long recordedAt) {
    var event =
        Events.PaymentEvent.newBuilder()
            .setSchemaVersion(3)
            .setEventId(eventId)
            .setIntegrationId("integration")
            .setPaymentId("payment")
            .setAggregateVersion(2)
            .setOccurredAt(Wire.timestamp(recordedAt))
            .setRecordedAt(Wire.timestamp(recordedAt));
    var started = event.getAttemptStartedBuilder().setAttemptId("attempt");
    started.getSignalsBuilder().setAttemptedAt(Wire.timestamp(recordedAt));
    started.getSignalsBuilder().getPaymentMethodBuilder().setFingerprint("method");
    started.getContextBuilder().getCustomerBuilder().setCustomerId("customer");
    started.getContextBuilder().getMerchantBuilder().setMerchantId("merchant");
    started.getContextBuilder().getSnapshotBuilder().getTotalBuilder().setMinorUnits(100);
    return event.build();
  }

  static Events.PaymentEvent decline(String eventId, long recordedAt) {
    var event =
        Events.PaymentEvent.newBuilder()
            .setSchemaVersion(3)
            .setEventId(eventId)
            .setIntegrationId("integration")
            .setPaymentId("payment")
            .setAggregateVersion(3)
            .setOccurredAt(Wire.timestamp(recordedAt))
            .setRecordedAt(Wire.timestamp(recordedAt));
    event
        .getAttemptDeclinedBuilder()
        .setAttemptId("attempt")
        .setSource(Events.DeclineSource.DECLINE_SOURCE_RISK);
    return event.build();
  }

  @Test
  void kafkaInputReachesBothTransactionalTopics() throws Exception {
    try (KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.1"))) {
      kafka
          .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
          .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");
      kafka.start();
      String brokers = kafka.getBootstrapServers();
      try (Admin admin = Admin.create(Map.of("bootstrap.servers", brokers))) {
        admin
            .createTopics(
                List.of(
                    new NewTopic(Topics.PAYMENTS, 1, (short) 1),
                    new NewTopic(Topics.JOURNAL, 1, (short) 1),
                    new NewTopic(Topics.REJECTS, 1, (short) 1)))
            .all()
            .get();
      }
      byte[] malformed = {(byte) 255};
      Properties producer = new Properties();
      producer.put("bootstrap.servers", brokers);
      producer.put("key.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
      producer.put("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
      try (KafkaProducer<byte[], byte[]> out = new KafkaProducer<>(producer)) {
        byte[] started = Wire.deterministic(start("start", BASE));
        out.send(new ProducerRecord<>(Topics.PAYMENTS, started)).get();
        out.send(new ProducerRecord<>(Topics.PAYMENTS, started)).get();
        out.send(new ProducerRecord<>(Topics.PAYMENTS, malformed)).get();
        out.send(
                new ProducerRecord<>(
                    Topics.PAYMENTS, Wire.deterministic(decline("decline", BASE + Wire.MINUTE))))
            .get();
      }
      var env = StreamExecutionEnvironment.getExecutionEnvironment();
      env.setParallelism(1);
      env.enableCheckpointing(500);
      var source =
          KafkaSource.<Event>builder()
              .setBootstrapServers(brokers)
              .setGroupId("test")
              .setTopics(Topics.PAYMENTS)
              .setDeserializer(new Sources.KafkaEvents())
              .setStartingOffsets(OffsetsInitializer.earliest())
              .setBounded(OffsetsInitializer.latest())
              .build();
      var branches =
          StreamJob.pipeline(
              env.fromSource(
                  source,
                  Sources.clock(
                      StreamJob.CATCH_UP,
                      StreamJob.LIVE,
                      StreamJob.IDLE,
                      StreamJob.QUIET,
                      Math.floorDiv(BASE - 31 * Wire.DAY, 1000),
                      StreamJob.STEP),
                  "events",
                  Types.POJO(Event.class)),
              "test",
              BASE - 31 * Wire.DAY,
              1000);
      branches
          .snapshots()
          .sinkTo(
              StreamJob.sink(
                  brokers, "test-features-", new StreamJob.JournalRecords("test", Topics.JOURNAL)));
      branches
          .rejects()
          .sinkTo(
              StreamJob.sink(
                  brokers, "test-rejects-", new StreamJob.RejectRecords(Topics.REJECTS)));
      env.execute("kafka-pipeline");

      List<Features.SnapshotUpdate> journal = new ArrayList<>();
      List<ConsumerRecord<byte[], byte[]>> rejects = new ArrayList<>();
      Properties consumer = new Properties();
      consumer.put("bootstrap.servers", brokers);
      consumer.put("group.id", "verify");
      consumer.put("auto.offset.reset", "earliest");
      consumer.put("isolation.level", "read_committed");
      consumer.put(
          "key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
      consumer.put(
          "value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
      try (KafkaConsumer<byte[], byte[]> in = new KafkaConsumer<>(consumer)) {
        in.subscribe(List.of(Topics.JOURNAL, Topics.REJECTS));
        long until = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < until && (journal.isEmpty() || rejects.isEmpty()))
          for (var record : in.poll(Duration.ofMillis(200)))
            if (record.topic().equals(Topics.JOURNAL))
              journal.add(Features.SnapshotUpdate.parseFrom(record.value()));
            else rejects.add(record);
      }
      assertEquals(1, rejects.size());
      assertNull(rejects.get(0).key());
      assertArrayEquals(malformed, rejects.get(0).value());
      Features.SnapshotUpdate declined =
          journal.stream()
              .filter(update -> update.getView() == Features.EntityView.ENTITY_VIEW_CUSTOMER)
              .filter(update -> update.getCustomer().getDeclinedCount30D() == 1)
              .findFirst()
              .orElseThrow();
      assertEquals(Contract.ID, declined.getDefinition().getVersion());
      assertEquals(Contract.SHA256, declined.getDefinition().getSha256());
      assertEquals(1, declined.getCustomer().getAttemptCount30D());
      assertEquals(1, declined.getCustomer().getRiskDeclinedCount30D());
      assertEquals(1.0, declined.getCustomer().getDeclineRate30D());
      assertEquals(BASE + Wire.MINUTE + 1, Wire.micros(declined.getAnchor()));
    }
  }
}

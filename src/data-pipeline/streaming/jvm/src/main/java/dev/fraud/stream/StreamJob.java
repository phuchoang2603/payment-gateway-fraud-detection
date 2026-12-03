package dev.fraud.stream;

import static dev.fraud.stream.Records.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.OutputTag;
import org.apache.flink.util.ParameterTool;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.kafka.clients.producer.ProducerRecord;

public final class StreamJob {
  public static final OutputTag<Reject> REJECTS =
      new OutputTag<>("rejects", Types.POJO(Reject.class));
  public static final OutputTag<Notice> NOTICES =
      new OutputTag<>("notices", Types.POJO(Notice.class));
  static final long CATCH_UP = 2 * 24 * 3600 * 1000L,
      LIVE = 5000,
      IDLE = 30000,
      QUIET = 600000,
      STEP = 3600 * 1000L;

  private StreamJob() {}

  public record Branches(
      DataStream<Snapshot> snapshots, DataStream<Reject> rejects, DataStream<Notice> notices) {}

  public static Branches pipeline(DataStream<Event> events, long historyStart, int maxEntries) {
    DataStream<Reject> invalid =
        events
            .filter(event -> event.reject != null)
            .map(event -> event.reject)
            .returns(Types.POJO(Reject.class))
            .name("Invalid events");
    var deduplicated =
        events
            .filter(event -> event.reject == null)
            .keyBy(event -> event.eventId)
            .process(new Deduplicate())
            .uid("event-deduplication")
            .name("Deduplicate events");
    var attempts =
        deduplicated
            .keyBy(Event::attemptKey)
            .process(new Attempts())
            .uid("attempts")
            .name("Join outcomes to attempts");
    var customers =
        attempts
            .keyBy(contribution -> Wire.compound(contribution.integration, contribution.customer))
            .process(new Aggregate("customer", historyStart, maxEntries))
            .uid("customer-aggregation")
            .name("Aggregate customer windows");
    var methods =
        attempts
            .keyBy(contribution -> Wire.compound(contribution.integration, contribution.method))
            .process(new Aggregate("method", historyStart, maxEntries))
            .uid("method-aggregation")
            .name("Aggregate method windows");
    return new Branches(
        customers.union(methods),
        invalid.union(deduplicated.getSideOutput(REJECTS), attempts.getSideOutput(REJECTS)),
        attempts.getSideOutput(NOTICES));
  }

  public static class JournalRecords implements KafkaRecordSerializationSchema<Snapshot> {
    private final String run, topic;

    public JournalRecords(String run, String topic) {
      this.run = run;
      this.topic = topic;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(
        Snapshot snapshot, KafkaSinkContext context, Long timestamp) {
      return new ProducerRecord<>(
          topic, Wire.key(snapshot), Wire.deterministic(Wire.update(snapshot, run)));
    }
  }

  public static class RejectRecords implements KafkaRecordSerializationSchema<Reject> {
    private final String topic;

    public RejectRecords(String topic) {
      this.topic = topic;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(
        Reject reject, KafkaSinkContext context, Long timestamp) {
      Output output = Wire.reject(reject);
      ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(topic, output.key, output.value);
      for (int i = 0; i < output.headerNames.length; i++)
        record.headers().add(output.headerNames[i], output.headerValues[i]);
      return record;
    }
  }

  static <T> KafkaSink<T> sink(
      String brokers, String transaction, KafkaRecordSerializationSchema<T> serializer) {
    return KafkaSink.<T>builder()
        .setBootstrapServers(brokers)
        .setRecordSerializer(serializer)
        .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .setTransactionalIdPrefix(transaction)
        .setProperty("transaction.timeout.ms", "900000")
        .setProperty("compression.type", "zstd")
        .build();
  }

  public static void main(String[] args) throws Exception {
    ParameterTool params = ParameterTool.fromArgs(args);
    Map<String, String> env = System.getenv();
    String run = params.getRequired("run-id"), brokers = required(env, "KAFKA_BROKERS");
    String source = params.getRequired("source-topic");
    String journal = params.getRequired("journal-topic");
    String rejectTopic = params.getRequired("reject-topic");
    long historyStart = day(params.getRequired("history-start"));
    String snapshot = params.get("history-snapshot", "");
    Map<Integer, Long> offsets = new HashMap<>();
    String rawOffsets = params.get("kafka-start-offsets", "");
    if (!rawOffsets.isEmpty())
      new ObjectMapper()
          .readTree(rawOffsets)
          .properties()
          .forEach(item -> offsets.put(Integer.parseInt(item.getKey()), item.getValue().asLong()));

    Map<String, String> props = Journal.catalog(env);
    CatalogLoader catalog = Journal.loader(props);
    Journal.ensure(catalog.loadCatalog());
    var execution = StreamExecutionEnvironment.getExecutionEnvironment();
    execution.enableCheckpointing(10000);
    var history =
        snapshot.isEmpty()
            ? null
            : Sources.history(
                Journal.table(catalog, "silver", "payment_events"),
                Long.parseLong(snapshot),
                historyStart);
    DataStream<Event> events =
        execution
            .fromSource(
                Sources.source(
                    history, Sources.live(brokers, source, "fraud-features-" + run, offsets)),
                Sources.clock(CATCH_UP, LIVE, IDLE, QUIET, Math.floorDiv(historyStart, 1000), STEP),
                "Payment events",
                Types.POJO(Event.class))
            .uid("payment-events");
    Branches branches =
        pipeline(
            events,
            historyStart,
            Integer.parseInt(env.getOrDefault("MAX_ENTITY_ENTRIES", "50000")));
    branches
        .snapshots()
        .sinkTo(sink(brokers, "fraud-features-" + run + "-", new JournalRecords(run, journal)))
        .uid("kafka-journal")
        .name("Kafka feature journal");
    for (String view : Journal.TABLES.keySet())
      FlinkSink.forRowData(
              branches
                  .snapshots()
                  .filter(value -> value.view.equals(view))
                  .map(new Journal.Rows(run))
                  .returns(TypeInformation.of(RowData.class)))
          .tableLoader(Journal.table(catalog, "gold", Journal.TABLES.get(view)))
          .uidPrefix("iceberg-journal-" + view)
          .append();
    branches
        .rejects()
        .sinkTo(sink(brokers, "fraud-rejects-" + run + "-", new RejectRecords(rejectTopic)))
        .uid("feature-rejects")
        .name("Feature rejects");
    execution.execute("fraud-features-" + run);
  }

  static long day(String value) {
    return java.time.LocalDate.parse(value).atStartOfDay(java.time.ZoneOffset.UTC).toEpochSecond()
        * Wire.SECOND;
  }

  static long micros(String value) {
    Instant instant = Instant.parse(value);
    return instant.getEpochSecond() * Wire.SECOND + instant.getNano() / 1000;
  }

  private static String required(Map<String, String> env, String name) {
    String value = env.get(name);
    if (value == null || value.isEmpty()) throw new IllegalArgumentException("missing " + name);
    return value;
  }
}

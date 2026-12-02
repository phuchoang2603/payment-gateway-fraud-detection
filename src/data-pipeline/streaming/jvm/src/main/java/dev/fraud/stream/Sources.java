package dev.fraud.stream;

import static dev.fraud.stream.Records.*;

import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.connector.base.source.hybrid.HybridSource;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.source.IcebergSource;
import org.apache.iceberg.flink.source.reader.RowDataConverter;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import payments.v1.Events;

public final class Sources {
  public static final String TOPIC = "payments.events.v1";

  private Sources() {}

  public static class KafkaEvents implements KafkaRecordDeserializationSchema<Event> {
    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Event> out) {
      Reject origin = new Reject();
      origin.raw = record.value();
      origin.topic = record.topic();
      origin.partition = record.partition();
      origin.offset = record.offset();
      origin.timestamp = record.timestamp();
      Event event;
      try {
        event = Wire.event(Events.PaymentEvent.parseFrom(record.value()));
      } catch (com.google.protobuf.InvalidProtocolBufferException e) {
        out.collect(rejected("undecodable", "payment event is not decodable protobuf", origin));
        return;
      } catch (IllegalArgumentException e) {
        out.collect(rejected("invalid_event", e.getMessage(), origin));
        return;
      }
      if (event == null) return;
      event.origin = origin;
      out.collect(event);
    }

    private static Event rejected(String kind, String message, Reject origin) {
      Event event = new Event();
      event.reject = Wire.rejection(kind, message, null, origin);
      return event;
    }

    @Override
    public TypeInformation<Event> getProducedType() {
      return Types.POJO(Event.class);
    }
  }

  public static class SilverEvents implements RowDataConverter<Event> {
    private final Map<String, int[][]> paths = new java.util.HashMap<>();

    SilverEvents(Schema schema, String... names) {
      for (String name : names) paths.put(name, path(schema, name));
    }

    private static int[][] path(Schema schema, String name) {
      String[] parts = name.split("\\.");
      int[][] steps = new int[parts.length][];
      List<NestedField> fields = schema.columns();
      for (int depth = 0; depth < parts.length; depth++) {
        int position = -1;
        for (int i = 0; i < fields.size(); i++)
          if (fields.get(i).name().equals(parts[depth])) position = i;
        if (position < 0) throw new IllegalArgumentException("silver column missing: " + name);
        Type type = fields.get(position).type();
        fields = type.isStructType() ? type.asStructType().fields() : List.of();
        steps[depth] = new int[] {position, fields.size()};
      }
      return steps;
    }

    private Object read(RowData row, String name) {
      int[][] path = paths.get(name);
      RowData current = row;
      for (int i = 0; i < path.length - 1; i++) {
        if (current.isNullAt(path[i][0])) return null;
        current = current.getRow(path[i][0], path[i][1]);
      }
      int last = path[path.length - 1][0];
      if (current.isNullAt(last)) return null;
      return switch (name) {
        case "recorded_at", "occurred_at", "attempt_started.signals.attempted_at" ->
            current.getTimestamp(last, 6).getMillisecond() * 1000
                + current.getTimestamp(last, 6).getNanoOfMillisecond() / 1000;
        case "attempt_started.context.snapshot.total.minor_units" -> current.getLong(last);
        default -> current.getString(last).toString();
      };
    }

    @Override
    public Event apply(RowData row) {
      Event event = new Event();
      event.eventId = (String) read(row, "event_id");
      event.integration = (String) read(row, "integration_id");
      event.payment = (String) read(row, "payment_id");
      event.availableAt = (Long) read(row, "recorded_at");
      switch ((String) read(row, "payload_case")) {
        case "attempt_started" -> {
          event.kind = Kind.START;
          event.attempt = (String) read(row, "attempt_started.attempt_id");
          event.customer = (String) read(row, "attempt_started.context.customer.customer_id");
          event.merchant = (String) read(row, "attempt_started.context.merchant.merchant_id");
          event.method = (String) read(row, "attempt_started.signals.payment_method.fingerprint");
          event.device = (String) read(row, "attempt_started.signals.device_fingerprint");
          Long amount = (Long) read(row, "attempt_started.context.snapshot.total.minor_units");
          event.amount = amount == null ? -1 : amount;
          Long attempted = (Long) read(row, "attempt_started.signals.attempted_at");
          event.attemptTime = attempted != null ? attempted : (Long) read(row, "occurred_at");
        }
        case "attempt_declined" -> {
          event.kind = Kind.DECLINE;
          event.attempt = (String) read(row, "attempt_declined.attempt_id");
          event.risk = "DECLINE_SOURCE_RISK".equals(read(row, "attempt_declined.source"));
        }
        case "payment_succeeded" -> {
          event.kind = Kind.SUCCESS;
          event.attempt = (String) read(row, "payment_succeeded.attempt_id");
        }
        default -> throw new IllegalStateException("unexpected payload case");
      }
      return Wire.valid(event);
    }

    @Override
    public TypeInformation<Event> getProducedType() {
      return Types.POJO(Event.class);
    }
  }

  static final String[] SILVER = {
    "event_id",
    "integration_id",
    "payment_id",
    "recorded_at",
    "occurred_at",
    "payload_case",
    "attempt_started.attempt_id",
    "attempt_started.context.customer.customer_id",
    "attempt_started.context.merchant.merchant_id",
    "attempt_started.signals.payment_method.fingerprint",
    "attempt_started.signals.device_fingerprint",
    "attempt_started.signals.attempted_at",
    "attempt_started.context.snapshot.total.minor_units",
    "attempt_declined.attempt_id",
    "attempt_declined.source",
    "payment_succeeded.attempt_id"
  };

  public static Source<Event, ?, ?> history(TableLoader table, long snapshot, long start) {
    table.open();
    Schema schema;
    try (TableLoader loader = table) {
      schema =
          loader
              .loadTable()
              .schema()
              .select(
                  "event_id",
                  "integration_id",
                  "payment_id",
                  "recorded_at",
                  "occurred_at",
                  "payload_case",
                  "attempt_started",
                  "attempt_declined",
                  "payment_succeeded");
    } catch (java.io.IOException e) {
      throw new IllegalStateException(e);
    }
    return IcebergSource.forOutputType(new SilverEvents(schema, SILVER))
        .tableLoader(table.clone())
        .useSnapshotId(snapshot)
        .project(schema)
        .filters(
            List.of(
                Expressions.in(
                    "payload_case", "attempt_started", "attempt_declined", "payment_succeeded"),
                Expressions.greaterThanOrEqual("recorded_at", start)))
        .streaming(false)
        .build();
  }

  public static KafkaSource<Event> live(String brokers, String group, Map<Integer, Long> offsets) {
    var start =
        offsets.isEmpty()
            ? OffsetsInitializer.earliest()
            : OffsetsInitializer.offsets(
                offsets.entrySet().stream()
                    .collect(
                        java.util.stream.Collectors.toMap(
                            entry -> new TopicPartition(TOPIC, entry.getKey()),
                            Map.Entry::getValue)));
    return KafkaSource.<Event>builder()
        .setBootstrapServers(brokers)
        .setGroupId(group)
        .setTopics(TOPIC)
        .setDeserializer(new KafkaEvents())
        .setStartingOffsets(start)
        .setProperty("isolation.level", "read_committed")
        .build();
  }

  public static Source<Event, ?, ?> source(Source<Event, ?, ?> history, KafkaSource<Event> live) {
    return history == null ? live : HybridSource.builder(history).addSource(live).build();
  }

  public static WatermarkStrategy<Event> clock(
      long catchUp, long live, long idle, long quiet, long historyStart, long step) {
    return WatermarkStrategy.<Event>forGenerator(
            context ->
                new Clock(
                    catchUp, live, idle, quiet, historyStart, step, System::currentTimeMillis))
        .withTimestampAssigner((event, previous) -> Math.floorDiv(event.availableAt, 1000));
  }

  static final class Clock implements WatermarkGenerator<Event> {
    private final long catchUp, live, idle, quiet, historyStart, step;
    private final java.util.function.LongSupplier wall;
    private long latest = Long.MIN_VALUE, seenAt, current = Long.MIN_VALUE;

    Clock(
        long catchUp,
        long live,
        long idle,
        long quiet,
        long historyStart,
        long step,
        java.util.function.LongSupplier wall) {
      this.catchUp = catchUp;
      this.live = live;
      this.idle = idle;
      this.quiet = quiet;
      this.historyStart = historyStart;
      this.step = step;
      this.wall = wall;
      seenAt = wall.getAsLong();
    }

    @Override
    public void onEvent(Event event, long timestamp, WatermarkOutput output) {
      seenAt = wall.getAsLong();
      if (event.reject == null && event.origin != null) latest = Math.max(latest, timestamp);
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
      long now = wall.getAsLong();
      boolean caughtUp = latest != Long.MIN_VALUE && latest >= now - catchUp;
      long target =
          latest == Long.MIN_VALUE ? Long.MIN_VALUE : latest - (caughtUp ? live : catchUp);
      if (now - seenAt >= (caughtUp ? idle : quiet)) target = Math.max(target, now - idle - live);
      if (target == Long.MIN_VALUE) return;
      if (current == Long.MIN_VALUE) current = historyStart - 1;
      current = Math.max(current, Math.min(target, current + step));
      output.emitWatermark(new Watermark(current));
    }
  }
}

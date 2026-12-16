package dev.fraud.stream;

import static dev.fraud.stream.Records.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class ConformanceTest {
  static final ObjectMapper JSON = new ObjectMapper();

  public static class Collected {
    public String kind, detail;
    public Snapshot snapshot;

    public Collected() {}
  }

  static JsonNode examples() throws Exception {
    return JSON.readTree(
        Files.readAllBytes(
            Path.of(System.getProperty("repo.root"))
                .resolve("contracts/features/fraud-snapshot-v3.examples.json")));
  }

  static Stream<String> cases() throws Exception {
    List<String> names = new ArrayList<>();
    examples().get("cases").forEach(item -> names.add(item.get("name").asText()));
    return names.stream();
  }

  @ParameterizedTest
  @MethodSource("cases")
  void example(String name) throws Exception {
    JsonNode examples = examples(), example = null;
    for (JsonNode item : examples.get("cases"))
      if (item.get("name").asText().equals(name)) example = item;
    JsonNode defaults = examples.get("defaults");
    long historyStart =
        StreamJob.micros(
            (example.has("history_start") ? example : defaults).get("history_start").asText());
    List<Event> events = new ArrayList<>();
    for (JsonNode raw : example.get("events")) {
      ObjectNode node =
          ((ObjectNode) examples.get("templates").get(raw.get("kind").asText())).deepCopy();
      node.setAll((ObjectNode) raw);
      events.add(event(node, defaults));
    }
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    DataStream<Event> input =
        env.fromData(Types.POJO(Event.class), events.toArray(Event[]::new))
            .assignTimestampsAndWatermarks(
                Sources.clock(
                    StreamJob.CATCH_UP,
                    StreamJob.LIVE,
                    StreamJob.IDLE,
                    StreamJob.QUIET,
                    Math.floorDiv(historyStart, 1000),
                    StreamJob.STEP));
    var branches = StreamJob.pipeline(input, "test", historyStart, 1000);
    List<Collected> collected =
        branches
            .snapshots()
            .map(
                snapshot -> {
                  Collected item = new Collected();
                  item.kind = "snapshot";
                  item.snapshot = snapshot;
                  return item;
                })
            .returns(Types.POJO(Collected.class))
            .union(
                branches
                    .rejects()
                    .map(
                        reject -> {
                          Collected item = new Collected();
                          item.kind = "rejected_" + reject.kind;
                          return item;
                        })
                    .returns(Types.POJO(Collected.class)),
                branches
                    .notices()
                    .map(
                        notice -> {
                          Collected item = new Collected();
                          item.kind = notice.kind;
                          return item;
                        })
                    .returns(Types.POJO(Collected.class)))
            .executeAndCollect(100000);
    for (JsonNode expect : example.get("expect")) check(expect, defaults, collected);
    if (example.has("counters"))
      example
          .get("counters")
          .properties()
          .forEach(
              counter ->
                  assertEquals(
                      counter.getValue().asLong(),
                      collected.stream().filter(item -> item.kind.equals(counter.getKey())).count(),
                      counter.getKey()));
  }

  static Event event(JsonNode node, JsonNode defaults) {
    Event event = new Event();
    event.eventId = node.get("event_id").asText();
    event.integration =
        (node.has("integration_id") ? node : defaults).get("integration_id").asText();
    event.payment = "payment-" + node.get("attempt_id").asText();
    event.attempt = node.get("attempt_id").asText();
    event.availableAt = StreamJob.micros(node.get("available_at").asText());
    switch (node.get("kind").asText()) {
      case "start" -> {
        event.kind = Kind.START;
        event.customer = node.get("customer_id").asText();
        event.method = node.get("method").asText();
        event.merchant = node.get("merchant_id").asText();
        event.device = node.get("device").isNull() ? null : node.get("device").asText();
        event.amount = node.get("amount_minor").asLong();
        event.attemptTime =
            node.has("attempt_time")
                ? StreamJob.micros(node.get("attempt_time").asText())
                : event.availableAt;
      }
      case "decline" -> {
        event.kind = Kind.DECLINE;
        event.risk = node.get("source").asText().equals("risk");
      }
      case "success" -> event.kind = Kind.SUCCESS;
      default -> throw new IllegalArgumentException(node.toString());
    }
    return event;
  }

  static void check(JsonNode expect, JsonNode defaults, List<Collected> collected) {
    String view = expect.get("view").asText(), entity = expect.get("entity").asText();
    String integration =
        (expect.has("integration_id") ? expect : defaults).get("integration_id").asText();
    long at = StreamJob.micros(expect.get("at").asText());
    Snapshot latest = null;
    for (Collected item : collected) {
      Snapshot snapshot = item.snapshot;
      if (snapshot == null
          || !snapshot.view.equals(view)
          || !snapshot.entity.equals(entity)
          || !snapshot.integration.equals(integration)
          || snapshot.anchor > at) continue;
      if (latest == null || snapshot.anchor > latest.anchor) latest = snapshot;
    }
    String where = expect.toString();
    if (expect.has("snapshot") && expect.get("snapshot").isNull()) {
      assertNull(latest, where);
      return;
    }
    assertNotNull(latest, where);
    Snapshot found = latest;
    if (expect.has("coverage"))
      expect
          .get("coverage")
          .properties()
          .forEach(
              window ->
                  assertEquals(
                      window.getValue().asText(),
                      found.coverage[Arrays.asList(Contract.WINDOW_NAMES).indexOf(window.getKey())],
                      where + " coverage " + window.getKey()));
    if (expect.has("values"))
      expect
          .get("values")
          .properties()
          .forEach(
              value -> {
                int index = -1;
                var fields = Wire.fields(view);
                for (int i = 0; i < fields.size(); i++)
                  if (fields.get(i).getName().equals(value.getKey())) index = i;
                assertTrue(index >= 0, value.getKey());
                Double actual = found.values[index];
                if (value.getValue().isNull()) assertNull(actual, where + " " + value.getKey());
                else
                  assertEquals(
                      value.getValue().asDouble(), actual, 1e-9, where + " " + value.getKey());
              });
  }
}

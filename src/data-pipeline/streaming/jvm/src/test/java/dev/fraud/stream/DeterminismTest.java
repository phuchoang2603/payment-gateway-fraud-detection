package dev.fraud.stream;

import static dev.fraud.stream.Records.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

class DeterminismTest {
  static final long START = 1_756_684_800_000_000L;

  static List<Event> history() {
    Random random = new Random(7);
    List<Event> events = new ArrayList<>();
    for (int i = 0; i < 120; i++) {
      long at = START + random.nextInt(20 * 24 * 60) * Wire.MINUTE;
      Event start = new Event();
      start.kind = Kind.START;
      start.eventId = "s" + i;
      start.integration = "i";
      start.payment = "p" + i;
      start.attempt = "a" + i;
      start.customer = "c" + random.nextInt(5);
      start.method = "m" + random.nextInt(4);
      start.merchant = "x" + random.nextInt(3);
      start.device = random.nextBoolean() ? "d" + random.nextInt(3) : null;
      start.amount = 100 + random.nextInt(900);
      start.availableAt = at;
      start.attemptTime = at - random.nextInt(30) * Wire.MINUTE;
      events.add(start);
      if (random.nextInt(3) > 0) {
        Event outcome = new Event();
        outcome.kind = random.nextBoolean() ? Kind.DECLINE : Kind.SUCCESS;
        outcome.risk = random.nextBoolean();
        outcome.eventId = "o" + i;
        outcome.integration = "i";
        outcome.payment = "p" + i;
        outcome.attempt = "a" + i;
        outcome.availableAt = at + (1 + random.nextInt(120)) * Wire.MINUTE;
        events.add(outcome);
      }
    }
    return events;
  }

  static List<String> run(List<Event> events) throws Exception {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    env.getConfig().setAutoWatermarkInterval(1);
    var input =
        env.fromData(Types.POJO(Event.class), events.toArray(Event[]::new))
            .map(
                event -> {
                  Thread.sleep(2);
                  return event;
                })
            .returns(Types.POJO(Event.class))
            .assignTimestampsAndWatermarks(
                Sources.clock(
                    StreamJob.CATCH_UP,
                    StreamJob.LIVE,
                    StreamJob.IDLE,
                    StreamJob.QUIET,
                    Math.floorDiv(START - 31 * Wire.DAY, 1000),
                    StreamJob.STEP));
    List<String> rows = new ArrayList<>();
    for (Snapshot snapshot :
        StreamJob.pipeline(input, "test", START - 31 * Wire.DAY, 1000)
            .snapshots()
            .executeAndCollect(100000))
      rows.add(
          String.join(
              "|",
              snapshot.view,
              snapshot.entity,
              Long.toString(snapshot.anchor),
              Long.toString(snapshot.revision),
              String.join(",", snapshot.coverage),
              java.util.Arrays.toString(snapshot.values)));
    Collections.sort(rows);
    return rows;
  }

  @Test
  void recordedHistoryGivesTheSameSnapshotsInAnyReadOrder() throws Exception {
    List<Event> ordered = history();
    ordered.sort(Comparator.comparingLong(event -> event.availableAt));
    List<Event> shuffled = new ArrayList<>(ordered);
    Collections.shuffle(shuffled, new Random(11));
    assertEquals(run(ordered), run(shuffled));
  }
}

package dev.fraud.stream;

import static dev.fraud.stream.Records.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.junit.jupiter.api.Test;

class ClockTest {
  static final long DAY = 24 * 3600 * 1000L, IDLE = 30_000, LIVE = 5_000, QUIET = 600_000;
  static final long NOW = 1_800_000_000_000L;

  static class Collected implements WatermarkOutput {
    final List<Long> marks = new ArrayList<>();

    @Override
    public void emitWatermark(Watermark watermark) {
      marks.add(watermark.getTimestamp());
    }

    @Override
    public void markIdle() {}

    @Override
    public void markActive() {}
  }

  static Event live() {
    Event event = new Event();
    event.origin = new Reject();
    return event;
  }

  static Sources.Clock clock(AtomicLong wall) {
    return new Sources.Clock(2 * DAY, LIVE, IDLE, QUIET, 0, Long.MAX_VALUE / 4, wall::get);
  }

  @Test
  void liveInputAdvancesWithWallClockOnceIdle() {
    AtomicLong wall = new AtomicLong(NOW);
    var clock = clock(wall);
    var out = new Collected();
    clock.onEvent(live(), NOW - 1000, out);
    clock.onPeriodicEmit(out);
    assertEquals(NOW - 1000 - LIVE, out.marks.get(0));
    wall.addAndGet(IDLE);
    clock.onPeriodicEmit(out);
    assertEquals(NOW + IDLE - IDLE - LIVE, out.marks.get(1));
  }

  @Test
  void historyHoldsTheClockUntilItsReadGoesQuiet() {
    AtomicLong wall = new AtomicLong(NOW);
    var clock = clock(wall);
    var out = new Collected();
    clock.onEvent(new Event(), NOW - 40 * DAY, out);
    wall.addAndGet(QUIET - 1);
    clock.onPeriodicEmit(out);
    assertTrue(out.marks.isEmpty());
    wall.addAndGet(1);
    clock.onPeriodicEmit(out);
    assertEquals(List.of(wall.get() - IDLE - LIVE), out.marks);
  }

  @Test
  void anOldLiveBacklogLagsByTheCatchUpBound() {
    AtomicLong wall = new AtomicLong(NOW);
    var clock = clock(wall);
    var out = new Collected();
    clock.onEvent(live(), NOW - 5 * DAY, out);
    clock.onPeriodicEmit(out);
    assertEquals(List.of(NOW - 5 * DAY - 2 * DAY), out.marks);
  }

  @Test
  void restartWithoutInputReachesTheWallClockAfterAQuietPeriod() {
    AtomicLong wall = new AtomicLong(NOW);
    var clock = clock(wall);
    var out = new Collected();
    clock.onPeriodicEmit(out);
    assertTrue(out.marks.isEmpty());
    wall.addAndGet(QUIET);
    clock.onPeriodicEmit(out);
    assertEquals(List.of(NOW + QUIET - IDLE - LIVE), out.marks);
  }

  @Test
  void releasedHistoryStepsFromItsStartTowardTheTarget() {
    AtomicLong wall = new AtomicLong(NOW);
    long start = NOW - 30 * DAY, step = 6 * 3600 * 1000L;
    var clock = new Sources.Clock(2 * DAY, LIVE, IDLE, QUIET, start, step, wall::get);
    var out = new Collected();
    clock.onEvent(new Event(), start + DAY, out);
    wall.addAndGet(QUIET);
    clock.onPeriodicEmit(out);
    clock.onPeriodicEmit(out);
    assertEquals(List.of(start - 1 + step, start - 1 + 2 * step), out.marks);
  }
}

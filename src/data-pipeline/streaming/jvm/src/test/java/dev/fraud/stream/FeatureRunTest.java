package dev.fraud.stream;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import org.junit.jupiter.api.Test;

class FeatureRunTest {
  @Test
  void readsTheRunTheBackfillHandedOver() throws Exception {
    var run =
        FeatureRun.fromEnv(
            Map.of(
                "FEATURE_RUN_ID", "feature-backfill-x",
                "FEATURE_HISTORY_START", "2026-07-31",
                "FEATURE_HISTORY_SNAPSHOT", "42",
                "FEATURE_KAFKA_START_OFFSETS", "{\"0\": 43, \"2\": 8}"));
    assertEquals("feature-backfill-x", run.id());
    assertEquals("2026-07-31", run.historyStart());
    assertEquals("42", run.snapshot());
    assertEquals(Map.of(0, 43L, 2, 8L), run.offsets());
  }

  @Test
  void refusesToStartWithoutARun() {
    var failure = assertThrows(IllegalStateException.class, () -> FeatureRun.fromEnv(Map.of()));
    assertTrue(failure.getMessage().contains("run feature-backfill"));
  }
}

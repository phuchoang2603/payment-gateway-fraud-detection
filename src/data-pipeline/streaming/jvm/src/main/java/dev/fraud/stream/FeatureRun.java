package dev.fraud.stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.HashMap;
import java.util.Map;

/** The feature-backfill run the job rebuilds from, as the run ConfigMap hands it over in env. */
public record FeatureRun(
    String id, String historyStart, String snapshot, Map<Integer, Long> offsets) {

  public static FeatureRun fromEnv(Map<String, String> env) throws Exception {
    String id = env.getOrDefault("FEATURE_RUN_ID", "");
    String start = env.getOrDefault("FEATURE_HISTORY_START", "");
    if (id.isEmpty() || start.isEmpty())
      throw new IllegalStateException("no feature run configured; run feature-backfill");
    Map<Integer, Long> offsets = new HashMap<>();
    String raw = env.getOrDefault("FEATURE_KAFKA_START_OFFSETS", "");
    if (!raw.isEmpty())
      new ObjectMapper()
          .readTree(raw)
          .properties()
          .forEach(item -> offsets.put(Integer.parseInt(item.getKey()), item.getValue().asLong()));
    return new FeatureRun(id, start, env.getOrDefault("FEATURE_HISTORY_SNAPSHOT", ""), offsets);
  }
}

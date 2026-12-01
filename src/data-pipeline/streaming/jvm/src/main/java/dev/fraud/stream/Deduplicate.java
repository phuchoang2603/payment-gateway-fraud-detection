package dev.fraud.stream;

import static dev.fraud.stream.Records.*;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public final class Deduplicate extends KeyedProcessFunction<String, Event, Event> {
  private transient ValueState<String> digests;
  private transient Counter duplicates, conflicts;

  @Override
  public void open(OpenContext context) {
    digests =
        getRuntimeContext().getState(new ValueStateDescriptor<>("event-digest", Types.STRING));
    duplicates = getRuntimeContext().getMetricGroup().counter("duplicates_dropped");
    conflicts =
        getRuntimeContext()
            .getMetricGroup()
            .addGroup("class", "conflicting_duplicate")
            .counter("rejected");
  }

  @Override
  public void processElement(Event event, Context context, Collector<Event> out) throws Exception {
    String digest = event.digest(), prior = digests.value();
    Reject origin = event.origin;
    event.origin = null;
    if (prior == null) {
      digests.update(digest);
      context
          .timerService()
          .registerEventTimeTimer(
              Math.floorDiv(event.availableAt + Wire.HORIZON + Wire.HOUR, 1000));
      out.collect(event);
    } else if (prior.equals(digest)) duplicates.inc();
    else {
      conflicts.inc();
      context.output(
          StreamJob.REJECTS,
          Wire.rejection(
              "conflicting_duplicate",
              "conflicting event identity and content",
              event.eventId,
              origin));
    }
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext context, Collector<Event> out) {
    digests.clear();
  }
}

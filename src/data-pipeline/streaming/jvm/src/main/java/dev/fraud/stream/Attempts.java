package dev.fraud.stream;

import static dev.fraud.stream.Records.*;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Attempts extends KeyedProcessFunction<String, Event, Contribution> {
  private static final Logger LOG = LoggerFactory.getLogger(Attempts.class);
  static final Comparator<Event> ORDER =
      Comparator.<Event>comparingLong(event -> event.availableAt)
          .thenComparing(event -> event.eventId);
  private transient ListState<Event> pending;
  private transient ValueState<Contribution> start;
  private transient ValueState<Boolean> decided;
  private transient Counter tooLate, unmatched, conflicts;

  @Override
  public void open(OpenContext context) {
    pending =
        getRuntimeContext()
            .getListState(new ListStateDescriptor<>("pending", Types.POJO(Event.class)));
    start =
        getRuntimeContext()
            .getState(new ValueStateDescriptor<>("start", Types.POJO(Contribution.class)));
    decided = getRuntimeContext().getState(new ValueStateDescriptor<>("decided", Types.BOOLEAN));
    var metrics = getRuntimeContext().getMetricGroup();
    tooLate = metrics.counter("too_late");
    unmatched = metrics.counter("unmatched_outcome");
    conflicts = metrics.addGroup("class", "conflicting_duplicate").counter("rejected");
  }

  @Override
  public void processElement(Event event, Context context, Collector<Contribution> out)
      throws Exception {
    pending.add(event);
    context.timerService().registerEventTimeTimer(Math.floorDiv(event.availableAt, 1000));
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext context, Collector<Contribution> out)
      throws Exception {
    List<Event> ready = new ArrayList<>(), later = new ArrayList<>();
    for (Event event : pending.get())
      (Math.floorDiv(event.availableAt, 1000) <= timestamp ? ready : later).add(event);
    if (ready.isEmpty()) {
      Contribution prior = start.value();
      if (prior != null && timestamp >= expiry(prior)) {
        start.clear();
        decided.clear();
      }
      return;
    }
    pending.update(later);
    ready.sort(ORDER);
    for (Event event : ready) apply(event, context, out);
  }

  private void apply(Event event, OnTimerContext context, Collector<Contribution> out)
      throws Exception {
    Contribution prior = start.value();
    if (event.kind == Kind.START) {
      if (event.attemptTime < event.availableAt - Wire.HORIZON) {
        tooLate.inc();
        context.output(StreamJob.NOTICES, new Notice("too_late", event.eventId));
        LOG.info("too late attempt start {}", event.eventId);
        return;
      }
      Contribution contribution = contribution(event);
      if (prior != null) {
        if (!same(prior, contribution)) {
          conflicts.inc();
          context.output(
              StreamJob.REJECTS,
              Wire.rejection(
                  "conflicting_duplicate",
                  "conflicting attempt identity and content",
                  event.eventId,
                  null));
        }
        return;
      }
      start.update(contribution);
      context.timerService().registerEventTimeTimer(expiry(contribution));
      out.collect(contribution);
      return;
    }
    if (prior == null) {
      unmatched.inc();
      context.output(StreamJob.NOTICES, new Notice("unmatched_outcome", event.eventId));
      LOG.info("outcome without its attempt start {}", event.eventId);
      return;
    }
    if (Boolean.TRUE.equals(decided.value())) return;
    decided.update(true);
    Contribution outcome = contribution(event);
    outcome.customer = prior.customer;
    outcome.method = prior.method;
    outcome.attemptTime = prior.attemptTime;
    out.collect(outcome);
  }

  private static long expiry(Contribution start) {
    return Math.floorDiv(start.attemptTime + Wire.RETENTION, 1000) + 1;
  }

  private static boolean same(Contribution a, Contribution b) {
    return a.customer.equals(b.customer)
        && a.method.equals(b.method)
        && a.merchant.equals(b.merchant)
        && java.util.Objects.equals(a.device, b.device)
        && a.amount == b.amount
        && a.attemptTime == b.attemptTime;
  }

  private static Contribution contribution(Event event) {
    Contribution contribution = new Contribution();
    contribution.kind = event.kind;
    contribution.attemptKey = event.attemptKey();
    contribution.eventId = event.eventId;
    contribution.integration = event.integration;
    contribution.customer = event.customer;
    contribution.method = event.method;
    contribution.merchant = event.merchant;
    contribution.device = event.device;
    contribution.availableAt = event.availableAt;
    contribution.attemptTime = event.attemptTime;
    contribution.amount = event.amount;
    contribution.risk = event.risk;
    return contribution;
  }
}

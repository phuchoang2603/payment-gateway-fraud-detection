package dev.fraud.stream;

import static dev.fraud.stream.Records.*;

import com.google.protobuf.Descriptors.FieldDescriptor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public final class Aggregate extends KeyedProcessFunction<String, Contribution, Snapshot> {
  private static final Comparator<Contribution> ORDER =
      Comparator.<Contribution>comparingLong(c -> c.availableAt).thenComparing(c -> c.eventId);
  private final String view;
  private final long historyStart;
  private final int maxEntries;
  private transient ListState<Contribution> pending;
  private transient MapState<String, Entry> entries;
  private transient ValueState<Meta> meta;

  public static class Meta {
    public String integration, entity, coverage;
    public long revision, processed = Long.MIN_VALUE;
    public int size;
    public boolean started;
    public Double[] values;

    public Meta() {}
  }

  public Aggregate(String view, long historyStart, int maxEntries) {
    this.view = view;
    this.historyStart = historyStart;
    this.maxEntries = maxEntries;
  }

  @Override
  public void open(OpenContext context) {
    pending =
        getRuntimeContext()
            .getListState(new ListStateDescriptor<>("pending", Types.POJO(Contribution.class)));
    entries =
        getRuntimeContext()
            .getMapState(
                new MapStateDescriptor<>("entries", Types.STRING, Types.POJO(Entry.class)));
    meta = getRuntimeContext().getState(new ValueStateDescriptor<>("meta", Types.POJO(Meta.class)));
  }

  @Override
  public void processElement(Contribution contribution, Context context, Collector<Snapshot> out)
      throws Exception {
    pending.add(contribution);
    context.timerService().registerEventTimeTimer(Math.floorDiv(contribution.availableAt, 1000));
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext context, Collector<Snapshot> out)
      throws Exception {
    long limit = (timestamp + 1) * 1000;
    Meta state = meta.value();
    if (state == null) state = new Meta();
    List<Contribution> ready = new ArrayList<>(), later = new ArrayList<>();
    for (Contribution contribution : pending.get())
      (contribution.availableAt + 1 <= limit ? ready : later).add(contribution);
    pending.update(later);
    ready.sort(ORDER);
    long processed = state.processed;
    TreeSet<Long> instants = new TreeSet<>();
    Map<Long, List<Contribution>> arrivals = new java.util.HashMap<>();
    for (Contribution contribution : ready) {
      long instant = Math.max(contribution.availableAt + 1, processed + 1);
      instants.add(instant);
      arrivals.computeIfAbsent(instant, key -> new ArrayList<>()).add(contribution);
      if (state.integration == null) {
        state.integration = contribution.integration;
        state.entity = view.equals("customer") ? contribution.customer : contribution.method;
      }
    }
    Map<String, Entry> live = new java.util.HashMap<>();
    for (Map.Entry<String, Entry> item : entries.entries())
      live.put(item.getKey(), item.getValue());
    Set<String> dirty = new HashSet<>(), gone = new HashSet<>();
    for (Entry entry : live.values()) changes(entry.attemptTime, processed, limit, instants);
    for (long window : Wire.WINDOWS) {
      long boundary = historyStart + window;
      if (boundary > processed && boundary <= limit && state.integration != null)
        instants.add(boundary);
    }
    while (!instants.isEmpty()) {
      long instant = instants.pollFirst();
      for (Contribution contribution : arrivals.getOrDefault(instant, List.of())) {
        if (apply(state, contribution, live, dirty))
          changes(contribution.attemptTime, instant - 1, limit, instants);
      }
      emit(state, instant, live, out);
      evict(state, instant, live, gone);
      state.processed = instant;
    }
    for (String key : gone) {
      entries.remove(key);
      dirty.remove(key);
    }
    for (String key : dirty) entries.put(key, live.get(key));
    state.processed = Math.max(state.processed, limit);
    if (state.integration != null) meta.update(state);
    schedule(state, later, live, context);
  }

  private static void changes(long attemptTime, long after, long limit, Set<Long> instants) {
    List<Long> candidates = new ArrayList<>();
    candidates.add(attemptTime + 1);
    for (long window : Wire.WINDOWS) candidates.add(attemptTime + window + 1);
    for (long instant : candidates) if (instant > after && instant <= limit) instants.add(instant);
  }

  private boolean apply(
      Meta state, Contribution contribution, Map<String, Entry> live, Set<String> dirty) {
    Entry entry = live.get(contribution.attemptKey);
    if (contribution.kind == Kind.START) {
      if (entry != null) return false;
      if (state.size >= maxEntries) throw new IllegalStateException("entity state limit exceeded");
      entry = new Entry();
      entry.customer = contribution.customer;
      entry.method = contribution.method;
      entry.merchant = contribution.merchant;
      entry.device = contribution.device;
      entry.attemptTime = contribution.attemptTime;
      entry.amount = contribution.amount;
      live.put(contribution.attemptKey, entry);
      dirty.add(contribution.attemptKey);
      state.size++;
      state.started = true;
      return true;
    }
    if (entry == null || entry.outcome != null) return false;
    entry.outcome = contribution.kind;
    entry.risk = contribution.risk;
    dirty.add(contribution.attemptKey);
    return false;
  }

  private static void evict(Meta state, long instant, Map<String, Entry> live, Set<String> gone) {
    var iterator = live.entrySet().iterator();
    while (iterator.hasNext()) {
      var item = iterator.next();
      if (item.getValue().attemptTime + Wire.RETENTION < instant) {
        gone.add(item.getKey());
        iterator.remove();
        state.size--;
      }
    }
  }

  private void emit(Meta state, long anchor, Map<String, Entry> live, Collector<Snapshot> out) {
    if (!state.started) return;
    String[] coverage = new String[Wire.WINDOWS.length];
    for (int i = 0; i < coverage.length; i++)
      coverage[i] = anchor - Wire.WINDOWS[i] >= historyStart ? "complete" : "unknown";
    Double[] values = values(anchor, coverage, live);
    String covered = String.join(",", coverage);
    if (covered.equals(state.coverage) && Arrays.equals(values, state.values)) return;
    state.coverage = covered;
    state.values = values;
    state.revision++;
    Snapshot snapshot = new Snapshot();
    snapshot.view = view;
    snapshot.integration = state.integration;
    snapshot.entity = state.entity;
    snapshot.revision = state.revision;
    snapshot.anchor = anchor;
    snapshot.coverage = coverage;
    snapshot.values = values;
    out.collect(snapshot);
  }

  private Double[] values(long anchor, String[] coverage, Map<String, Entry> live) {
    int windows = Wire.WINDOWS.length;
    long[] attempts = new long[windows], amounts = new long[windows], decided = new long[windows];
    long[] declined = new long[windows], risk = new long[windows];
    List<Set<String>> merchants = sets(windows), devices = sets(windows), others = sets(windows);
    for (Entry entry : live.values()) {
      for (int i = 0; i < windows; i++) {
        if (entry.attemptTime < anchor - Wire.WINDOWS[i] || entry.attemptTime >= anchor) continue;
        attempts[i]++;
        amounts[i] += entry.amount;
        if (entry.outcome != null) {
          decided[i]++;
          if (entry.outcome == Kind.DECLINE) {
            declined[i]++;
            if (entry.risk) risk[i]++;
          }
        }
        merchants.get(i).add(entry.merchant);
        if (entry.device != null) devices.get(i).add(entry.device);
        others.get(i).add(view.equals("customer") ? entry.method : entry.customer);
      }
    }
    List<FieldDescriptor> fields = Wire.fields(view);
    Double[] values = new Double[fields.size()];
    for (int f = 0; f < fields.size(); f++) {
      String name = fields.get(f).getName();
      int i =
          Arrays.asList(Contract.WINDOW_NAMES).indexOf(name.substring(name.lastIndexOf('_') + 1));
      if (coverage[i].equals("unknown")) continue;
      String measure = name.substring(0, name.lastIndexOf('_'));
      values[f] =
          switch (measure) {
            case "attempt_count" -> (double) attempts[i];
            case "amount_sum_minor" -> (double) amounts[i];
            case "decided_count" -> (double) decided[i];
            case "declined_count" -> (double) declined[i];
            case "risk_declined_count" -> (double) risk[i];
            case "decline_rate" -> decided[i] == 0 ? null : (double) declined[i] / decided[i];
            case "distinct_merchant_count" -> (double) merchants.get(i).size();
            case "distinct_device_count" -> (double) devices.get(i).size();
            case "distinct_payment_method_count", "distinct_customer_count" ->
                (double) others.get(i).size();
            default -> throw new IllegalStateException("unknown feature " + name);
          };
    }
    return values;
  }

  private static List<Set<String>> sets(int count) {
    List<Set<String>> sets = new ArrayList<>();
    for (int i = 0; i < count; i++) sets.add(new HashSet<>());
    return sets;
  }

  private void schedule(
      Meta state, List<Contribution> later, Map<String, Entry> live, OnTimerContext context) {
    long next = Long.MAX_VALUE;
    for (Contribution contribution : later)
      next = Math.min(next, Math.floorDiv(contribution.availableAt, 1000));
    TreeSet<Long> instants = new TreeSet<>();
    for (Entry entry : live.values())
      changes(entry.attemptTime, state.processed, Long.MAX_VALUE, instants);
    if (state.started)
      for (long window : Wire.WINDOWS)
        if (historyStart + window > state.processed) instants.add(historyStart + window);
    if (!instants.isEmpty()) next = Math.min(next, Math.floorDiv(instants.first() - 1, 1000));
    if (next != Long.MAX_VALUE) context.timerService().registerEventTimeTimer(next);
  }
}

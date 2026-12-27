package dev.lazarus.server;

import dev.lazarus.history.Event;
import dev.lazarus.storage.StoreException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAdder;

/**
 * One server's counters, in the Prometheus text format. They count writes this server saw confirmed:
 * one that committed but reported failure is under append failures, not under its events. Use them
 * for rates and alerts; history is the record of what happened.
 */
final class Metrics {
  private static final double[] BUCKETS = {0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5};

  private static final class Family {
    final String help;
    final Map<String, LongAdder> series = new LinkedHashMap<>(); // label set -> value; fixed at construction
    Family(String help) { this.help = help; }
  }

  private final Map<String, Family> counters = new LinkedHashMap<>();
  private final LongAdder[] buckets = new LongAdder[BUCKETS.length + 1];
  private final DoubleAdder appendSeconds = new DoubleAdder();

  Metrics() {
    // Every series starts at 0, so that rate() sees its first increment.
    counter("lazarus_workflows_started_total", "Workflows started.", "");
    counter("lazarus_workflows_closed_total", "Workflows finished.", "{status=\"completed\"}", "{status=\"failed\"}");
    counter("lazarus_activities_scheduled_total", "Activities scheduled.", "");
    counter("lazarus_activities_closed_total", "Activities with a recorded outcome.", "{status=\"completed\"}", "{status=\"failed\"}");
    counter("lazarus_activity_attempts_total", "Activity attempts handed to workers.", "");
    counter("lazarus_activity_reattempts_total", "Attempts after the first one.", "");
    counter("lazarus_activities_exhausted_total", "Activities failed because their attempts ran out without a report.", "");
    counter("lazarus_timers_fired_total", "Durable timers fired.", "");
    counter("lazarus_history_append_failures_total", "History appends that did not report success.",
        "{reason=\"unavailable\"}", "{reason=\"version_conflict\"}", "{reason=\"stale_fence\"}", "{reason=\"other\"}");
    for (int i = 0; i < buckets.length; i++) buckets[i] = new LongAdder();
  }

  private void counter(String name, String help, String... labelSets) {
    Family f = new Family(help);
    for (String l : labelSets) f.series.put(l, new LongAdder());
    counters.put(name, f);
  }

  private void inc(String name, String labels) { counters.get(name).series.get(labels).increment(); }

  private void inc(String name) { inc(name, ""); }

  void attempt(int number) {
    inc("lazarus_activity_attempts_total");
    if (number > 1) inc("lazarus_activity_reattempts_total");
  }

  void exhausted() { inc("lazarus_activities_exhausted_total"); }

  void appendTook(long nanos) {
    double s = nanos / 1e9;
    int i = 0;
    while (i < BUCKETS.length && s > BUCKETS[i]) i++;
    buckets[i].increment();
    appendSeconds.add(s);
  }

  void appended(List<Event> events) {
    for (Event e : events) {
      switch (e.type()) {
        case WORKFLOW_STARTED -> inc("lazarus_workflows_started_total");
        case WORKFLOW_COMPLETED -> inc("lazarus_workflows_closed_total", "{status=\"completed\"}");
        case WORKFLOW_FAILED -> inc("lazarus_workflows_closed_total", "{status=\"failed\"}");
        case ACTIVITY_SCHEDULED -> inc("lazarus_activities_scheduled_total");
        case ACTIVITY_COMPLETED -> inc("lazarus_activities_closed_total", "{status=\"completed\"}");
        case ACTIVITY_FAILED -> inc("lazarus_activities_closed_total", "{status=\"failed\"}");
        case TIMER_FIRED -> inc("lazarus_timers_fired_total");
        default -> { }
      }
    }
  }

  void appendFailed(StoreException e) {
    String reason = e instanceof StoreException.Unavailable ? "unavailable"
        : e instanceof StoreException.VersionConflict ? "version_conflict"
        : e instanceof StoreException.StaleFence ? "stale_fence" : "other";
    inc("lazarus_history_append_failures_total", "{reason=\"" + reason + "\"}");
  }

  /** @param gauges name -> {help, sample lines without the name} read at scrape time */
  String render(Map<String, String[]> gauges) {
    StringBuilder out = new StringBuilder();
    counters.forEach((name, f) -> {
      header(out, name, f.help, "counter");
      f.series.forEach((labels, v) -> out.append(name).append(labels).append(' ').append(v.sum()).append('\n'));
    });
    String h = "lazarus_history_append_duration_seconds";
    header(out, h, "Time taken by history appends, successful or not.", "histogram");
    long cumulative = 0;
    for (int i = 0; i < buckets.length; i++) {
      cumulative += buckets[i].sum();
      out.append(h).append("_bucket{le=\"").append(i < BUCKETS.length ? Double.toString(BUCKETS[i]) : "+Inf")
          .append("\"} ").append(cumulative).append('\n');
    }
    out.append(h).append("_sum ").append(appendSeconds.sum()).append('\n');
    out.append(h).append("_count ").append(cumulative).append('\n');
    gauges.forEach((name, g) -> {
      header(out, name, g[0], "gauge");
      for (int i = 1; i < g.length; i++) out.append(name).append(g[i]).append('\n');
    });
    return out.toString();
  }

  private static void header(StringBuilder out, String name, String help, String type) {
    out.append("# HELP ").append(name).append(' ').append(help).append('\n');
    out.append("# TYPE ").append(name).append(' ').append(type).append('\n');
  }
}

package dev.lazarus.sim;

import dev.lazarus.history.Event;
import dev.lazarus.history.EventType;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** The domain-independent invariants checked on every simulated run. */
public final class Invariants {
  private Invariants() {}

  /** A workflow's history reaches a terminal event at most once. */
  public static List<String> noWorkflowCompletesTwice(String wf, List<Event> h) {
    long n = h.stream().filter(e -> e.type().isTerminal()).count();
    return n > 1 ? List.of("workflow " + wf + " reached a terminal event " + n + " times (expected at most 1)") : List.of();
  }

  /**
   * For every ActivityScheduled, at most one completion (completed or failed)
   * references it: the structural proof that at-least-once delivery never
   * became more-than-once RECORDED execution, however often the body ran.
   */
  public static List<String> noActivityCompletesTwice(String wf, List<Event> h) {
    Map<Long, Integer> counts = new HashMap<>();
    for (Event e : h) {
      if (e.type() == EventType.ACTIVITY_COMPLETED) counts.merge(e.activityCompleted().scheduledEventId(), 1, Integer::sum);
      if (e.type() == EventType.ACTIVITY_FAILED) counts.merge(e.activityFailed().scheduledEventId(), 1, Integer::sum);
    }
    List<String> out = new ArrayList<>();
    counts.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(en -> {
      if (en.getValue() > 1) {
        out.add("workflow " + wf + ": activity scheduled at event " + en.getKey() + " was completed/failed " + en.getValue() + " times (expected at most 1)");
      }
    });
    return out;
  }

  /** Each TimerStarted has at most one TimerFired. */
  public static List<String> noTimerFiresTwice(String wf, List<Event> h) {
    Map<Long, Integer> fired = new HashMap<>();
    for (Event e : h) if (e.type() == EventType.TIMER_FIRED) fired.merge(e.timerFired().startedEventId(), 1, Integer::sum);
    List<String> out = new ArrayList<>();
    fired.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(en -> {
      if (en.getValue() > 1) out.add("workflow " + wf + ": timer started at event " + en.getKey() + " fired " + en.getValue() + " times");
    });
    return out;
  }

  /** A TimerFired timestamp never precedes the FireTime recorded on its TimerStarted. */
  public static List<String> timersNeverFireEarly(String wf, List<Event> h) {
    Map<Long, Event> started = new HashMap<>();
    for (Event e : h) if (e.type() == EventType.TIMER_STARTED) started.put(e.eventId(), e);
    List<String> out = new ArrayList<>();
    for (Event e : h) {
      if (e.type() != EventType.TIMER_FIRED) continue;
      Event s = started.get(e.timerFired().startedEventId());
      if (s == null) {
        out.add("workflow " + wf + ": TimerFired references unknown timer event " + e.timerFired().startedEventId());
      } else if (e.timestamp().isBefore(s.timerStarted().fireTime())) {
        out.add("workflow " + wf + ": timer started at event " + s.eventId() + " fired at " + e.timestamp()
            + ", before its fire time " + s.timerStarted().fireTime());
      }
    }
    return out;
  }

  /** A timer ends exactly one way. */
  public static List<String> noTimerBothFiredAndCancelled(String wf, List<Event> h) {
    Set<Long> fired = new HashSet<>(), cancelled = new HashSet<>();
    for (Event e : h) {
      if (e.type() == EventType.TIMER_FIRED) fired.add(e.timerFired().startedEventId());
      if (e.type() == EventType.TIMER_CANCELLED) cancelled.add(e.timerCancelled().startedEventId());
    }
    List<String> out = new ArrayList<>();
    fired.stream().sorted().forEach(id -> {
      if (cancelled.contains(id)) out.add("workflow " + wf + ": timer " + id + " was both fired and cancelled");
    });
    return out;
  }

  public static List<Invariant> defaults() {
    return new ArrayList<>(List.of(
        Invariants::noWorkflowCompletesTwice, Invariants::noActivityCompletesTwice, Invariants::noTimerFiresTwice,
        Invariants::timersNeverFireEarly, Invariants::noTimerBothFiredAndCancelled));
  }
}

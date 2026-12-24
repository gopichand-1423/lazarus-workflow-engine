package dev.lazarus.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.lazarus.history.Event;
import dev.lazarus.history.EventType;
import dev.lazarus.workflow.ActivityFailure;
import dev.lazarus.workflow.ActivityOptions;
import dev.lazarus.workflow.Future;
import dev.lazarus.workflow.WorkflowFn;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class ExecutionTest {
  static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

  static List<Event> startedHistory(String id, byte[] input) { return new ArrayList<>(List.of(Execution.startedEvent(id, "T", input, T0))); }

  /** A then B (with A's result as input). */
  static final WorkflowFn TWO_ACTIVITY = (ctx, input) -> {
    byte[] r1 = ctx.executeActivity("A", input).get(ctx);
    return ctx.executeActivity("B", r1).get(ctx);
  };

  static long idOf(List<Event> events, EventType t, String activityType) {
    for (Event e : events) {
      if (e.type() == t && (activityType == null || e.activityScheduled().activityType().equals(activityType))) return e.eventId();
    }
    throw new AssertionError("no " + t + " " + activityType + " in " + events);
  }

  @Test void freshRunToCompletion() {
    Execution e = new Execution(TWO_ACTIVITY, startedHistory("wf-1", "in".getBytes()));
    e.step(T0);
    List<Event> p = e.pending();
    assertEquals(1, p.size());
    assertEquals("A", p.get(0).activityScheduled().activityType());
    assertFalse(e.isDone());

    e.applyCompletion(T0.plusSeconds(1), p.get(0).eventId(), "a-out".getBytes(), null);
    p = e.pending();
    assertEquals(EventType.ACTIVITY_COMPLETED, p.get(0).type());
    assertEquals(EventType.ACTIVITY_SCHEDULED, p.get(1).type());
    assertEquals("a-out", new String(p.get(1).activityScheduled().input()), "B receives A's result");

    e.applyCompletion(T0.plusSeconds(2), p.get(1).eventId(), "b-out".getBytes(), null);
    assertTrue(e.isDone());
    assertEquals("b-out", new String(e.result()));
    e.close();
  }

  /** The "survives a crash" test: rebuild a brand-new Execution from saved history alone. */
  @Test void resumeFromHistoryAfterCrash() {
    List<Event> saved = startedHistory("wf-2", "in".getBytes());
    Execution e1 = new Execution(TWO_ACTIVITY, saved);
    e1.step(T0);
    List<Event> p1 = e1.pending();
    saved.addAll(p1);
    e1.applyCompletion(T0.plusSeconds(1), p1.get(0).eventId(), "a-out".getBytes(), null);
    saved.addAll(e1.pending());
    e1.close(); // the "process" dies

    Execution e2 = new Execution(TWO_ACTIVITY, saved);
    e2.step(T0.plusSeconds(3));
    assertFalse(e2.isDone());
    assertTrue(e2.pending().isEmpty(), "pure replay must produce no new events");
    long bId = idOf(saved, EventType.ACTIVITY_SCHEDULED, "B");
    e2.applyCompletion(T0.plusSeconds(4), bId, "b-out".getBytes(), null);
    assertTrue(e2.isDone());
    assertEquals("b-out", new String(e2.result()));
    e2.close();
  }

  @Test void nonDeterminismDetectedAndNeverPersisted() {
    List<Event> saved = startedHistory("wf-3", "in".getBytes());
    Execution e1 = new Execution(TWO_ACTIVITY, saved);
    e1.step(T0);
    saved.addAll(e1.pending());
    e1.close();

    WorkflowFn changed = (ctx, input) -> ctx.executeActivity("A-RENAMED", input).get(ctx);
    Execution e2 = new Execution(changed, saved);
    e2.step(T0.plusSeconds(1));
    assertTrue(e2.isNonDeterministic());
    assertNotNull(e2.nonDeterminism());
    assertTrue(e2.pending().isEmpty(), "non-determinism must not produce history events");
    e2.close();
  }

  @Test void nonDeterminismInChildCoroutineIsDetected() {
    WorkflowFn v1 = (ctx, in) -> {
      Future f = ctx.executeActivity("A", in);
      ctx.go("kid", c -> c.executeActivity("B", in).get(c));
      return f.get(ctx);
    };
    WorkflowFn v2 = (ctx, in) -> {
      Future f = ctx.executeActivity("A", in);
      ctx.go("kid", c -> c.executeActivity("B-RENAMED", in).get(c));
      return f.get(ctx);
    };
    List<Event> saved = startedHistory("wf-kid", "in".getBytes());
    Execution e1 = new Execution(v1, saved);
    e1.step(T0);
    saved.addAll(e1.pending());
    e1.close();
    Execution e2 = new Execution(v2, saved);
    e2.step(T0);
    assertTrue(e2.isNonDeterministic(), "divergence inside a child coroutine must be detected");
    e2.close();
  }

  @Test void missingCommandIsDetected() {
    List<Event> saved = startedHistory("wf-miss", "in".getBytes());
    Execution e1 = new Execution(TWO_ACTIVITY, saved);
    e1.step(T0);
    List<Event> p1 = e1.pending();
    saved.addAll(p1);
    e1.applyCompletion(T0, p1.get(0).eventId(), "a".getBytes(), null);
    saved.addAll(e1.pending());
    e1.close();
    // New code issues a different second activity than the recorded "B".
    WorkflowFn changed = (ctx, in) -> {
      byte[] r = ctx.executeActivity("A", in).get(ctx);
      return ctx.executeActivity("A", r).get(ctx);
    };
    Execution e2 = new Execution(changed, saved);
    e2.step(T0);
    assertTrue(e2.isNonDeterministic());
    e2.close();
  }

  @Test void timerSurvivesReplay() {
    WorkflowFn wf = (ctx, in) -> {
      ctx.newTimer(Duration.ofHours(1)).get(ctx);
      return ctx.executeActivity("AfterTimer", in).get(ctx);
    };
    List<Event> saved = startedHistory("wf-t", "x".getBytes());
    Execution e1 = new Execution(wf, saved);
    e1.step(T0);
    List<Event> p1 = e1.pending();
    assertEquals(EventType.TIMER_STARTED, p1.get(0).type());
    assertEquals(T0.plus(Duration.ofHours(1)), p1.get(0).timerStarted().fireTime());
    saved.addAll(p1);
    e1.applyCompletion(T0.plus(Duration.ofHours(1)), p1.get(0).eventId(), null, null);
    saved.addAll(e1.pending());
    e1.close();

    Execution e2 = new Execution(wf, saved);
    e2.step(T0.plus(Duration.ofHours(2)));
    assertTrue(e2.pending().isEmpty(), "replay through a fired timer must produce no new events");
    assertTrue(e2.isOpen(idOf(saved, EventType.ACTIVITY_SCHEDULED, "AfterTimer")));
    e2.close();
  }

  // --------------------------------------------- completion ordering

  static byte[] raceWorkflow(dev.lazarus.workflow.WorkflowContext ctx, byte[] input) {
    Future fa = ctx.executeActivity("A", null), fb = ctx.executeActivity("B", null);
    String[] winner = {""};
    ctx.newSelector().addFuture(fa, f -> winner[0] = "A").addFuture(fb, f -> winner[0] = "B").select(ctx);
    byte[] out = ctx.executeActivity("after-" + winner[0], null).get(ctx);
    fa.get(ctx);
    fb.get(ctx);
    return out;
  }

  /**
   * Regression: replay once resolved every completion already in history when
   * a command was matched, losing the order completions arrived in, so a
   * correct workflow was reported as non-deterministic.
   */
  @Test void replayPreservesCompletionOrder() {
    WorkflowFn wf = ExecutionTest::raceWorkflow;
    List<Event> hist = startedHistory("wf-race", null);
    Execution live = new Execution(wf, hist);
    live.step(T0);
    hist.addAll(live.pending());
    long aId = idOf(hist, EventType.ACTIVITY_SCHEDULED, "A"), bId = idOf(hist, EventType.ACTIVITY_SCHEDULED, "B");
    live.applyCompletion(T0, bId, "b".getBytes(), null); // B finishes FIRST
    hist.addAll(live.pending());
    live.applyCompletion(T0, aId, "a".getBytes(), null);
    hist.addAll(live.pending());
    live.close();
    idOf(hist, EventType.ACTIVITY_SCHEDULED, "after-B"); // the live run followed B, the first to finish

    Execution replay = new Execution(wf, hist);
    replay.step(T0.plus(Duration.ofHours(1)));
    assertFalse(replay.isNonDeterministic(), () -> String.valueOf(replay.nonDeterminism()));
    assertTrue(replay.pending().isEmpty(), "a pure replay must produce no new events");
    replay.close();
  }

  // ------------------------------------------------------ cancellation

  static final WorkflowFn TIMEOUT = (ctx, in) -> {
    Future fa = ctx.executeActivity("Slow", null);
    Future ft = ctx.newTimer(Duration.ofHours(1));
    boolean[] timedOut = {false};
    ctx.newSelector().addFuture(fa, f -> {}).addFuture(ft, f -> timedOut[0] = true).select(ctx);
    if (timedOut[0]) return "timeout".getBytes();
    ctx.cancelTimer(ft);
    return fa.get(ctx);
  };

  @Test void timerCancelledWhenActivityWins() {
    Execution e = new Execution(TIMEOUT, startedHistory("wf-c", null));
    e.step(T0);
    List<Event> p = e.pending(); // activity, timer
    assertEquals(2, p.size());
    e.applyCompletion(T0, p.get(0).eventId(), "done".getBytes(), null);
    boolean sawCancel = e.pending().stream().anyMatch(ev -> ev.type() == EventType.TIMER_CANCELLED
        && ev.timerCancelled().startedEventId() == p.get(1).eventId());
    assertTrue(sawCancel && e.isDone());
    assertFalse(e.isOpen(p.get(1).eventId()), "a cancelled timer must no longer be open");
    e.close();
  }

  @Test void timerWinsTheRace() {
    Execution e = new Execution(TIMEOUT, startedHistory("wf-c2", null));
    e.step(T0);
    List<Event> p = e.pending();
    e.applyCompletion(T0.plus(Duration.ofHours(1)), p.get(1).eventId(), null, null); // timer fires
    assertTrue(e.isDone());
    assertEquals("timeout", new String(e.result()));
    assertTrue(e.pending().stream().noneMatch(ev -> ev.type() == EventType.TIMER_CANCELLED), "a fired timer must not be cancelled");
    e.close();
  }

  @Test void activityFailureSurfacesAsException() {
    WorkflowFn wf = (ctx, in) -> {
      try {
        ctx.executeActivity("A", in).get(ctx);
        return "ok".getBytes();
      } catch (ActivityFailure f) {
        return ("caught: " + f.getMessage()).getBytes();
      }
    };
    Execution e = new Execution(wf, startedHistory("wf-f", null));
    e.step(T0);
    e.applyCompletion(T0, e.pending().get(0).eventId(), null, "boom");
    assertEquals("caught: boom", new String(e.result()));
    e.close();
  }

  @Test void uncaughtWorkflowExceptionBecomesWorkflowFailed() {
    WorkflowFn wf = (ctx, in) -> { throw new IllegalStateException("bad input"); };
    Execution e = new Execution(wf, startedHistory("wf-x", null));
    e.step(T0);
    assertTrue(e.isDone());
    assertNull(e.result());
    assertEquals("bad input", e.failure());
    List<Event> p = e.pending();
    assertEquals(EventType.WORKFLOW_FAILED, p.get(p.size() - 1).type());
    e.close();
  }

  @Test void activityOptionsAreRecordedInHistory() {
    WorkflowFn wf = (ctx, in) -> ctx.executeActivity("A", in, ActivityOptions.maxAttempts(7)).get(ctx);
    Execution e = new Execution(wf, startedHistory("wf-o", null));
    e.step(T0);
    assertEquals(7, e.pending().get(0).activityScheduled().maxAttempts());
    e.close();
  }
}

package dev.lazarus.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import dev.lazarus.history.Event;
import dev.lazarus.history.EventCodec;
import dev.lazarus.history.EventType;
import dev.lazarus.workflow.ActivityFailure;
import dev.lazarus.workflow.Future;
import dev.lazarus.workflow.WorkflowContext;
import dev.lazarus.workflow.WorkflowFn;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Property test of the central claim of the whole project: a workflow can be
 * torn down at ANY point and rebuilt from history alone, and given the same
 * remaining external events it makes exactly the same decisions and ends in
 * exactly the same history.
 *
 * <p>Workflows are randomly generated programs mixing activities, timers,
 * side effects, Now(), nested parallel coroutines, selector races whose
 * branch depends on which activity finished first, and activity-vs-timeout
 * races with timer cancellation.
 */
class ReplayPropertyTest {
  static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

  enum Kind { ACT, TIMER, SIDE, PAR, SELECT, TIMEOUT }

  record Op(Kind kind, int id, List<List<Op>> kids) {}

  static final class Gen {
    final Random rng;
    int next;
    Gen(long seed) { rng = new Random(seed); }

    List<Op> ops(int depth, int n) {
      List<Op> out = new ArrayList<>();
      for (int i = 0; i < n; i++) {
        int id = ++next;
        int k = rng.nextInt(10);
        if (k < 3) out.add(new Op(Kind.ACT, id, null));
        else if (k < 4) out.add(new Op(Kind.TIMER, id, null));
        else if (k < 5) out.add(new Op(Kind.SIDE, id, null));
        else if (k < 7 && depth < 2) {
          List<List<Op>> kids = new ArrayList<>();
          int nk = 2 + rng.nextInt(2);
          for (int j = 0; j < nk; j++) kids.add(ops(depth + 1, 1 + rng.nextInt(3)));
          out.add(new Op(Kind.PAR, id, kids));
        } else if (k < 8) out.add(new Op(Kind.TIMEOUT, id, null));
        else if (k < 9) out.add(new Op(Kind.SELECT, id, null));
        else out.add(new Op(Kind.ACT, id, null));
      }
      return out;
    }
  }

  static void run(WorkflowContext ctx, List<Op> ops, List<String> trace) {
    for (Op o : ops) {
      switch (o.kind()) {
        case ACT -> {
          String name = "act" + o.id();
          try {
            byte[] res = ctx.executeActivity(name, name.getBytes()).get(ctx);
            trace.add(name + ":" + new String(res));
          } catch (ActivityFailure e) {
            trace.add(name + ":err");
          }
        }
        case TIMER -> {
          ctx.newTimer(Duration.ofMinutes(o.id() + 1)).get(ctx);
          trace.add("timer" + o.id());
        }
        case SIDE -> {
          byte[] v = ctx.sideEffect(() -> ("se" + o.id()).getBytes());
          ctx.now();
          trace.add(new String(v));
        }
        case PAR -> {
          Future[] futs = new Future[o.kids().size()];
          for (int i = 0; i < futs.length; i++) {
            int idx = i;
            Future f = Future.create();
            futs[i] = f;
            ctx.go("par" + o.id() + "." + i, c -> {
              List<String> sub = new ArrayList<>();
              run(c, o.kids().get(idx), sub);
              f.resolve(String.join(",", sub).getBytes(), null);
            });
          }
          for (int i = 0; i < futs.length; i++) trace.add("par" + o.id() + "." + i + "{" + new String(futs[i].get(ctx)) + "}");
        }
        case SELECT -> {
          String na = "sel" + o.id() + "a", nb = "sel" + o.id() + "b";
          Future fa = ctx.executeActivity(na, null), fb = ctx.executeActivity(nb, null);
          String[] winner = {""};
          ctx.newSelector().addFuture(fa, f -> winner[0] = na).addFuture(fb, f -> winner[0] = nb).select(ctx);
          swallow(ctx.executeActivity("after-" + winner[0], null), ctx); // what happens next depends on who won
          swallow(fa, ctx);
          swallow(fb, ctx);
          trace.add("sel:" + winner[0]);
        }
        case TIMEOUT -> {
          String name = "tmo" + o.id();
          Future fa = ctx.executeActivity(name, null);
          Future ft = ctx.newTimer(Duration.ofMinutes(o.id() + 1));
          boolean[] timedOut = {false};
          ctx.newSelector().addFuture(fa, f -> {}).addFuture(ft, f -> timedOut[0] = true).select(ctx);
          if (timedOut[0]) {
            trace.add(name + ":timeout");
          } else {
            ctx.cancelTimer(ft);
            String r;
            try { r = new String(fa.get(ctx)); } catch (ActivityFailure e) { r = "err"; }
            trace.add(name + ":" + r);
          }
        }
      }
    }
  }

  private static void swallow(Future f, WorkflowContext ctx) {
    try { f.get(ctx); } catch (ActivityFailure ignored) { /* a failure here is irrelevant to the property */ }
  }

  static WorkflowFn program(List<Op> ops) {
    return (ctx, input) -> {
      List<String> trace = new ArrayList<>();
      run(ctx, ops, trace);
      return String.join(";", trace).getBytes();
    };
  }

  static List<Event> openCommands(List<Event> hist) {
    Set<Long> done = new HashSet<>();
    for (Event e : hist) {
      switch (e.type()) {
        case ACTIVITY_COMPLETED -> done.add(e.activityCompleted().scheduledEventId());
        case ACTIVITY_FAILED -> done.add(e.activityFailed().scheduledEventId());
        case TIMER_FIRED -> done.add(e.timerFired().startedEventId());
        case TIMER_CANCELLED -> done.add(e.timerCancelled().startedEventId());
        default -> {}
      }
    }
    List<Event> out = new ArrayList<>();
    for (Event e : hist) {
      if ((e.type() == EventType.ACTIVITY_SCHEDULED || e.type() == EventType.TIMER_STARTED) && !done.contains(e.eventId())) out.add(e);
    }
    return out;
  }

  /** Runs the workflow live, answering open commands in random order with occasional activity failures. */
  static List<Event> runLive(Random rng, WorkflowFn fn) {
    List<Event> hist = new ArrayList<>(List.of(Execution.startedEvent("wf-prop", "P", null, T0)));
    Execution e = new Execution(fn, hist);
    try {
      e.step(T0);
      hist.addAll(e.pending());
      for (int steps = 0; !e.isDone(); steps++) {
        if (steps > 5000) fail("workflow did not finish");
        List<Event> open = openCommands(hist);
        if (open.isEmpty()) fail("stuck: not done but nothing is open: " + EventCodec.toJson(hist));
        Event pick = open.get(rng.nextInt(open.size()));
        byte[] res = null;
        String err = null;
        if (pick.type() == EventType.ACTIVITY_SCHEDULED) {
          if (rng.nextInt(5) == 0) err = "boom"; else res = ("r" + pick.eventId()).getBytes();
        }
        e.applyCompletion(T0, pick.eventId(), res, err);
        hist.addAll(e.pending());
      }
    } finally {
      e.close();
    }
    return hist;
  }

  static void applyRecorded(Execution e, Event ev) {
    switch (ev.type()) {
      case ACTIVITY_COMPLETED -> e.applyCompletion(T0, ev.activityCompleted().scheduledEventId(), ev.activityCompleted().result(), null);
      case ACTIVITY_FAILED -> e.applyCompletion(T0, ev.activityFailed().scheduledEventId(), null, ev.activityFailed().error());
      case TIMER_FIRED -> e.applyCompletion(T0, ev.timerFired().startedEventId(), null, null);
      default -> throw new IllegalArgumentException(ev.type().toString());
    }
  }

  @Test void crashAtAnyPointResumesIdentically() {
    int programs = 300, crashPoints = 0;
    for (long seed = 0; seed < programs; seed++) {
      Gen g = new Gen(seed);
      WorkflowFn fn = program(g.ops(0, 2 + g.rng.nextInt(5)));
      List<Event> hist = runLive(new Random(seed * 7919 + 1), fn);

      for (int n = 1; n <= hist.size(); n++) {
        Execution e2 = new Execution(fn, new ArrayList<>(hist.subList(0, n)));
        try {
          e2.step(T0);
          if (e2.isNonDeterministic()) fail("program " + seed + ", crash after event " + n + "/" + hist.size() + ": " + e2.nonDeterminism().getMessage());
          List<Event> rebuilt = new ArrayList<>(hist.subList(0, n));
          rebuilt.addAll(e2.pending());
          for (Event ev : hist.subList(n, hist.size())) {
            if (ev.type() != EventType.ACTIVITY_COMPLETED && ev.type() != EventType.ACTIVITY_FAILED && ev.type() != EventType.TIMER_FIRED) continue;
            applyRecorded(e2, ev);
            rebuilt.addAll(e2.pending());
          }
          assertEquals(EventCodec.toJson(hist), EventCodec.toJson(rebuilt),
              "program " + seed + ", crash after event " + n + "/" + hist.size() + ": history diverged");
          crashPoints++;
        } finally {
          e2.close();
        }
      }
    }
    System.out.println("property: " + programs + " random workflows, " + crashPoints + " crash/resume points, all identical");
    assertTrue(crashPoints > 5000);
  }

  /** Replaying a complete history again and again must never emit a single new event. */
  @Test void replayIsIdempotent() {
    for (long seed = 1000; seed < 1100; seed++) {
      Gen g = new Gen(seed);
      WorkflowFn fn = program(g.ops(0, 3 + g.rng.nextInt(4)));
      List<Event> hist = runLive(new Random(seed), fn);
      for (int i = 0; i < 3; i++) {
        Execution e = new Execution(fn, new ArrayList<>(hist));
        try {
          e.step(T0.plus(Duration.ofHours(i)));
          assertFalse(e.isNonDeterministic());
          assertTrue(e.pending().isEmpty(), "seed " + seed + " replay " + i + " emitted new events");
          assertTrue(e.isDone());
        } finally {
          e.close();
        }
      }
    }
  }
}

package dev.lazarus.workflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

class DispatcherTest {
  /** A minimal sink: futures resolve only when the test says so ("waiting on the outside world"). */
  static final class FakeSink implements CommandSink {
    final List<Future> scheduled = new ArrayList<>();
    @Override public Future scheduleActivity(String t, byte[] in, ActivityOptions o) { Future f = Future.create(); scheduled.add(f); return f; }
    @Override public Future startTimer(Duration d) { Future f = Future.create(); scheduled.add(f); return f; }
    @Override public void cancelTimer(Future f) {}
    @Override public byte[] sideEffect(Supplier<byte[]> fn) { return fn.get(); }
    @Override public Instant now() { return Instant.EPOCH; }
  }

  @Test void sequentialActivities() {
    FakeSink sink = new FakeSink();
    List<String> order = new ArrayList<>();
    Dispatcher d = new Dispatcher(sink, ctx -> {
      order.add("start");
      ctx.executeActivity("A", null).get(ctx);
      order.add("got-a");
      ctx.executeActivity("B", null).get(ctx);
      order.add("got-b");
      return "done".getBytes();
    });
    d.drain();
    assertEquals(1, sink.scheduled.size(), "exactly one command before the first block");
    assertFalse(d.isFinished());
    sink.scheduled.get(0).resolve("a".getBytes(), null);
    d.drain();
    assertEquals(2, sink.scheduled.size());
    assertFalse(d.isFinished());
    sink.scheduled.get(1).resolve("b".getBytes(), null);
    d.drain();
    assertTrue(d.isFinished());
    assertEquals("done", new String(d.result()));
    assertEquals(List.of("start", "got-a", "got-b"), order);
  }

  /** Spawned coroutines must interleave identically on every run: the core determinism guarantee. */
  @Test void deterministicConcurrency() {
    List<String> first = null;
    for (int run = 0; run < 25; run++) {
      FakeSink sink = new FakeSink();
      List<String> trace = new ArrayList<>();
      Dispatcher d = new Dispatcher(sink, ctx -> {
        Future[] fs = new Future[3];
        for (int i = 0; i < 3; i++) {
          int n = i;
          fs[i] = ctx.executeActivity("w", null);
          ctx.go("worker", c -> {
            trace.add("spawned-" + n);
            fs[n].get(c);
            trace.add("resumed-" + n);
          });
        }
        for (Future f : fs) f.get(ctx);
        return new byte[0];
      });
      d.drain();
      for (Future f : sink.scheduled) f.resolve(new byte[0], null);
      d.drain();
      d.close();
      if (first == null) first = trace; else assertEquals(first, trace, "run " + run + " diverged");
    }
  }

  @Test void closeUnwindsAndRunsNoFurtherWorkflowCode() {
    FakeSink sink = new FakeSink();
    boolean[] ranAfterWake = {false};
    Dispatcher d = new Dispatcher(sink, ctx -> {
      ctx.executeActivity("a", null).get(ctx);
      ranAfterWake[0] = true; // must never execute once closed
      return null;
    });
    d.drain();
    d.close();
    d.close(); // idempotent
    assertFalse(ranAfterWake[0], "workflow code ran after close");
    assertTrue(d.allDone());
  }

  @Test void closeTerminatesSelectAndChildren() {
    FakeSink sink = new FakeSink();
    Dispatcher d = new Dispatcher(sink, ctx -> {
      Future fa = ctx.executeActivity("a", null), fb = ctx.executeActivity("b", null);
      ctx.go("kid", c -> { fa.get(c); fb.get(c); });
      ctx.newSelector().addFuture(fa, f -> {}).addFuture(fb, f -> {}).select(ctx);
      return null;
    });
    d.drain();
    d.close();
    assertTrue(d.allDone(), "every coroutine, including one parked in select, must be terminated");
  }

  @Test void closeBeforeAnythingRunsExecutesNoCode() {
    boolean[] ran = {false};
    Dispatcher d = new Dispatcher(new FakeSink(), ctx -> { ran[0] = true; return null; });
    d.close();
    assertFalse(ran[0]);
    assertTrue(d.allDone());
  }

  @Test void closeAfterWorkflowReturnsWithParkedChildren() {
    FakeSink sink = new FakeSink();
    Dispatcher d = new Dispatcher(sink, ctx -> {
      Future f = ctx.executeActivity("x", null);
      ctx.go("orphan", c -> f.get(c));
      return "done".getBytes();
    });
    d.drain();
    assertTrue(d.isFinished());
    d.close();
    assertTrue(d.allDone());
  }

  @Test void childExceptionFailsTheWorkflowInsteadOfVanishing() {
    FakeSink sink = new FakeSink();
    Dispatcher d = new Dispatcher(sink, ctx -> {
      ctx.go("bad", c -> { throw new IllegalStateException("child exploded"); });
      return ctx.executeActivity("wait", null).get(ctx);
    });
    d.drain();
    assertTrue(d.isFinished(), "a child failure must terminate the workflow");
    assertEquals("child exploded", d.error().getMessage());
    d.close();
  }

  /** Workflow code catching Exception must not be able to swallow the kill signal. */
  @Test void catchExceptionInWorkflowCannotSwallowClose() {
    FakeSink sink = new FakeSink();
    boolean[] continued = {false};
    Dispatcher d = new Dispatcher(sink, ctx -> {
      try {
        ctx.executeActivity("a", null).get(ctx);
      } catch (Exception e) {
        // a careless catch-all
      }
      continued[0] = true;
      return null;
    });
    d.drain();
    d.close();
    assertFalse(continued[0]);
    assertTrue(d.allDone());
  }
}

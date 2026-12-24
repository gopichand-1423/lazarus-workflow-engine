package dev.lazarus.activity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.lazarus.clock.VirtualClock;
import dev.lazarus.network.MemoryQueue;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ActivityWorkerTest {
  static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
  static final Duration LEASE = Duration.ofMinutes(1);

  private static byte[] task(String wf, long id, String type, int maxAttempts) {
    return new TaskPayload(wf, id, type, "100".getBytes(), maxAttempts).encode();
  }

  /**
   * At-least-once redelivery re-runs the body, but the idempotency key must be
   * identical both times so an idempotent downstream collapses them into one effect.
   */
  @Test void redeliveryKeepsTheSameIdempotencyKey() {
    VirtualClock vc = new VirtualClock(T0);
    MemoryQueue q = new MemoryQueue(vc);
    q.enqueue("a", "wf-payment-1", task("wf-payment-1", 7, "Charge", 0));

    List<String> keysSeen = new ArrayList<>();
    Set<String> gatewayEffects = new HashSet<>(); // an idempotent external system
    ActivityRegistry reg = new ActivityRegistry().register("Charge", (ctx, in) -> {
      keysSeen.add(ctx.idempotencyKey());
      gatewayEffects.add(ctx.idempotencyKey());
      return "charged".getBytes();
    });

    q.poll("a", LEASE); // worker 1 leases the task and dies before doing anything
    vc.advanceTo(T0.plus(LEASE).plusSeconds(1)); // the lease lapses

    ActivityWorker.Result r = new ActivityWorker(reg, q, "a", LEASE, 0).pollAndExecute();
    assertTrue(r.found());
    assertEquals(2, r.deliveryCount(), "this is the redelivery");

    // Suppose worker 1 was merely slow and its charge lands too.
    keysSeen.add(new ActivityContext("wf-payment-1", 7, 1, null).idempotencyKey());
    gatewayEffects.add(new ActivityContext("wf-payment-1", 7, 1, null).idempotencyKey());

    assertEquals(2, keysSeen.size());
    assertEquals(keysSeen.get(0), keysSeen.get(1), "the idempotency key changed across redelivery");
    assertEquals(1, gatewayEffects.size(), "expected exactly one distinct effect (effectively-once)");
  }

  @Test void heartbeatPreventsPrematureRedelivery() {
    VirtualClock vc = new VirtualClock(T0);
    MemoryQueue q = new MemoryQueue(vc);
    Duration lease = Duration.ofSeconds(10);
    q.enqueue("a", "wf-2", task("wf-2", 1, "Slow", 0));
    ActivityRegistry reg = new ActivityRegistry().register("Slow", (ctx, in) -> {
      for (int i = 0; i < 3; i++) {
        vc.advanceTo(vc.now().plus(lease.dividedBy(2)));
        ctx.heartbeat();
      }
      return "done".getBytes();
    });
    ActivityWorker.Result r = new ActivityWorker(reg, q, "a", lease, 0).pollAndExecute();
    assertEquals("done", new String(r.output()));
    q.ack("a", r.token()); // the driver's job, after persisting the result
    assertTrue(q.poll("a", lease).isEmpty(), "heartbeats should have kept the original lease alive");
  }

  /** A task delivered more often than its limit must not run the body (poison-pill guard). */
  @Test void exhaustedDeliveriesDoNotRunTheBody() {
    VirtualClock vc = new VirtualClock(T0);
    MemoryQueue q = new MemoryQueue(vc);
    q.enqueue("a", "w", task("w", 1, "X", 2));
    int[] runs = {0};
    ActivityRegistry reg = new ActivityRegistry().register("X", (ctx, in) -> { runs[0]++; return null; });
    ActivityWorker w = new ActivityWorker(reg, q, "a", LEASE, 0);
    for (int i = 1; i <= 3; i++) {
      ActivityWorker.Result r = w.pollAndExecute(); // each delivery: the worker "dies"; the lease lapses
      if (i <= 2) assertFalse(r.exhausted(), "delivery " + i + " should run normally");
      else assertTrue(r.exhausted() && r.error().contains("attempts exhausted"), "delivery 3 should report exhaustion");
      vc.advanceTo(vc.now().plus(Duration.ofMinutes(2)));
    }
    assertEquals(2, runs[0], "the body must run exactly twice");
  }

  @Test void failureIsReportedNotAcked() {
    VirtualClock vc = new VirtualClock(T0);
    MemoryQueue q = new MemoryQueue(vc);
    q.enqueue("a", "w", task("w", 1, "Boom", 0));
    ActivityRegistry reg = new ActivityRegistry().register("Boom", (ctx, in) -> { throw new IllegalStateException("kaboom"); });
    ActivityWorker.Result r = new ActivityWorker(reg, q, "a", LEASE, 0).pollAndExecute();
    assertEquals("kaboom", r.error());
    assertFalse(r.exhausted());
    vc.advanceTo(T0.plus(LEASE).plusSeconds(1));
    assertTrue(q.poll("a", LEASE).isPresent(), "the worker must leave disposition to the driver");
  }
}

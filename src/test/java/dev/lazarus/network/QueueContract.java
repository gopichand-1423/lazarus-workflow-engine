package dev.lazarus.network;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.lazarus.clock.Clock;
import dev.lazarus.clock.VirtualClock;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The behavioral contract every {@link TaskQueue} (at-least-once, leased) must satisfy. */
public abstract class QueueContract {
  protected abstract TaskQueue newQueue(Clock clock);

  private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
  private static final Duration LEASE = Duration.ofMinutes(1);
  private static final String Q = "q";

  private VirtualClock vc;
  private TaskQueue q;

  @BeforeEach void setUp() { vc = new VirtualClock(T0); q = newQueue(vc); }

  private static byte[] b(String s) { return s.getBytes(); }

  @Test void emptyQueueReportsNoTask() { assertTrue(q.poll(Q, LEASE).isEmpty()); }

  @Test void fifoAndFirstDeliveryCountIsOne() {
    q.enqueue(Q, "w1", b("1"));
    q.enqueue(Q, "w2", b("2"));
    Task a = q.poll(Q, LEASE).orElseThrow(), c = q.poll(Q, LEASE).orElseThrow();
    assertEquals("1", new String(a.payload()));
    assertEquals("2", new String(c.payload()));
    assertEquals(1, a.deliveryCount());
    assertEquals("w1", a.workflowId());
    assertNotEquals(a.token(), c.token());
  }

  @Test void leasedTaskIsInvisibleToOtherPollers() {
    q.enqueue(Q, "w", b("x"));
    q.poll(Q, LEASE);
    assertTrue(q.poll(Q, LEASE).isEmpty());
  }

  @Test void expiredLeaseRedeliversAndInvalidatesOldToken() {
    q.enqueue(Q, "w", b("x"));
    Task first = q.poll(Q, LEASE).orElseThrow();
    vc.advanceTo(T0.plus(LEASE).plusSeconds(1));
    Task second = q.poll(Q, LEASE).orElseThrow();
    assertEquals(2, second.deliveryCount());
    assertNotEquals(first.token(), second.token());
    assertThrows(LeaseExpiredException.class, () -> q.ack(Q, first.token()));
    assertThrows(LeaseExpiredException.class, () -> q.heartbeat(Q, first.token(), LEASE));
  }

  @Test void enqueueIfAbsentAddsNothingWhileTheTaskIsUnacked() {
    q.enqueueIfAbsent(Q, "w", b("x"));
    q.enqueueIfAbsent(Q, "w", b("x")); // waiting
    Task t = q.poll(Q, LEASE).orElseThrow();
    q.enqueueIfAbsent(Q, "w", b("x")); // leased
    assertTrue(q.poll(Q, LEASE).isEmpty());
    q.nackAfter(Q, t.token(), Duration.ofSeconds(5));
    q.enqueueIfAbsent(Q, "w", b("x")); // backing off
    assertTrue(q.poll(Q, LEASE).isEmpty());
    vc.advanceTo(T0.plusSeconds(6));
    Task again = q.poll(Q, LEASE).orElseThrow();
    assertEquals(2, again.deliveryCount(), "the delivery count must survive re-publishing");
  }

  @Test void enqueueIfAbsentAddsAfterAckAndForDifferentTasks() {
    q.enqueueIfAbsent(Q, "w", b("x"));
    q.ack(Q, q.poll(Q, LEASE).orElseThrow().token());
    q.enqueueIfAbsent(Q, "w", b("x"));
    q.enqueueIfAbsent(Q, "w", b("y"));
    q.enqueueIfAbsent(Q, "v", b("x"));
    q.enqueueIfAbsent("other", "w", b("x"));
    for (int i = 0; i < 3; i++) assertTrue(q.poll(Q, LEASE).isPresent());
    assertTrue(q.poll("other", LEASE).isPresent());
  }

  @Test void heartbeatExtendsLease() {
    q.enqueue(Q, "w", b("x"));
    Task t = q.poll(Q, LEASE).orElseThrow();
    vc.advanceTo(T0.plusSeconds(40));
    q.heartbeat(Q, t.token(), LEASE);
    vc.advanceTo(T0.plusSeconds(90)); // past the ORIGINAL expiry
    assertTrue(q.poll(Q, LEASE).isEmpty(), "heartbeat should have kept the lease alive");
  }

  @Test void lateHeartbeatCannotReviveExpiredLease() {
    q.enqueue(Q, "w", b("x"));
    Task t = q.poll(Q, LEASE).orElseThrow();
    vc.advanceTo(T0.plus(LEASE.multipliedBy(2)));
    assertThrows(LeaseExpiredException.class, () -> q.heartbeat(Q, t.token(), LEASE));
  }

  @Test void ackRemovesTask() {
    q.enqueue(Q, "w", b("x"));
    Task t = q.poll(Q, LEASE).orElseThrow();
    q.ack(Q, t.token());
    vc.advanceTo(T0.plus(LEASE.multipliedBy(10)));
    assertTrue(q.poll(Q, LEASE).isEmpty(), "an acked task must never come back");
  }

  @Test void nackRedeliversImmediately() {
    q.enqueue(Q, "w", b("x"));
    Task t = q.poll(Q, LEASE).orElseThrow();
    q.nack(Q, t.token());
    assertEquals(2, q.poll(Q, LEASE).orElseThrow().deliveryCount());
  }

  @Test void nackAfterDelaysRedelivery() {
    q.enqueue(Q, "w", b("x"));
    Task t = q.poll(Q, LEASE).orElseThrow();
    q.nackAfter(Q, t.token(), Duration.ofSeconds(30));
    assertTrue(q.poll(Q, LEASE).isEmpty(), "invisible during its backoff");
    vc.advanceTo(T0.plusSeconds(29));
    assertTrue(q.poll(Q, LEASE).isEmpty(), "invisible until the delay elapses");
    vc.advanceTo(T0.plusSeconds(30));
    assertEquals(2, q.poll(Q, LEASE).orElseThrow().deliveryCount());
    assertThrows(LeaseExpiredException.class, () -> q.nackAfter(Q, "bogus", Duration.ofSeconds(1)));
  }

  @Test void unknownAndEmptyTokensRejected() {
    q.enqueue(Q, "w", b("x")); // present but unleased
    for (String tok : new String[] {"", "bogus"}) {
      assertThrows(LeaseExpiredException.class, () -> q.ack(Q, tok));
      assertThrows(LeaseExpiredException.class, () -> q.nack(Q, tok));
      assertThrows(LeaseExpiredException.class, () -> q.heartbeat(Q, tok, LEASE));
    }
    assertTrue(q.poll(Q, LEASE).isPresent(), "a bad token must not disturb an unleased task");
  }

  @Test void queuesAreIsolated() {
    q.enqueue("a", "w", b("x"));
    assertTrue(q.poll("b", LEASE).isEmpty());
  }
}

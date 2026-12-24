package dev.lazarus.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import dev.lazarus.engine.Execution;
import dev.lazarus.examples.paymentsaga.PaymentSaga;
import dev.lazarus.history.Event;
import dev.lazarus.history.EventCodec;
import dev.lazarus.history.EventType;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** Behavior that only real concurrency against a real database can prove. */
class PostgresConcurrencyTest {
  static Event started(String wf) {
    return Event.workflowStarted(1, Instant.now(), new Event.WorkflowStarted(wf, "t", null));
  }

  /** Many appenders race with the same expected version: exactly one may win ("no workflow completes twice"). */
  @Test void concurrentAppendersExactlyOneWins() throws Exception {
    try (PostgresStore s = PostgresTestSupport.fresh()) {
      long fence = s.acquireFence(0, "o");
      s.appendEvents(0, fence, "w", 0, List.of(started("w")));

      int racers = 24;
      ExecutorService pool = Executors.newFixedThreadPool(racers);
      CountDownLatch go = new CountDownLatch(1);
      AtomicInteger wins = new AtomicInteger(), conflicts = new AtomicInteger(), other = new AtomicInteger();
      for (int i = 0; i < racers; i++) {
        pool.submit(() -> {
          try {
            go.await();
            Event done = Event.workflowCompleted(2, Instant.now(), new Event.WorkflowCompleted("x".getBytes()));
            s.appendEvents(0, fence, "w", 1, List.of(done));
            wins.incrementAndGet();
          } catch (StoreException.VersionConflict | StoreException.WorkflowClosed e) {
            conflicts.incrementAndGet();
          } catch (Throwable t) {
            other.incrementAndGet();
            t.printStackTrace();
          }
        });
      }
      go.countDown();
      pool.shutdown();
      assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
      assertEquals(1, wins.get(), "exactly one appender must win");
      assertEquals(racers - 1, conflicts.get());
      assertEquals(0, other.get());
      assertEquals(2, s.getHistory("w").size());
    }
  }

  /** A tiny shared boolean for the two flags below. */
  static final class Flag { volatile boolean value; }

  /**
   * A takeover races a stale owner hammering the database. After acquireFence
   * returns, NO write with the old token may commit, and every write the old
   * owner believes succeeded must really be in the database. The strongest
   * check uses commit timestamps recorded by PostgreSQL itself, so it also
   * catches a write that STARTED before the takeover but COMMITTED after it
   * (the signature of a check-then-write fencing bug).
   */
  @Test void takeoverCannotBeRacedByStaleOwner() throws Exception {
    try (PostgresStore s = PostgresTestSupport.fresh()) {
      long oldFence = s.acquireFence(0, "old");
      AtomicLong ids = new AtomicLong();
      AtomicLong committed = new AtomicLong(), committedAfterTakeover = new AtomicLong(), rejectedAfterTakeover = new AtomicLong();
      Flag takeoverDone = new Flag(), stop = new Flag();
      List<Throwable> unexpected = java.util.Collections.synchronizedList(new ArrayList<>());

      ExecutorService pool = Executors.newFixedThreadPool(8);
      for (int w = 0; w < 8; w++) {
        pool.submit(() -> {
          while (!stop.value) {
            String id = "z-" + ids.incrementAndGet();
            boolean startedAfter = takeoverDone.value; // read BEFORE issuing the write
            try {
              s.appendEvents(0, oldFence, id, 0, List.of(started(id)));
              committed.incrementAndGet();
              if (startedAfter) committedAfterTakeover.incrementAndGet();
            } catch (StoreException.StaleFence e) {
              if (startedAfter) rejectedAfterTakeover.incrementAndGet();
            } catch (Throwable t) {
              unexpected.add(t);
              return;
            }
          }
        });
      }
      Thread.sleep(80);
      long newFence = s.acquireFence(0, "new");
      takeoverDone.value = true;
      Thread.sleep(80);
      stop.value = true;
      pool.shutdown();
      assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));

      assertTrue(unexpected.isEmpty(), "unexpected errors: " + unexpected);
      assertTrue(newFence > oldFence);
      assertEquals(0, committedAfterTakeover.get(), "writes committed with the stale token AFTER the takeover completed");
      assertTrue(rejectedAfterTakeover.get() > 0, "the stale owner never attempted a write after takeover; the test proved nothing");

      if ("on".equals(s.queryScalar("SHOW track_commit_timestamp"))) {
        String late = s.queryScalar("SELECT count(*) FROM workflows w, shards sh WHERE sh.shard_id = 0 "
            + "AND pg_xact_commit_timestamp(w.xmin) > pg_xact_commit_timestamp(sh.xmin)");
        assertEquals("0", late, "workflow rows committed AFTER the takeover using the stale token");
      } else {
        System.out.println("track_commit_timestamp is off: skipping the strongest fencing check");
      }
      assertEquals(String.valueOf(committed.get()), s.queryScalar("SELECT count(*) FROM workflows"),
          "writers' commit count must match the database");
      System.out.println("takeover: old owner committed " + committed.get() + " writes before takeover, "
          + rejectedAfterTakeover.get() + " rejected after; none leaked through");
    }
  }

  /** The replay engine and the payment saga running to completion on real SQL; events round-trip through JSONB. */
  @Test void engineRunsSagaEndToEnd() {
    try (PostgresStore s = PostgresTestSupport.fresh()) {
      long fence = s.acquireFence(0, "engine");
      Instant now = Instant.parse("2026-01-01T00:00:00Z");
      s.appendEvents(0, fence, "saga-1", 0, List.of(
          Execution.startedEvent("saga-1", "PaymentSaga", PaymentSaga.encodeOrder("o-1", 100), now)));

      Map<String, String> results = new HashMap<>();
      results.put("Charge", "{\"charge_id\":\"c1\",\"order_id\":\"o-1\",\"amount\":100}");
      results.put("ReserveInventory", "{\"reservation_id\":\"r1\",\"charge_id\":\"c1\"}");
      results.put("Ship", "{\"tracking_id\":\"t1\"}");

      for (int step = 0; step < 50; step++) {
        now = now.plusSeconds(60);
        List<Event> hist = s.getHistory("saga-1");
        Execution exec = new Execution(PaymentSaga::workflow, hist);
        try {
          exec.step(now);
          if (exec.isNonDeterministic()) fail("replay from Postgres diverged: " + exec.nonDeterminism().getMessage());
          List<Event> pending = exec.pending();
          if (!pending.isEmpty()) {
            s.appendEvents(0, fence, "saga-1", hist.size(), pending);
            hist = new ArrayList<>(hist);
            hist.addAll(pending);
          }
          if (exec.isDone()) break;
          Set<Long> done = new HashSet<>();
          for (Event e : hist) {
            if (e.type() == EventType.ACTIVITY_COMPLETED) done.add(e.activityCompleted().scheduledEventId());
            if (e.type() == EventType.ACTIVITY_FAILED) done.add(e.activityFailed().scheduledEventId());
            if (e.type() == EventType.TIMER_FIRED) done.add(e.timerFired().startedEventId());
            if (e.type() == EventType.TIMER_CANCELLED) done.add(e.timerCancelled().startedEventId());
          }
          for (Event e : hist) {
            if (done.contains(e.eventId())) continue;
            byte[] res = null;
            if (e.type() == EventType.ACTIVITY_SCHEDULED) res = results.get(e.activityScheduled().activityType()).getBytes();
            else if (e.type() != EventType.TIMER_STARTED) continue;
            exec.applyCompletion(now, e.eventId(), res, null);
            List<Event> p = exec.pending();
            if (!p.isEmpty()) s.appendEvents(0, fence, "saga-1", s.getHistory("saga-1").size(), p);
            break;
          }
        } finally {
          exec.close();
        }
      }

      List<Event> fin = s.getHistory("saga-1");
      assertEquals(EventType.WORKFLOW_COMPLETED, fin.get(fin.size() - 1).type(), "the saga did not complete");
      Execution again = new Execution(PaymentSaga::workflow, fin);
      try {
        again.step(now);
        assertTrue(!again.isNonDeterministic() && again.pending().isEmpty() && again.isDone(), "replaying the stored history was not a clean no-op");
      } finally {
        again.close();
      }
      assertTrue(s.listOpenWorkflowIds(0).isEmpty());
      assertEquals(EventCodec.toJson(fin), EventCodec.toJson(s.getHistory("saga-1")), "history changed across a Postgres round trip");
      System.out.println("saga completed on PostgreSQL in " + fin.size() + " events");
    }
  }
}

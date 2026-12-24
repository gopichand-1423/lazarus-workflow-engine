package dev.lazarus.dst;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import dev.lazarus.examples.paymentsaga.SimOptions;
import dev.lazarus.history.Event;
import dev.lazarus.history.EventType;
import dev.lazarus.sim.SimResult;
import dev.lazarus.sim.Simulator;
import dev.lazarus.workflow.Dispatcher;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Points the simulator at the real saga: many seeds, every fault on, invariants checked every time. */
class PaymentSagaDstTest {
  static SimOptions opts(long seed) { return SimOptions.standard(seed); }

  /**
   * Hundreds of seeds with storage faults, dropped/duplicated tasks, flaky
   * activities, durable timers, timeout races, ambiguous commits, worker
   * crashes, and shard failovers with zombie engines. Zero violations, every
   * workflow reaches a terminal state, and every outcome and fault is
   * actually exercised.
   */
  @Test void manySeeds() {
    int completed = 0, failed = 0, failovers = 0, rejected = 0, ambiguous = 0, crashes = 0, runs = 0, cancels = 0, timeouts = 0;
    for (long seed = 0; seed < 300; seed++) {
      SimResult r = Simulator.run(opts(seed).toConfig());
      if (!r.violations().isEmpty()) fail("seed " + seed + " violations (replay: SimRun --seed=" + seed + "):\n" + r.violations());
      completed += r.completed(); failed += r.failed(); failovers += r.failovers(); rejected += r.zombieWritesRejected();
      ambiguous += r.ambiguousCommits(); crashes += r.workerCrashes(); runs += r.activityRuns();
      for (var h : r.finalHistories().values()) {
        for (Event e : h) {
          if (e.type() == EventType.TIMER_CANCELLED) cancels++;
          if (e.type() == EventType.WORKFLOW_FAILED && e.workflowFailed().error().contains("timed out")) timeouts++;
        }
      }
    }
    System.out.printf("dst: 300 seeds: %d completed, %d failed, %d failovers, %d zombie writes rejected, %d ambiguous commits, %d worker crashes, %d activity executions, %d timers cancelled, %d reserve timeouts%n",
        completed, failed, failovers, rejected, ambiguous, crashes, runs, cancels, timeouts);
    assertTrue(completed > 0 && failed > 0, "expected both outcomes");
    assertTrue(failovers > 0 && rejected > 0, "expected failovers and rejected zombie writes");
    assertTrue(ambiguous > 0 && crashes > 0, "ambiguous-commit and worker-crash faults never fired");
    assertTrue(cancels > 0 && timeouts > 0, "expected both timeout-race outcomes");
  }

  @Test void timersAreDurableAndOrdered() {
    SimResult r = Simulator.run(opts(5).toConfig());
    assertTrue(r.violations().isEmpty(), r.violations().toString());
    boolean sawFire = false;
    for (var h : r.finalHistories().values()) {
      Map<Long, java.time.Instant> startedAt = new HashMap<>(), fireAt = new HashMap<>();
      for (Event e : h) {
        if (e.type() == EventType.TIMER_STARTED) { startedAt.put(e.eventId(), e.timestamp()); fireAt.put(e.eventId(), e.timerStarted().fireTime()); }
        if (e.type() == EventType.TIMER_FIRED) {
          sawFire = true;
          long sid = e.timerFired().startedEventId();
          assertTrue(!e.timestamp().isBefore(fireAt.get(sid)), "timer fired before its fire time");
          if (Duration.between(startedAt.get(sid), fireAt.get(sid)).compareTo(Duration.ofHours(1)) >= 0) {
            assertTrue(Duration.between(startedAt.get(sid), e.timestamp()).compareTo(Duration.ofHours(1)) >= 0, "the one-hour timer fired early");
          }
        }
      }
    }
    assertTrue(sawFire, "no timer ever fired");
  }

  /** With fencing disabled a zombie engine's write is accepted, reported, and the same seed reproduces it exactly. */
  @Test void brokenFencingIsCaught() {
    SimOptions o = opts(11);
    o.storageFail = o.netDrop = o.netDup = o.storageAmbiguous = o.workerCrash = 0;
    o.failover = 0.1;
    o.breakFencing = true;
    SimResult first = Simulator.run(o.toConfig());
    assertTrue(first.violations().stream().anyMatch(v -> v.contains("stale fencing token")), "got " + first.violations());
    SimResult second = Simulator.run(o.toConfig());
    assertEquals(first.violations(), second.violations());
    assertEquals(first.ticks(), second.ticks());
  }

  /** A planted double-completion is caught, and the same seed reproduces it exactly. */
  @Test void injectedBugIsCaughtAndReproducible() {
    SimOptions o = opts(42);
    o.storageFail = o.netDrop = o.netDup = o.failover = o.storageAmbiguous = o.workerCrash = 0;
    o.injectBug = true;
    SimResult first = Simulator.run(o.toConfig());
    assertTrue(!first.violations().isEmpty(), "expected the planted bug to trip an invariant");
    SimResult second = Simulator.run(o.toConfig());
    assertEquals(first.violations(), second.violations());
    assertEquals(first.completed(), second.completed());
    assertEquals(first.failed(), second.failed());
    assertEquals(first.ticks(), second.ticks());
  }

  @Test void heavyFaultsStayClean() {
    for (long seed = 1000; seed < 1050; seed++) {
      SimOptions o = opts(seed);
      o.activityFail = 0.5; o.storageFail = 0.15; o.netDrop = 0.15; o.netDup = 0.2; o.failover = 0.05;
      o.storageAmbiguous = 0.1; o.workerCrash = 0.15;
      SimResult r = Simulator.run(o.toConfig());
      assertTrue(r.violations().isEmpty(), "seed " + seed + ": " + r.violations());
    }
  }

  /** The harness checking itself: identical complete histories, not merely identical counters. */
  @Test void harnessIsItselfDeterministic() {
    for (long seed = 0; seed < 60; seed++) {
      long s = seed;
      assertNull(Simulator.verifyDeterminism(() -> opts(s).toConfig()));
    }
  }

  /**
   * The simulator rebuilds an execution on nearly every tick, so any
   * per-execution resource leak multiplies into millions of stuck threads over
   * a long sweep. The live-coroutine count must not grow.
   */
  @Test void simulatorDoesNotLeakCoroutineThreads() throws Exception {
    int before = Dispatcher.liveCoroutineThreads();
    for (long seed = 0; seed < 60; seed++) Simulator.run(opts(seed).toConfig());
    for (int i = 0; i < 100 && Dispatcher.liveCoroutineThreads() > before; i++) Thread.sleep(20);
    int after = Dispatcher.liveCoroutineThreads();
    assertTrue(after <= before, "coroutine threads leaked across simulated runs: before=" + before + " after=" + after);
  }
}

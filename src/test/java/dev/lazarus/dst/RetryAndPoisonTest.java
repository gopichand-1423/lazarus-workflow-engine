package dev.lazarus.dst;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import dev.lazarus.activity.ActivityRegistry;
import dev.lazarus.history.Event;
import dev.lazarus.history.EventType;
import dev.lazarus.sim.SimConfig;
import dev.lazarus.sim.SimResult;
import dev.lazarus.sim.Simulator;
import dev.lazarus.workflow.ActivityFailure;
import dev.lazarus.workflow.ActivityOptions;
import java.util.List;
import org.junit.jupiter.api.Test;

class RetryAndPoisonTest {
  private static SimConfig flakyConfig(long seed, int maxAttempts) {
    SimConfig c = new SimConfig();
    c.seed = seed;
    c.numWorkflows = 8;
    c.workflowType = "Flaky";
    c.maxAttemptsPerActivity = 3; // cluster default; the workflow overrides it
    int[] n = {0};
    c.registry = new ActivityRegistry().register("Flaky", (a, in) -> {
      n[0]++;
      if ((n[0] * 2654435761L + seed) % 2 == 0) throw new IllegalStateException("flaky");
      return "ok".getBytes();
    });
    c.workflowFn = (ctx, in) -> {
      try {
        return ctx.executeActivity("Flaky", in, ActivityOptions.maxAttempts(maxAttempts)).get(ctx);
      } catch (ActivityFailure e) {
        throw new IllegalStateException("activity failed: " + e.getMessage());
      }
    };
    return c;
  }

  /** The retry limit is a per-activity property carried in history: 1 attempt must fail far more often than 8. */
  @Test void perActivityRetryPolicy() {
    int one = failures(1), many = failures(8);
    System.out.println("retry policy: failed workflows MaxAttempts=1 -> " + one + ", MaxAttempts=8 -> " + many + " (of 480)");
    assertTrue(one > many * 3, "MaxAttempts=1 should fail much more often than 8 (got " + one + " vs " + many + ")");
  }

  private static int failures(int maxAttempts) {
    int failed = 0;
    for (long seed = 0; seed < 60; seed++) {
      SimResult r = Simulator.run(flakyConfig(seed, maxAttempts));
      if (!r.violations().isEmpty()) fail("seed " + seed + ": " + r.violations());
      for (List<Event> h : r.finalHistories().values()) if (h.get(h.size() - 1).type() == EventType.WORKFLOW_FAILED) failed++;
    }
    return failed;
  }

  /**
   * An activity that kills its worker on every delivery must not stall its
   * workflow forever: deliveries are bounded and the workflow gets a terminal failure.
   */
  @Test void poisonActivityIsBounded() {
    for (long seed = 0; seed < 20; seed++) {
      SimConfig c = new SimConfig();
      c.seed = seed;
      c.numWorkflows = 5;
      c.workflowType = "Poison";
      c.maxAttemptsPerActivity = 3;
      c.workerCrashRate = 1.0; // the worker dies on EVERY delivery: a true poison pill
      c.maxTicks = 20_000;
      c.registry = new ActivityRegistry().register("Poison", (a, in) -> "ok".getBytes());
      c.workflowFn = (ctx, in) -> ctx.executeActivity("Poison", in).get(ctx);
      SimResult r = Simulator.run(c);
      assertTrue(r.violations().isEmpty() && r.stillOpen() == 0, "seed " + seed + " did not converge: " + r.violations());
      assertEquals(5, r.failed(), "seed " + seed + ": expected all 5 workflows to fail");
      for (var h : r.finalHistories().values()) {
        Event last = h.get(h.size() - 1);
        assertTrue(last.type() == EventType.WORKFLOW_FAILED && last.workflowFailed().error().contains("attempts exhausted"),
            "seed " + seed + ": want an 'attempts exhausted' failure, got " + last);
      }
    }
  }
}

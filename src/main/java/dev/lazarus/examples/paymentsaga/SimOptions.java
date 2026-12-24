package dev.lazarus.examples.paymentsaga;

import dev.lazarus.activity.ActivityRegistry;
import dev.lazarus.sim.Invariants;
import dev.lazarus.sim.SimConfig;
import java.time.Duration;

/** The knobs for one simulated run of the payment saga. */
public final class SimOptions {
  public long seed;
  public int workflows = 6;
  public double activityFail;     // probability each Charge/Reserve/Ship invocation fails
  public double storageFail;
  public double storageAmbiguous; // commit succeeds but the ack is lost
  public double workerCrash;      // worker dies after running an activity, before reporting
  public double netDrop;
  public double netDup;
  public int maxAttempts = 4;
  public Duration retryBackoff = Duration.ZERO;
  public double failover;         // per-tick probability of shard failover
  public boolean injectBug;
  public boolean breakFencing;

  public SimOptions copy() {
    SimOptions o = new SimOptions();
    o.seed = seed; o.workflows = workflows; o.activityFail = activityFail; o.storageFail = storageFail;
    o.storageAmbiguous = storageAmbiguous; o.workerCrash = workerCrash; o.netDrop = netDrop; o.netDup = netDup;
    o.maxAttempts = maxAttempts; o.retryBackoff = retryBackoff; o.failover = failover; o.injectBug = injectBug; o.breakFencing = breakFencing;
    return o;
  }

  public SimOptions withSeed(long s) { SimOptions o = copy(); o.seed = s; return o; }

  /**
   * Builds a complete, FRESH SimConfig for exactly one run. Call it again,
   * from scratch, for every run (including a deliberate replay of the same
   * seed): the registry closes over a stateful seeded RNG.
   */
  public SimConfig toConfig() {
    SimConfig c = new SimConfig();
    c.seed = seed;
    c.numWorkflows = workflows;
    c.workflowFn = PaymentSaga::workflow;
    c.workflowType = "PaymentSaga";
    c.makeInput = i -> PaymentSaga.encodeOrder("order-" + i, 100 + i);
    c.registry = new ActivityRegistry();
    PaymentSaga.register(c.registry, new PaymentSaga.RandomFlake(seed, activityFail));
    c.maxAttemptsPerActivity = maxAttempts;
    c.retryBackoff = retryBackoff;
    c.storageFailureRate = storageFail;
    c.storageAmbiguousRate = storageAmbiguous;
    c.workerCrashRate = workerCrash;
    c.networkDropRate = netDrop;
    c.networkDuplicateRate = netDup;
    c.failoverRate = failover;
    c.injectDoubleCompletionBug = injectBug;
    c.breakFencing = breakFencing;
    c.invariants = Invariants.defaults();
    c.invariants.add(PaymentSaga::refundIssuedOnFailure);
    return c;
  }

  /** The standard "everything on" profile used by the DST suite and the CLI defaults. */
  public static SimOptions standard(long seed) {
    SimOptions o = new SimOptions();
    o.seed = seed;
    o.activityFail = 0.3; o.storageFail = 0.05; o.netDrop = 0.05; o.netDup = 0.08;
    o.maxAttempts = 4; o.failover = 0.02; o.storageAmbiguous = 0.03; o.workerCrash = 0.05;
    o.retryBackoff = Duration.ofSeconds(10);
    return o;
  }
}

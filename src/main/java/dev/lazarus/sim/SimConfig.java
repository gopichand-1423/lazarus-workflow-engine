package dev.lazarus.sim;

import dev.lazarus.activity.ActivityRegistry;
import dev.lazarus.storage.Store;
import dev.lazarus.workflow.WorkflowFn;
import java.time.Duration;
import java.util.List;
import java.util.function.IntFunction;
import java.util.function.Supplier;

/**
 * One deterministic run. Everything that influences behavior is either drawn
 * from {@code seed}'s RNG or fixed here; nothing reaches outside this object
 * for randomness or real time.
 */
public final class SimConfig {
  public long seed;
  public int numWorkflows = 6;
  public WorkflowFn workflowFn;
  public String workflowType = "Workflow";
  public IntFunction<byte[]> makeInput = i -> null;

  /**
   * Built by the caller, already wired to whatever (seeded!) flakiness source
   * it wants. If that source holds its own stateful RNG, build a FRESH
   * registry for every run, even when replaying the same seed: reusing one
   * lets the second run observe RNG state the first already advanced.
   */
  public ActivityRegistry registry;

  public int maxTicks = 200_000;
  public int maxAttemptsPerActivity = 3;
  public Duration leaseDuration = Duration.ofMinutes(1);
  /** Base delay before retrying a failed attempt; doubles per attempt (capped at 64x). Zero = immediately. */
  public Duration retryBackoff = Duration.ZERO;

  public double storageFailureRate;
  /** Probability an append COMMITS but is reported as failed (lost ack). */
  public double storageAmbiguousRate;
  /** Probability a worker runs an activity body and then dies before reporting. */
  public double workerCrashRate;
  public double networkDropRate;
  public double networkDuplicateRate;

  /**
   * Per-tick probability shard ownership moves. The simulation runs several
   * REAL engine instances, each with its own fencing token, doing genuine work
   * against one store and queue; a failover makes a different engine acquire
   * a higher token while the previous owner keeps acting as a zombie until
   * the store rejects a write.
   */
  public double failoverRate;

  /** Deliberately injects a double-completion bug, to prove the invariants catch it. */
  public boolean injectDoubleCompletionBug;
  /** Makes the store ignore fencing tokens, to prove the zombie check catches it. */
  public boolean breakFencing;

  /** null = {@link Invariants#defaults()}. */
  public List<Invariant> invariants;

  /**
   * If set, supplies the store under test (e.g. PostgreSQL) instead of the
   * built-in in-memory one; called once per run and must return an EMPTY
   * store. Faults are then injected by a wrapper.
   */
  public Supplier<Store> newStore;
}

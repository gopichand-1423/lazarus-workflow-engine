package dev.lazarus.sim;

import dev.lazarus.activity.ActivityWorker;
import dev.lazarus.activity.TaskPayload;
import dev.lazarus.clock.VirtualClock;
import dev.lazarus.engine.Execution;
import dev.lazarus.history.Event;
import dev.lazarus.history.EventCodec;
import dev.lazarus.history.EventType;
import dev.lazarus.network.LeaseExpiredException;
import dev.lazarus.network.MemoryQueue;
import dev.lazarus.storage.MemoryStore;
import dev.lazarus.storage.Store;
import dev.lazarus.storage.StoreException;
import dev.lazarus.storage.StoreTestHooks;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

/**
 * FoundationDB-style deterministic simulation: the whole "cluster" (storage,
 * task queue, replay engine, workers, several competing engine instances)
 * runs in one thread of control, on a virtual clock, with every fault
 * decision drawn from ONE seeded RNG. Two runs with the same configuration
 * make byte-identical decisions in byte-identical order, which is what makes
 * "re-run this failing seed" an actual debugging tool.
 *
 * <p>Every tick rebuilds the chosen workflow's {@link Execution} from stored
 * history, so crash recovery is exercised constantly, not in a special test.
 */
public final class Simulator {
  private static final String QUEUE = "activities";

  private static final class EngineState {
    final String id;
    long fence; // the token it believes it holds; 0 = stepped down
    EngineState(String id) { this.id = id; }
  }

  private enum Outcome { RETRY, PERSISTED, RESOLVED }

  private final SimConfig cfg;
  private final Random rng;
  private final VirtualClock vc = new VirtualClock(Instant.parse("2026-01-01T00:00:00Z"));
  private final SeededFaults.Store sf;
  private final Store store;
  private final MemoryQueue queue;
  private final ActivityWorker worker;
  private final int shard = 0;

  private long fence; // fencing token of the engine currently acting
  private final TreeSet<String> open = new TreeSet<>();
  private final List<EngineState> engines = new ArrayList<>();
  private int owner;
  private boolean lostFence;
  private int failovers, zombieRejected, workerCrashes, activityRuns;
  private final List<String> extraViolations = new ArrayList<>();
  private final Map<String, Integer> bodyRuns = new HashMap<>(); // per scheduled activity

  private Simulator(SimConfig cfg) {
    this.cfg = cfg;
    this.rng = new Random(cfg.seed);
    this.sf = new SeededFaults.Store(rng, cfg.storageFailureRate, cfg.storageAmbiguousRate);
    this.store = cfg.newStore != null ? new FaultStore(cfg.newStore.get(), sf) : new MemoryStore(sf);
    this.queue = new MemoryQueue(vc, new SeededFaults.Queue(rng, cfg.networkDropRate, cfg.networkDuplicateRate));
    this.worker = new ActivityWorker(cfg.registry, queue, QUEUE, cfg.leaseDuration, cfg.maxAttemptsPerActivity);
  }

  public static SimResult run(SimConfig cfg) { return new Simulator(cfg).execute(); }

  /**
   * The harness checking itself: runs the configuration twice (building a
   * FRESH config each time) and returns a description unless the runs are
   * identical down to every workflow's complete history; null if identical.
   */
  public static String verifyDeterminism(java.util.function.Supplier<SimConfig> newConfig) {
    SimResult a = run(newConfig.get()), b = run(newConfig.get());
    if (a.ticks() != b.ticks()) return "seed " + a.seed() + ": tick counts differ (" + a.ticks() + " vs " + b.ticks() + ")";
    if (!a.violations().equals(b.violations())) return "seed " + a.seed() + ": violations differ: " + a.violations() + " vs " + b.violations();
    if (!historiesJson(a).equals(historiesJson(b))) return "seed " + a.seed() + ": final histories differ between two runs of the same seed";
    if (a.failovers() != b.failovers() || a.zombieWritesRejected() != b.zombieWritesRejected() || a.ambiguousCommits() != b.ambiguousCommits()
        || a.workerCrashes() != b.workerCrashes() || a.activityRuns() != b.activityRuns()) {
      return "seed " + a.seed() + ": fault counters differ";
    }
    return null;
  }

  /** Canonical JSON of all final histories, in workflow-id order. */
  public static String historiesJson(SimResult r) {
    StringBuilder sb = new StringBuilder();
    new TreeSet<>(r.finalHistories().keySet()).forEach(id -> sb.append(id).append('=').append(EventCodec.toJson(r.finalHistories().get(id))).append('\n'));
    return sb.toString();
  }

  // ------------------------------------------------------------- run

  private SimResult execute() {
    if (cfg.breakFencing) {
      if (!(store instanceof StoreTestHooks h)) throw new IllegalStateException("sim: breakFencing needs a store with test hooks");
      h.dangerouslyDisableFencing();
    }
    for (String id : new String[] {"engine-A", "engine-B", "engine-C"}) engines.add(new EngineState(id));
    engines.get(0).fence = acquireFenceRetrying();
    fence = engines.get(0).fence;

    List<String> workflowIds = new ArrayList<>();
    for (int i = 0; i < cfg.numWorkflows; i++) {
      String id = "wf-" + i;
      workflowIds.add(id);
      open.add(id);
      appendRetrying(id, 0, List.of(Execution.startedEvent(id, cfg.workflowType, cfg.makeInput.apply(i), vc.now())));
    }

    Map<String, Integer> attempts = new HashMap<>();
    int ticks = 0;
    // Stop at the first hard safety violation: continuing would only replay garbage.
    while (ticks < cfg.maxTicks && !open.isEmpty() && extraViolations.isEmpty()) {
      ticks++;
      if (cfg.failoverRate > 0 && rng.nextDouble() < cfg.failoverRate) failover();

      // A random engine that still believes it owns the shard acts, including zombies:
      // engines whose token went stale but who have not yet been told by a rejected write.
      List<EngineState> actors = new ArrayList<>();
      for (EngineState e : engines) if (e.fence != 0) actors.add(e);
      EngineState acting = actors.get(rng.nextInt(actors.size()));
      fence = acting.fence;
      lostFence = false;

      double pick = rng.nextDouble();
      if (pick < 0.45) {
        List<String> ids = new ArrayList<>(open);
        advanceWorkflow(ids.get(rng.nextInt(ids.size())));
      } else if (pick < 0.85) {
        serveOneTask(attempts);
      } else if (pick < 0.93) {
        fireNextTimer();
      } else {
        // Time also simply passes; otherwise a leased task whose worker crashed would
        // never reappear when no timer happens to be due.
        vc.advanceTo(vc.now().plus(cfg.leaseDuration.dividedBy(4)));
        sweepOrphans();
      }

      if (lostFence) acting.fence = 0; // stepped down: it learned it was replaced
      if (store instanceof StoreTestHooks h && h.staleFenceCommits() > 0) {
        extraViolations.add(h.staleFenceCommits() + " write(s) were committed with a stale fencing token (a zombie engine got through)");
      }
    }

    Map<String, List<Event>> finalHistories = new LinkedHashMap<>();
    int completed = 0, failed = 0;
    for (String id : workflowIds) {
      try {
        List<Event> h = store.getHistory(id);
        finalHistories.put(id, h);
        EventType last = h.get(h.size() - 1).type();
        if (last == EventType.WORKFLOW_COMPLETED) completed++;
        if (last == EventType.WORKFLOW_FAILED) failed++;
      } catch (StoreException ignored) {
        // a transient fault while collecting results; the workflow simply is not reported
      }
    }

    List<String> violations = new ArrayList<>(extraViolations);
    List<Invariant> invariants = cfg.invariants != null ? cfg.invariants : Invariants.defaults();
    for (String id : workflowIds) {
      List<Event> h = finalHistories.get(id);
      if (h == null) continue;
      for (Invariant inv : invariants) violations.addAll(inv.check(id, h));
    }
    if (!open.isEmpty() && extraViolations.isEmpty()) {
      violations.add(open.size() + " workflow(s) still open after " + ticks + " ticks (did not converge): " + open);
    }
    return new SimResult(cfg.seed, ticks, completed, failed, open.size(), failovers, zombieRejected,
        sf.ambiguousHits, workerCrashes, activityRuns, violations, finalHistories);
  }

  // ------------------------------------------------------ store plumbing

  private long acquireFenceRetrying() {
    while (true) {
      try {
        return store.acquireFence(shard, "sim-owner");
      } catch (StoreException e) {
        // injected unavailability: retry
      }
    }
  }

  private void appendRetrying(String wfId, long version, List<Event> events) {
    while (true) {
      try {
        store.appendEvents(shard, fence, wfId, version, events);
        return;
      } catch (StoreException.StaleFence e) {
        throw new IllegalStateException("sim: lost fencing token during setup; impossible with a single owner");
      } catch (StoreException.VersionConflict e) {
        return; // an earlier attempt committed but was reported as failed (ambiguous); setup appends are one-shot
      } catch (StoreException e) {
        // injected unavailability: retry
      }
    }
  }

  /** Appends with the acting engine's token. A rejected token means this engine is a zombie and must stop acting. */
  private void persist(String wfId, long version, List<Event> events) {
    try {
      store.appendEvents(shard, fence, wfId, version, events);
    } catch (StoreException.StaleFence e) {
      lostFence = true;
      zombieRejected++;
      throw e;
    }
  }

  /** A fresh engine instance takes over: it acquires a strictly higher token; the old owner is NOT told. */
  private void failover() {
    List<Integer> cands = new ArrayList<>();
    for (int i = 0; i < engines.size(); i++) if (i != owner) cands.add(i);
    int i = cands.get(rng.nextInt(cands.size()));
    try {
      long f = store.acquireFence(shard, engines.get(i).id);
      engines.get(i).fence = f;
      owner = i;
      failovers++;
    } catch (StoreException e) {
      // acquisition failed (injected fault): ownership unchanged
    }
  }

  private void applyPendingEffects(String wfId, List<Event> pending) {
    for (Event ev : pending) {
      switch (ev.type()) {
        case ACTIVITY_SCHEDULED -> enqueue(wfId, ev);
        case WORKFLOW_COMPLETED, WORKFLOW_FAILED -> {
          open.remove(wfId);
          if (cfg.injectDoubleCompletionBug) {
            if (!(store instanceof StoreTestHooks h)) throw new IllegalStateException("sim: injectDoubleCompletionBug needs a store with test hooks");
            h.dangerouslyForceAppend(wfId, List.of(ev)); // the bug the invariants must catch
          }
        }
        default -> { /* timers are durable state in history, rediscovered by fireNextTimer */ }
      }
    }
  }

  private void enqueue(String wfId, Event scheduled) {
    Event.ActivityScheduled a = scheduled.activityScheduled();
    queue.enqueueIfAbsent(QUEUE, wfId, new TaskPayload(wfId, scheduled.eventId(), a.activityType(), a.input(), a.maxAttempts()).encode());
  }

  private boolean checkNonDeterminism(Execution exec, String wfId) {
    if (!exec.isNonDeterministic()) return false;
    extraViolations.add("workflow " + wfId + ": replay diverged from history: " + exec.nonDeterminism().getMessage());
    return true;
  }

  // ------------------------------------------------------------- actions

  /** Rebuilds an Execution from storage and steps it once; nothing is kept alive between ticks. */
  private void advanceWorkflow(String wfId) {
    List<Event> hist;
    try {
      hist = store.getHistory(wfId);
    } catch (StoreException e) {
      return; // injected fault; try again next tick
    }
    Execution exec = new Execution(cfg.workflowFn, hist);
    try {
      exec.step(vc.now());
      if (checkNonDeterminism(exec, wfId)) return;
      List<Event> pending = exec.pending();
      if (pending.isEmpty()) {
        if (exec.isDone()) open.remove(wfId); // history already ends in a terminal event (e.g. an ambiguous commit)
        return;
      }
      try {
        persist(wfId, hist.size(), pending);
      } catch (StoreException e) {
        return; // nothing was acted on; next tick re-derives the same decision from unchanged history
      }
      applyPendingEffects(wfId, pending);
    } finally {
      exec.close();
    }
  }

  /** Re-enqueues unresolved activities: the only defense against a dropped publish. */
  private void sweepOrphans() {
    for (String wfId : new ArrayList<>(open)) {
      List<Event> hist;
      try {
        hist = store.getHistory(wfId);
      } catch (StoreException e) {
        continue;
      }
      // A terminal append whose ack was lost leaves the workflow in `open`; its abandoned
      // activities must not be published again.
      if (hist.get(hist.size() - 1).type().isTerminal()) continue;
      Set<Long> resolved = resolvedActivities(hist);
      for (Event e : hist) if (e.type() == EventType.ACTIVITY_SCHEDULED && !resolved.contains(e.eventId())) enqueue(wfId, e);
    }
  }

  private static Set<Long> resolvedActivities(List<Event> hist) {
    Set<Long> resolved = new HashSet<>();
    for (Event e : hist) {
      if (e.type() == EventType.ACTIVITY_COMPLETED) resolved.add(e.activityCompleted().scheduledEventId());
      if (e.type() == EventType.ACTIVITY_FAILED) resolved.add(e.activityFailed().scheduledEventId());
    }
    return resolved;
  }

  private void serveOneTask(Map<String, Integer> attempts) {
    ActivityWorker.Result res = worker.pollAndExecute();
    if (!res.found()) return;
    if (!res.exhausted()) {
      activityRuns++;
      checkDeliveryLimit(res);
    }
    // A crash only means something if the body actually ran.
    if (!res.exhausted() && cfg.workerCrashRate > 0 && rng.nextDouble() < cfg.workerCrashRate) {
      // The body already ran (any external side effect has happened) but the worker dies before
      // reporting: the task stays leased until the lease lapses, then is redelivered.
      workerCrashes++;
      return;
    }

    Outcome oc;
    if (res.exhausted()) {
      oc = applyCompletion(res.workflowId(), res.scheduledEventId(), null, res.error());
    } else if (res.error() == null) {
      oc = applyCompletion(res.workflowId(), res.scheduledEventId(), res.output(), null);
    } else {
      String key = res.workflowId() + ":" + res.scheduledEventId();
      int n = attempts.merge(key, 1, Integer::sum);
      int limit = res.maxAttempts() > 0 ? res.maxAttempts() : cfg.maxAttemptsPerActivity;
      if (n >= limit) {
        oc = applyCompletion(res.workflowId(), res.scheduledEventId(), null, res.error());
      } else {
        Duration backoff = cfg.retryBackoff.multipliedBy(1L << Math.min(n - 1, 6));
        try { queue.nackAfter(QUEUE, res.token(), backoff); } catch (LeaseExpiredException ignored) { /* lapsed */ }
        return;
      }
    }
    // Ack only once the result is durable (or already was: a duplicate delivery).
    if (oc == Outcome.PERSISTED || oc == Outcome.RESOLVED) {
      try { queue.ack(QUEUE, res.token()); } catch (LeaseExpiredException ignored) { /* lapsed */ }
    }
  }

  /**
   * No activity body may run more often than its limit, however workers die. Not checked with
   * network duplication on: a duplicated task is a second copy with its own delivery count.
   */
  private void checkDeliveryLimit(ActivityWorker.Result res) {
    int limit = res.maxAttempts() > 0 ? res.maxAttempts() : cfg.maxAttemptsPerActivity;
    if (cfg.networkDuplicateRate > 0 || limit <= 0) return;
    String key = res.workflowId() + ":" + res.scheduledEventId();
    int n = bodyRuns.merge(key, 1, Integer::sum);
    if (n > limit) extraViolations.add("activity " + key + " ran " + n + " times, limit " + limit);
  }

  /**
   * The simulated durable timer service. It owns no state: it scans open
   * workflows' histories for TimerStarted events with no TimerFired or
   * TimerCancelled, picks the earliest fire time, and delivers it.
   */
  private void fireNextTimer() {
    String bestWf = null;
    long bestEvt = 0;
    Instant bestFire = null;
    for (String wfId : new ArrayList<>(open)) {
      List<Event> hist;
      try {
        hist = store.getHistory(wfId);
      } catch (StoreException e) {
        continue;
      }
      Set<Long> ended = new HashSet<>();
      for (Event e : hist) {
        if (e.type() == EventType.TIMER_FIRED) ended.add(e.timerFired().startedEventId());
        if (e.type() == EventType.TIMER_CANCELLED) ended.add(e.timerCancelled().startedEventId());
      }
      for (Event e : hist) {
        if (e.type() != EventType.TIMER_STARTED || ended.contains(e.eventId())) continue;
        Instant ft = e.timerStarted().fireTime();
        if (bestFire == null || ft.isBefore(bestFire)) { bestWf = wfId; bestEvt = e.eventId(); bestFire = ft; }
      }
    }
    if (bestFire == null) return;
    if (bestFire.isAfter(vc.now())) {
      // Not due yet. Virtual time only leaps forward in occasional "quiet periods"; jumping every
      // time would make every timeout race resolve in the timer's favor.
      if (rng.nextDouble() >= 0.25) return;
      vc.advanceTo(bestFire);
    }
    applyCompletion(bestWf, bestEvt, null, null);
  }

  /** Delivers an activity result, terminal failure, or timer fire into a workflow and persists the outcome. */
  private Outcome applyCompletion(String wfId, long eventId, byte[] result, String error) {
    List<Event> hist;
    try {
      hist = store.getHistory(wfId);
    } catch (StoreException e) {
      return Outcome.RETRY;
    }
    Execution exec = new Execution(cfg.workflowFn, hist);
    try {
      Instant now = vc.now();
      exec.step(now);
      if (checkNonDeterminism(exec, wfId)) return Outcome.RETRY;
      if (exec.isDone() || !exec.isOpen(eventId)) {
        // Already recorded (duplicate delivery), or the workflow finished and this is a late result
        // for an activity it abandoned (e.g. after a timeout): nothing to append.
        return Outcome.RESOLVED;
      }
      exec.applyCompletion(now, eventId, result, error);
      List<Event> pending = exec.pending();
      try {
        persist(wfId, hist.size(), pending);
      } catch (StoreException e) {
        return Outcome.RETRY;
      }
      applyPendingEffects(wfId, pending);
      return Outcome.PERSISTED;
    } finally {
      exec.close();
    }
  }
}

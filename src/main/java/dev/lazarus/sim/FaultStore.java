package dev.lazarus.sim;

import dev.lazarus.history.Event;
import dev.lazarus.storage.Store;
import dev.lazarus.storage.StoreException;
import dev.lazarus.storage.StoreTestHooks;
import java.util.List;

/**
 * Injects the simulator's storage faults around ANY {@link Store} (the
 * in-memory one injects its own internally). Before a call it may fail with
 * Unavailable having done nothing; after a successful append it may still
 * report Unavailable: the write is durable but the caller is told otherwise,
 * the failure mode a real database produces when a connection dies after COMMIT.
 */
final class FaultStore implements Store, StoreTestHooks {
  private final Store inner;
  private final SeededFaults.Store sf;

  FaultStore(Store inner, SeededFaults.Store sf) { this.inner = inner; this.sf = sf; }

  @Override public long acquireFence(int shard, String owner) {
    if (sf.shouldFail("fence")) throw new StoreException.Unavailable("injected");
    return inner.acquireFence(shard, owner);
  }

  @Override public long currentFence(int shard) {
    if (sf.shouldFail("current_fence")) throw new StoreException.Unavailable("injected");
    return inner.currentFence(shard);
  }

  @Override public void appendEvents(int shard, long fence, String workflowId, long expectedVersion, List<Event> events) {
    if (sf.shouldFail("append")) throw new StoreException.Unavailable("injected");
    inner.appendEvents(shard, fence, workflowId, expectedVersion, events);
    if (sf.shouldFailAfterCommit("append")) throw new StoreException.Unavailable("injected: committed, ack lost");
  }

  @Override public int recordAttempt(int shard, long fence, String workflowId, long scheduledEventId) {
    return recordAttempt(shard, fence, workflowId, scheduledEventId, null);
  }

  @Override public int recordAttempt(int shard, long fence, String workflowId, long scheduledEventId, String leaseToken) {
    if (sf.shouldFail("attempt")) throw new StoreException.Unavailable("injected");
    int n = inner.recordAttempt(shard, fence, workflowId, scheduledEventId, leaseToken);
    if (sf.shouldFailAfterCommit("attempt")) throw new StoreException.Unavailable("injected: committed, ack lost");
    return n;
  }

  @Override public int claimShardCount(int proposed) { return inner.claimShardCount(proposed); }

  @Override public int attemptCount(String workflowId, long scheduledEventId) {
    if (sf.shouldFail("attempt_count")) throw new StoreException.Unavailable("injected");
    return inner.attemptCount(workflowId, scheduledEventId);
  }

  @Override public boolean isCurrentAttempt(String workflowId, long scheduledEventId, String leaseToken) {
    return inner.isCurrentAttempt(workflowId, scheduledEventId, leaseToken);
  }

  @Override public List<Event> getHistory(String workflowId) {
    if (sf.shouldFail("get")) throw new StoreException.Unavailable("injected");
    return inner.getHistory(workflowId);
  }

  @Override public List<String> listOpenWorkflowIds(int shard) {
    if (sf.shouldFail("list")) throw new StoreException.Unavailable("injected");
    return inner.listOpenWorkflowIds(shard);
  }

  @Override public List<ScheduledActivity> listUnresolvedActivities(int shard, String afterWorkflowId, long afterEventId, int limit) {
    if (sf.shouldFail("list")) throw new StoreException.Unavailable("injected");
    return inner.listUnresolvedActivities(shard, afterWorkflowId, afterEventId, limit);
  }

  private StoreTestHooks hooks(String what) {
    if (inner instanceof StoreTestHooks h) return h;
    throw new IllegalStateException("sim: the wrapped store has no " + what);
  }

  @Override public void dangerouslyForceAppend(String workflowId, List<Event> events) { hooks("dangerouslyForceAppend").dangerouslyForceAppend(workflowId, events); }

  @Override public void dangerouslyDisableFencing() { hooks("dangerouslyDisableFencing").dangerouslyDisableFencing(); }

  @Override public int staleFenceCommits() { return inner instanceof StoreTestHooks h ? h.staleFenceCommits() : 0; }
}

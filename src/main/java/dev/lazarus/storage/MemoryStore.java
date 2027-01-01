package dev.lazarus.storage;

import dev.lazarus.history.Event;
import dev.lazarus.history.EventType;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * In-memory {@link Store}. It is the real implementation the deterministic
 * simulator runs the whole cluster against, not a test double: its
 * {@link StoreFaults} make writes fail the way a partitioned or crashed
 * database does.
 */
public final class MemoryStore implements Store, StoreTestHooks {
  private static final class Wf {
    final int shard;
    final List<Event> events = new ArrayList<>();
    Wf(int shard) { this.shard = shard; }
  }

  private final Map<String, Wf> workflows = new HashMap<>();
  private final Map<Integer, long[]> shards = new HashMap<>(); // shard -> {epoch}
  private final Map<String, Integer> attempts = new HashMap<>();
  private int shardCount;
  private final StoreFaults faults;
  private boolean noFence;
  private int staleCommits;

  public MemoryStore() { this(StoreFaults.NONE); }

  public MemoryStore(StoreFaults faults) { this.faults = faults == null ? StoreFaults.NONE : faults; }

  @Override public synchronized long acquireFence(int shard, String owner) {
    if (faults.shouldFail("fence")) throw new StoreException.Unavailable("injected");
    long[] rec = shards.computeIfAbsent(shard, s -> new long[] {0});
    return ++rec[0];
  }

  @Override public synchronized long currentFence(int shard) {
    if (faults.shouldFail("current_fence")) throw new StoreException.Unavailable("injected");
    long[] rec = shards.get(shard);
    return rec == null ? 0 : rec[0];
  }

  @Override public synchronized void appendEvents(int shard, long fence, String workflowId, long expectedVersion, List<Event> events) {
    if (faults.shouldFail("append")) throw new StoreException.Unavailable("injected");

    long[] rec = shards.get(shard);
    if (!noFence && (rec == null || fence < rec[0])) throw new StoreException.StaleFence();

    Wf wf = workflows.get(workflowId);
    boolean exists = wf != null;
    if (exists && wf.shard != shard) throw new StoreException.ShardMismatch();
    long version = exists ? wf.events.size() : 0;
    if (version != expectedVersion) throw new StoreException.VersionConflict();
    if (exists && terminal(wf.events)) throw new StoreException.WorkflowClosed();
    if (events.isEmpty()) return;
    for (int i = 0; i < events.size(); i++) {
      if (events.get(i).eventId() != expectedVersion + 1 + i) throw new StoreException.InvalidEvents("event ids must be contiguous");
    }
    if (!exists && events.get(0).type() != EventType.WORKFLOW_STARTED) {
      throw new StoreException.InvalidEvents("first event must be WorkflowStarted");
    }
    if (!exists) {
      wf = new Wf(shard);
      workflows.put(workflowId, wf);
    }
    wf.events.addAll(events);
    if (rec != null && fence < rec[0]) staleCommits++; // only reachable with fencing disabled

    if (faults.shouldFailAfterCommit("append")) throw new StoreException.Unavailable("injected: committed, ack lost");
  }

  @Override public synchronized int claimShardCount(int proposed) {
    if (shardCount == 0) shardCount = shards.isEmpty() ? proposed : 1;
    return shardCount;
  }

  @Override public synchronized int recordAttempt(int shard, long fence, String workflowId, long scheduledEventId) {
    if (faults.shouldFail("attempt")) throw new StoreException.Unavailable("injected");
    long[] rec = shards.get(shard);
    if (!noFence && (rec == null || fence < rec[0])) throw new StoreException.StaleFence();
    int n = attempts.merge(workflowId + "\n" + scheduledEventId, 1, Integer::sum);
    if (faults.shouldFailAfterCommit("attempt")) throw new StoreException.Unavailable("injected: committed, ack lost");
    return n;
  }

  @Override public synchronized int attemptCount(String workflowId, long scheduledEventId) {
    if (faults.shouldFail("attempt_count")) throw new StoreException.Unavailable("injected");
    return attempts.getOrDefault(workflowId + "\n" + scheduledEventId, 0);
  }

  @Override public synchronized List<Event> getHistory(String workflowId) {
    if (faults.shouldFail("get")) throw new StoreException.Unavailable("injected");
    Wf wf = workflows.get(workflowId);
    if (wf == null) throw new StoreException.NotFound();
    return new ArrayList<>(wf.events);
  }

  @Override public synchronized List<String> listOpenWorkflowIds(int shard) {
    if (faults.shouldFail("list")) throw new StoreException.Unavailable("injected");
    TreeSet<String> out = new TreeSet<>();
    workflows.forEach((id, wf) -> {
      if (wf.shard == shard && !terminal(wf.events)) out.add(id);
    });
    return new ArrayList<>(out);
  }

  private static boolean terminal(List<Event> events) {
    return !events.isEmpty() && events.get(events.size() - 1).type().isTerminal();
  }

  @Override public synchronized void dangerouslyForceAppend(String workflowId, List<Event> events) {
    workflows.computeIfAbsent(workflowId, id -> new Wf(0)).events.addAll(events);
  }

  @Override public synchronized void dangerouslyDisableFencing() { noFence = true; }

  @Override public synchronized int staleFenceCommits() { return staleCommits; }
}

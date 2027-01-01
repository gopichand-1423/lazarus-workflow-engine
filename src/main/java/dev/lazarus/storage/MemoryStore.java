package dev.lazarus.storage;

import dev.lazarus.history.Event;
import dev.lazarus.history.EventType;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.TreeMap;
import java.util.Locale;

/**
 * In-memory {@link Store}. It is the real implementation the deterministic
 * simulator runs the whole cluster against, not a test double: its
 * {@link StoreFaults} make writes fail the way a partitioned or crashed
 * database does.
 */
public final class MemoryStore implements Store, StoreTestHooks {
  private record AttemptKey(String workflowId, long scheduledEventId) {}
  private record Attempt(int count, String leaseToken) {}

  private static final class Wf {
    final int shard;
    final List<Event> events = new ArrayList<>();
    Wf(int shard) { this.shard = shard; }
  }

  private final Map<String, Wf> workflows = new HashMap<>();
  private final Map<Integer, long[]> shards = new HashMap<>(); // shard -> {epoch}
  private final Map<AttemptKey, Attempt> attempts = new HashMap<>();
  private final Map<Integer, TreeSet<String>> openByShard = new HashMap<>();
  private final Map<Integer, TreeMap<String, Event>> unresolved = new HashMap<>();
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
    for (Event event : events) {
      if (event.type() == EventType.ACTIVITY_SCHEDULED) unresolved.computeIfAbsent(shard, ignored -> new TreeMap<>()).put(activityKey(workflowId, event.eventId()), event);
      if (event.type() == EventType.ACTIVITY_COMPLETED) {
        unresolved.getOrDefault(shard, new TreeMap<>()).remove(activityKey(workflowId, event.activityCompleted().scheduledEventId()));
        attempts.remove(new AttemptKey(workflowId, event.activityCompleted().scheduledEventId()));
      } else if (event.type() == EventType.ACTIVITY_FAILED) {
        unresolved.getOrDefault(shard, new TreeMap<>()).remove(activityKey(workflowId, event.activityFailed().scheduledEventId()));
        attempts.remove(new AttemptKey(workflowId, event.activityFailed().scheduledEventId()));
      }
    }
    if (terminal(wf.events)) {
      attempts.keySet().removeIf(key -> key.workflowId().equals(workflowId));
      TreeMap<String, Event> pending = unresolved.get(shard);
      if (pending != null) pending.keySet().removeIf(key -> key.startsWith(workflowId + "\u0000"));
      TreeSet<String> open = openByShard.get(shard);
      if (open != null) open.remove(workflowId);
    } else {
      openByShard.computeIfAbsent(shard, ignored -> new TreeSet<>()).add(workflowId);
    }
    if (rec != null && fence < rec[0]) staleCommits++; // only reachable with fencing disabled

    if (faults.shouldFailAfterCommit("append")) throw new StoreException.Unavailable("injected: committed, ack lost");
  }

  @Override public synchronized int claimShardCount(int proposed) {
    if (shardCount == 0) shardCount = shards.isEmpty() ? proposed : 1;
    return shardCount;
  }

  @Override public synchronized int recordAttempt(int shard, long fence, String workflowId, long scheduledEventId) {
    return recordAttempt(shard, fence, workflowId, scheduledEventId, null);
  }

  @Override public synchronized int recordAttempt(int shard, long fence, String workflowId, long scheduledEventId, String leaseToken) {
    if (faults.shouldFail("attempt")) throw new StoreException.Unavailable("injected");
    long[] rec = shards.get(shard);
    if (!noFence && (rec == null || fence < rec[0])) throw new StoreException.StaleFence();
    Wf wf = workflows.get(workflowId);
    if (wf != null && wf.shard != shard) throw new StoreException.ShardMismatch();
    if (wf != null && terminal(wf.events)) throw new StoreException.WorkflowClosed();
    AttemptKey key = new AttemptKey(workflowId, scheduledEventId);
    int n = attempts.getOrDefault(key, new Attempt(0, null)).count() + 1;
    attempts.put(key, new Attempt(n, leaseToken));
    if (faults.shouldFailAfterCommit("attempt")) throw new StoreException.Unavailable("injected: committed, ack lost");
    return n;
  }

  @Override public synchronized int attemptCount(String workflowId, long scheduledEventId) {
    if (faults.shouldFail("attempt_count")) throw new StoreException.Unavailable("injected");
    Attempt attempt = attempts.get(new AttemptKey(workflowId, scheduledEventId));
    return attempt == null ? 0 : attempt.count();
  }

  @Override public synchronized boolean isCurrentAttempt(String workflowId, long scheduledEventId, String leaseToken) {
    Attempt attempt = attempts.get(new AttemptKey(workflowId, scheduledEventId));
    return leaseToken != null && attempt != null && leaseToken.equals(attempt.leaseToken());
  }

  @Override public synchronized List<Event> getHistory(String workflowId) {
    if (faults.shouldFail("get")) throw new StoreException.Unavailable("injected");
    Wf wf = workflows.get(workflowId);
    if (wf == null) throw new StoreException.NotFound();
    return new ArrayList<>(wf.events);
  }

  @Override public synchronized List<String> listOpenWorkflowIds(int shard) {
    if (faults.shouldFail("list")) throw new StoreException.Unavailable("injected");
    return new ArrayList<>(openByShard.getOrDefault(shard, new TreeSet<>()));
  }

  @Override public synchronized List<ScheduledActivity> listUnresolvedActivities(int shard, String afterWorkflowId, long afterEventId, int limit) {
    if (limit <= 0) return List.of();
    if (faults.shouldFail("list")) throw new StoreException.Unavailable("injected");
    TreeMap<String, Event> pending = unresolved.getOrDefault(shard, new TreeMap<>());
    List<ScheduledActivity> out = new ArrayList<>(Math.min(limit, pending.size()));
    String after = afterWorkflowId == null ? null : activityKey(afterWorkflowId, afterEventId);
    for (Map.Entry<String, Event> entry : (after == null ? pending : pending.tailMap(after, false)).entrySet()) {
      int split = entry.getKey().indexOf('\u0000');
      String workflowId = entry.getKey().substring(0, split);
      out.add(new ScheduledActivity(workflowId, entry.getValue()));
      if (out.size() == limit) break;
    }
    return out;
  }

  private static String activityKey(String workflowId, long eventId) { return workflowId + "\u0000" + String.format(Locale.ROOT, "%020d", eventId); }

  private static boolean terminal(List<Event> events) {
    return !events.isEmpty() && events.get(events.size() - 1).type().isTerminal();
  }

  @Override public synchronized void dangerouslyForceAppend(String workflowId, List<Event> events) {
    workflows.computeIfAbsent(workflowId, id -> new Wf(0)).events.addAll(events);
  }

  @Override public synchronized void dangerouslyDisableFencing() { noFence = true; }

  @Override public synchronized int staleFenceCommits() { return staleCommits; }
}

package dev.lazarus.network;

import dev.lazarus.clock.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/** In-memory {@link TaskQueue}; all time comes from the injected {@link Clock}. */
public final class MemoryQueue implements TaskQueue {
  private static final class T {
    final String id, workflowId;
    final byte[] payload;
    int deliveryCount;
    Instant leaseUntil;   // null: not leased
    Instant visibleAt;    // null: visible now
    String token;         // null: not leased
    T(String id, String workflowId, byte[] payload, int deliveryCount) {
      this.id = id; this.workflowId = workflowId; this.payload = payload; this.deliveryCount = deliveryCount;
    }
  }

  private final Clock clock;
  private final QueueFaults faults;
  private final Map<String, LinkedHashMap<String, T>> queues = new HashMap<>(); // insertion order = arrival order
  private final Map<String, Map<String, java.util.Set<String>>> membership = new HashMap<>();
  private final String tokenPrefix;
  private long seq;

  public MemoryQueue(Clock clock) { this(clock, QueueFaults.NONE); }

  public MemoryQueue(Clock clock, QueueFaults faults) { this(clock, faults, ""); }

  /**
   * @param tokenPrefix tells this queue's lease tokens apart from those of an earlier queue: the
   *     counter restarts at zero, and workers that outlive a server still hold its tokens
   */
  public MemoryQueue(Clock clock, QueueFaults faults, String tokenPrefix) {
    this.tokenPrefix = tokenPrefix;
    this.clock = clock;
    this.faults = faults == null ? QueueFaults.NONE : faults;
  }

  private LinkedHashMap<String, T> q(String name) { return queues.computeIfAbsent(name, n -> new LinkedHashMap<>()); }

  @Override public synchronized void enqueue(String queue, String workflowId, byte[] payload) {
    if (faults.dropEnqueue()) return; // looks like success, exactly like a lost fire-and-forget publish
    String id = Long.toString(++seq);
    T task = new T(id, workflowId, payload, 0);
    q(queue).put(id, task);
    membership.computeIfAbsent(queue, ignored -> new HashMap<>())
        .computeIfAbsent(key(workflowId, payload), ignored -> new java.util.HashSet<>()).add(id);
  }

  @Override public synchronized void enqueueIfAbsent(String queue, String workflowId, byte[] payload) {
    if (membership.getOrDefault(queue, Map.of()).containsKey(key(workflowId, payload))) return;
    enqueue(queue, workflowId, payload);
  }

  @Override public synchronized Optional<Task> poll(String queue, Duration lease) {
    LinkedHashMap<String, T> tasks = q(queue);
    Instant now = clock.now();
    for (T t : tasks.values()) { // reap lapsed leases lazily, driven only by the injected clock
      if (t.leaseUntil != null && !now.isBefore(t.leaseUntil)) { t.leaseUntil = null; t.token = null; }
    }
    for (T t : tasks.values()) {
      if (t.leaseUntil != null) continue;
      if (t.visibleAt != null && now.isBefore(t.visibleAt)) continue;
      t.token = tokenPrefix + ++seq;
      t.leaseUntil = now.plus(lease);
      t.deliveryCount++;
      Task out = new Task(t.token, t.workflowId, t.payload, t.deliveryCount);
      if (faults.duplicateOnPoll()) {
        String dupId = Long.toString(++seq);
        T duplicate = new T(dupId, t.workflowId, t.payload, t.deliveryCount);
        tasks.put(dupId, duplicate);
        membership.computeIfAbsent(queue, ignored -> new HashMap<>())
            .computeIfAbsent(key(duplicate.workflowId, duplicate.payload), ignored -> new java.util.HashSet<>()).add(dupId);
      }
      return Optional.of(out);
    }
    return Optional.empty();
  }

  private T find(String queue, String token) {
    if (token == null || token.isEmpty()) return null; // "" must never match an unleased task
    for (T t : q(queue).values()) if (token.equals(t.token)) return t;
    return null;
  }

  @Override public synchronized int depth(String queue) { return q(queue).size(); }

  @Override public synchronized void heartbeat(String queue, String token, Duration extend) {
    T t = find(queue, token);
    Instant now = clock.now();
    if (t == null || t.leaseUntil == null || !now.isBefore(t.leaseUntil)) {
      throw new LeaseExpiredException(); // a late heartbeat must not revive a lapsed lease
    }
    t.leaseUntil = now.plus(extend);
  }

  @Override public synchronized void ack(String queue, String token) {
    T t = find(queue, token);
    if (t == null) throw new LeaseExpiredException();
    q(queue).remove(t.id);
    String key = key(t.workflowId, t.payload);
    Map<String, java.util.Set<String>> byTask = membership.get(queue);
    if (byTask != null) {
      java.util.Set<String> ids = byTask.get(key);
      if (ids != null && ids.remove(t.id) && ids.isEmpty()) byTask.remove(key);
    }
  }

  @Override public void nack(String queue, String token) { nackAfter(queue, token, Duration.ZERO); }

  @Override public synchronized void nackAfter(String queue, String token, Duration delay) {
    T t = find(queue, token);
    if (t == null) throw new LeaseExpiredException();
    t.leaseUntil = null;
    t.token = null;
    if (!delay.isZero() && !delay.isNegative()) t.visibleAt = clock.now().plus(delay);
  }

  private static String key(String workflowId, byte[] payload) {
    return workflowId + '\u0000' + Base64.getEncoder().encodeToString(payload);
  }
}

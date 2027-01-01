package dev.lazarus.server;

import com.google.protobuf.ByteString;
import dev.lazarus.activity.ActivityWorker;
import dev.lazarus.activity.TaskPayload;
import dev.lazarus.api.ActivityTask;
import dev.lazarus.api.DescribeWorkflowRequest;
import dev.lazarus.api.DescribeWorkflowResponse;
import dev.lazarus.api.Empty;
import dev.lazarus.api.FrontendGrpc;
import dev.lazarus.api.GetHistoryRequest;
import dev.lazarus.api.GetHistoryResponse;
import dev.lazarus.api.HeartbeatRequest;
import dev.lazarus.api.PollRequest;
import dev.lazarus.api.RespondActivityCompletedRequest;
import dev.lazarus.api.RespondActivityFailedRequest;
import dev.lazarus.api.RespondWorkflowTaskRequest;
import dev.lazarus.api.StartWorkflowRequest;
import dev.lazarus.api.StartWorkflowResponse;
import dev.lazarus.api.WorkerServiceGrpc;
import dev.lazarus.api.WorkflowStatus;
import dev.lazarus.api.WorkflowTask;
import dev.lazarus.clock.Clock;
import dev.lazarus.clock.RealClock;
import dev.lazarus.engine.Execution;
import dev.lazarus.history.Event;
import dev.lazarus.history.EventCodec;
import dev.lazarus.history.EventType;
import dev.lazarus.network.LeaseExpiredException;
import dev.lazarus.network.MemoryQueue;
import dev.lazarus.network.QueueFaults;
import dev.lazarus.network.Task;
import dev.lazarus.network.TaskQueue;
import dev.lazarus.storage.Sharding;
import dev.lazarus.storage.Store;
import dev.lazarus.storage.StoreException;
import io.grpc.BindableService;
import io.grpc.Context;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * The Lazarus service: the client-facing Frontend and the worker-facing
 * WorkerService, backed by a {@link Store} (history plus fencing) and a
 * {@link TaskQueue} (leased task delivery).
 *
 * <p>The server never runs workflow code. Workers poll for a workflow task,
 * receive the workflow's history, replay it locally with the engine, and answer
 * with the new events they decided on; the server validates those against the
 * history version and persists them under its fencing token. Activity results
 * and timer fires are recorded by the server as plain history events, after
 * which a new workflow task is queued and the worker's replay delivers them in
 * recorded order.
 */
public final class LazarusServer implements AutoCloseable {
  private record ActivityKey(String workflowId, long scheduledEventId) {}

  static final String WORKFLOW_QUEUE = "workflow-tasks";
  static final String ACTIVITY_QUEUE = "activities";

  /** Configuration; defaults are sensible for local use. */
  public static final class Options {
    public Store store;
    /** How many shards the database is divided into; fixed by the first server to use it. */
    public int shardCount = 1;
    /** The shards this server takes; null means all of them. */
    public Set<Integer> shards;
    public String owner = "lazarus-server";
    public Clock clock = new RealClock();
    public TaskQueue queue;
    public Duration workflowTaskLease = Duration.ofSeconds(10);
    public Duration activityLease = Duration.ofSeconds(30);
    public int defaultMaxAttempts = 3;
    /** Longest one attempt may hold its lease, however often it heartbeats; null means no limit. */
    public Duration attemptTimeout;
    /** Every call must carry this token; null admits everyone. See {@link TokenAuth}. */
    public String authToken;
    public Duration retryBackoff = Duration.ofSeconds(1);
    public Duration pollWait = Duration.ofSeconds(1);
    public Duration timerPoll = Duration.ofMillis(50);
    public Duration sweepEvery = Duration.ofSeconds(5);
    public Consumer<String> log = s -> {};
  }

  private final Options o;
  private final NavigableMap<Integer, Long> fences = new TreeMap<>(); // fixed after construction
  private final Set<Integer> lost = ConcurrentHashMap.newKeySet(); // shards another server has taken
  private final TaskQueue queue;
  private final AtomicBoolean closed = new AtomicBoolean();
  private final Map<String, Instant> attemptDeadlines = new ConcurrentHashMap<>(); // lease token -> cut-off
  private final Map<ActivityKey, Instant> exhaustionDeadlines = new ConcurrentHashMap<>();
  private final TokenAuth auth;
  private final Metrics metrics = new Metrics();
  private final Thread background;

  /**
   * Takes its shards (each with a new, higher fencing token: any previous owner of that shard becomes
   * a zombie for it) and re-queues all work they hold.
   */
  public LazarusServer(Options o) {
    if (o.store == null) throw new IllegalArgumentException("Options.store is required");
    this.o = o;
    // Everything that can be wrong is checked before this server takes a shard from another.
    this.auth = o.authToken == null ? null : new TokenAuth(o.authToken);
    NavigableSet<Integer> mine = shardsToTake(o);
    int recorded = o.store.claimShardCount(o.shardCount);
    if (recorded != o.shardCount) {
      throw new IllegalStateException("this database has " + recorded + " shard(s), not " + o.shardCount);
    }
    for (int shard : mine) {
      fences.put(shard, o.store.acquireFence(shard, o.owner));
      o.log.accept("acquired shard " + shard + " with fencing token " + fences.get(shard));
    }
    // Tokens must differ between a server and its replacement: a shard and its fence are never reused.
    // A caller that supplies its own queue must see to that itself.
    this.queue = o.queue != null ? o.queue
        : new MemoryQueue(o.clock, QueueFaults.NONE, fences.firstKey() + "." + fences.firstEntry().getValue() + "-");
    recover();
    this.background = Thread.ofPlatform().daemon().name("lazarus-background").unstarted(this::backgroundLoop);
    this.background.start();
  }

  private static NavigableSet<Integer> shardsToTake(Options o) {
    if (o.shardCount < 1 || o.shardCount > Sharding.MAX_SHARDS) throw new IllegalArgumentException("shardCount out of range: " + o.shardCount);
    NavigableSet<Integer> mine = new TreeSet<>();
    if (o.shards == null) {
      for (int i = 0; i < o.shardCount; i++) mine.add(i);
    } else {
      mine.addAll(o.shards);
    }
    if (mine.isEmpty() || mine.first() < 0 || mine.last() >= o.shardCount) {
      throw new IllegalArgumentException("shards " + mine + " do not fit " + o.shardCount + " shard(s)");
    }
    return mine;
  }

  /** The fencing token held for the lowest of this server's shards. */
  public long fence() { return fences.firstEntry().getValue(); }

  /** Adds both services to a gRPC server builder. */
  public void register(ServerBuilder<?> b) {
    b.addService(frontend());
    b.addService(workerService());
  }

  public BindableService frontend() { return secured(new Frontend()); }

  public BindableService workerService() { return secured(new Worker()); }

  private BindableService secured(BindableService service) {
    return auth == null ? service : () -> ServerInterceptors.intercept(service, auth);
  }

  @Override public void close() {
    closed.set(true);
    background.interrupt();
  }

  // ---------------------------------------------------------- plumbing

  private Instant now() { return o.clock.now(); }

  /** This server's metrics in the Prometheus text format. */
  public String renderMetrics() {
    Map<String, String[]> gauges = new LinkedHashMap<>();
    gauges.put("lazarus_queue_tasks", new String[] {"Tasks waiting, leased or backing off.",
        "{queue=\"workflow\"} " + queue.depth(WORKFLOW_QUEUE), "{queue=\"activity\"} " + queue.depth(ACTIVITY_QUEUE)});
    List<String> fenced = new ArrayList<>(List.of("1 once a write was rejected because another server owns the shard."));
    List<String> tokens = new ArrayList<>(List.of("The fencing token this server holds for the shard."));
    fences.forEach((shard, fence) -> {
      fenced.add("{shard=\"" + shard + "\"} " + (lost.contains(shard) ? 1 : 0));
      tokens.add("{shard=\"" + shard + "\"} " + fence);
    });
    gauges.put("lazarus_server_fenced", fenced.toArray(String[]::new));
    gauges.put("lazarus_fencing_token", tokens.toArray(String[]::new));
    return metrics.render(gauges);
  }

  private int shardOf(String wfId) { return Sharding.of(wfId, o.shardCount); }

  private void markStale(int shard) {
    if (lost.add(shard)) {
      o.log.accept("fencing token " + fences.get(shard) + " was rejected: another server owns shard " + shard
          + "; this server will refuse work for it");
    }
  }

  private boolean allLost() { return lost.size() == fences.size(); }

  private void forgetExhaustionDeadlines(String wfId, List<Event> events) {
    if (events.isEmpty()) return;
    if (events.get(events.size() - 1).type().isTerminal()) {
      exhaustionDeadlines.keySet().removeIf(key -> key.workflowId().equals(wfId));
      return;
    }
    for (Event event : events) {
      long scheduledId = switch (event.type()) {
        case ACTIVITY_COMPLETED -> event.activityCompleted().scheduledEventId();
        case ACTIVITY_FAILED -> event.activityFailed().scheduledEventId();
        default -> 0;
      };
      if (scheduledId != 0) exhaustionDeadlines.remove(new ActivityKey(wfId, scheduledId));
    }
  }

  private void append(String wfId, long version, List<Event> events) {
    int shard = shardOf(wfId);
    try {
      long began = System.nanoTime();
      try {
        o.store.appendEvents(shard, fences.get(shard), wfId, version, events);
      } catch (StoreException e) {
        metrics.appendFailed(e);
        throw e;
      } finally {
        metrics.appendTook(System.nanoTime() - began);
      }
      metrics.appended(events);
      forgetExhaustionDeadlines(wfId, events);
    } catch (StoreException.StaleFence e) {
      markStale(shard);
      throw e;
    }
  }

  private void guard() {
    if (allLost()) throw Status.FAILED_PRECONDITION.withDescription("this server no longer owns the shard").asRuntimeException();
  }

  /** Refuses a call about a workflow this server must not write to. */
  private void guard(String wfId) {
    int shard = shardOf(wfId);
    if (!fences.containsKey(shard)) {
      throw Status.FAILED_PRECONDITION.withDescription("shard " + shard + " is not served here").asRuntimeException();
    }
    if (lost.contains(shard)) throw Status.FAILED_PRECONDITION.withDescription("this server no longer owns the shard").asRuntimeException();
  }

  /** Open workflows on the shards this server still owns. */
  private List<String> openWorkflowIds() {
    List<String> ids = new ArrayList<>();
    for (int shard : fences.keySet()) if (!lost.contains(shard)) ids.addAll(o.store.listOpenWorkflowIds(shard));
    return ids;
  }

  private static StatusRuntimeException toStatus(StoreException e) {
    if (e instanceof StoreException.StaleFence) return Status.FAILED_PRECONDITION.withDescription("this server no longer owns the shard").asRuntimeException();
    if (e instanceof StoreException.VersionConflict) return Status.ABORTED.withDescription("history changed concurrently; replay again").asRuntimeException();
    if (e instanceof StoreException.NotFound) return Status.NOT_FOUND.withDescription("workflow not found").asRuntimeException();
    if (e instanceof StoreException.WorkflowClosed) return Status.FAILED_PRECONDITION.withDescription("workflow already closed").asRuntimeException();
    if (e instanceof StoreException.InvalidEvents) return Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException();
    return Status.UNAVAILABLE.withDescription(e.getMessage()).asRuntimeException();
  }

  /** Runs a unary handler, mapping every failure to the right gRPC status. */
  private static <T> void reply(StreamObserver<T> out, Supplier<T> work) {
    try {
      T value = work.get();
      out.onNext(value);
      out.onCompleted();
    } catch (StatusRuntimeException e) {
      out.onError(e);
    } catch (StoreException e) {
      out.onError(toStatus(e));
    } catch (RuntimeException e) {
      out.onError(Status.INTERNAL.withDescription(e.toString()).asRuntimeException());
    }
  }

  /** Extends an activity lease, never past the attempt's deadline; false if it is no longer held. */
  private boolean extendLease(String token) {
    Duration extend = o.activityLease;
    Instant deadline = attemptDeadlines.get(token);
    if (deadline != null) {
      Duration left = Duration.between(o.clock.now(), deadline);
      if (!left.isPositive()) return false;
      if (left.compareTo(extend) < 0) extend = left;
    }
    try {
      queue.heartbeat(ACTIVITY_QUEUE, token, extend);
      return true;
    } catch (LeaseExpiredException e) {
      return false;
    }
  }

  private static boolean terminal(List<Event> h) { return !h.isEmpty() && h.get(h.size() - 1).type().isTerminal(); }

  /** Whether history holds exactly these events after {@code version}; matching ids alone could be another writer's. */
  private static boolean contains(List<Event> h, long version, List<Event> events) {
    if (h.size() < version + events.size()) return false;
    for (int i = 0; i < events.size(); i++) {
      if (!EventCodec.toJson(h.get((int) version + i)).equals(EventCodec.toJson(events.get(i)))) return false;
    }
    return true;
  }

  private static dev.lazarus.api.Event toPb(Event ev) {
    return dev.lazarus.api.Event.newBuilder().setEventId(ev.eventId()).setType(ev.type().name())
        .setJson(ByteString.copyFromUtf8(EventCodec.toJson(ev))).build();
  }

  private static Set<Long> resolved(List<Event> h) {
    Set<Long> out = new HashSet<>();
    for (Event e : h) {
      if (e.type() == EventType.ACTIVITY_COMPLETED) out.add(e.activityCompleted().scheduledEventId());
      if (e.type() == EventType.ACTIVITY_FAILED) out.add(e.activityFailed().scheduledEventId());
    }
    return out;
  }

  private void enqueueWorkflowTask(String wfId) { queue.enqueue(WORKFLOW_QUEUE, wfId, wfId.getBytes(java.nio.charset.StandardCharsets.UTF_8)); }

  /** Idempotent: the sweep and a decision response may both publish the same activity. */
  private void enqueueActivity(String wfId, Event scheduled) {
    Event.ActivityScheduled a = scheduled.activityScheduled();
    queue.enqueueIfAbsent(ACTIVITY_QUEUE, wfId, new TaskPayload(wfId, scheduled.eventId(), a.activityType(), a.input(), a.maxAttempts()).encode());
  }

  /**
   * After a restart or failover the in-memory queues are empty, but history
   * says exactly what is still outstanding: re-queue it all.
   */
  private void recover() {
    List<String> ids = openWorkflowIds();
    for (String id : ids) {
      List<Event> h = o.store.getHistory(id);
      enqueueWorkflowTask(id);
      Set<Long> done = resolved(h);
      for (Event e : h) if (e.type() == EventType.ACTIVITY_SCHEDULED && !done.contains(e.eventId())) enqueueActivity(id, e);
    }
    o.log.accept("recovered " + ids.size() + " open workflow(s)");
  }

  /** Safety net for a publish lost between "persisted" and "enqueued". */
  private void sweepOrphans() {
    final int pageSize = 256;
    for (int shard : fences.keySet()) {
      if (lost.contains(shard)) continue;
      String afterWorkflow = null;
      long afterEvent = 0;
      try {
        while (true) {
          List<Store.ScheduledActivity> page = o.store.listUnresolvedActivities(shard, afterWorkflow, afterEvent, pageSize);
          for (Store.ScheduledActivity pending : page) enqueueActivity(pending.workflowId(), pending.event());
          if (page.size() < pageSize) break;
          Store.ScheduledActivity last = page.get(page.size() - 1);
          afterWorkflow = last.workflowId();
          afterEvent = last.event().eventId();
        }
      } catch (StoreException ignored) {
        // A later sweep retries this bounded indexed query.
      }
    }
  }

  /**
   * The durable timer service. It owns no state: timers are TimerStarted
   * events in history, so a restart loses nothing.
   */
  /** A passed deadline needs no memory: the lease it capped has lapsed with it. */
  private void forgetPassedDeadlines() {
    Instant now = o.clock.now();
    attemptDeadlines.values().removeIf(d -> d.isBefore(now));
  }

  private void fireDueTimers() {
    Instant now = now();
    for (String id : openWorkflowIds()) {
      List<Event> h;
      try {
        h = o.store.getHistory(id);
      } catch (StoreException e) {
        continue;
      }
      Set<Long> ended = new HashSet<>();
      for (Event e : h) {
        if (e.type() == EventType.TIMER_FIRED) ended.add(e.timerFired().startedEventId());
        if (e.type() == EventType.TIMER_CANCELLED) ended.add(e.timerCancelled().startedEventId());
      }
      for (Event e : h) {
        if (e.type() != EventType.TIMER_STARTED || ended.contains(e.eventId()) || e.timerStarted().fireTime().isAfter(now)) continue;
        try {
          append(id, h.size(), List.of(Event.timerFired(h.size() + 1L, now, new Event.TimerFired(e.eventId()))));
          enqueueWorkflowTask(id);
        } catch (StoreException.StaleFence ignored) {
          // zombie: the new owner fires it
        } catch (StoreException fault) {
          // A lost race or a fault. The append may have committed, and then no later scan would
          // see this timer as due, so queue the workflow task now. A spurious one is harmless.
          enqueueWorkflowTask(id);
        }
        break; // history changed; revisit this workflow on the next scan
      }
    }
  }

  private void backgroundLoop() {
    long lastSweep = System.nanoTime();
    while (!closed.get()) {
      try {
        Thread.sleep(o.timerPoll.toMillis());
        if (allLost()) continue;
        fireDueTimers();
        if (System.nanoTime() - lastSweep >= o.sweepEvery.toNanos()) {
          forgetPassedDeadlines();
          sweepOrphans();
          lastSweep = System.nanoTime();
        }
      } catch (InterruptedException e) {
        return;
      } catch (RuntimeException e) {
        // a transient store failure must not kill the timer service; it retries next tick
      }
    }
  }

  private enum Outcome { RETRY, RECORDED }

  /**
   * Appends an activity's completion or terminal failure. Idempotent: a
   * duplicate delivery, a late result for a finished workflow, or an earlier
   * append whose ack was lost all come back RECORDED instead of adding a second event.
   */
  private Outcome recordActivityOutcome(String wfId, long scheduledId, byte[] result, String failure) {
    for (int attempt = 0; attempt < 5; attempt++) {
      List<Event> h;
      try {
        h = o.store.getHistory(wfId);
      } catch (StoreException.NotFound e) {
        return Outcome.RECORDED;
      } catch (StoreException e) {
        continue;
      }
      if (terminal(h) || resolved(h).contains(scheduledId)) {
        exhaustionDeadlines.remove(new ActivityKey(wfId, scheduledId));
        return Outcome.RECORDED;
      }
      long id = h.size() + 1L;
      Event ev = failure != null
          ? Event.activityFailed(id, now(), new Event.ActivityFailed(scheduledId, failure))
          : Event.activityCompleted(id, now(), new Event.ActivityCompleted(scheduledId, result));
      try {
        append(wfId, h.size(), List.of(ev));
        exhaustionDeadlines.remove(new ActivityKey(wfId, scheduledId));
        return Outcome.RECORDED;
      } catch (StoreException.StaleFence e) {
        return Outcome.RETRY;
      } catch (StoreException e) {
        // Version conflict or an ambiguous failure: loop. The next iteration re-reads history and,
        // if our append actually landed, reports RECORDED.
      }
    }
    return Outcome.RETRY;
  }

  /** Long-polls a queue: the next task, or empty once pollWait elapses with nothing available. */
  private Optional<Task> poll(String queueName, Duration lease) {
    long deadline = System.nanoTime() + o.pollWait.toNanos();
    while (true) {
      guard();
      Optional<Task> t = queue.poll(queueName, lease);
      if (t.isPresent()) {
        int shard = shardOf(t.get().workflowId());
        Long fence = fences.get(shard);
        if (fence == null) {
          nack(queueName, t.get().token());
          throw Status.FAILED_PRECONDITION.withDescription("shard " + shard + " is not served here").asRuntimeException();
        }
        if (lost.contains(shard)) {
          ack(queueName, t.get().token()); // its new owner has queued it again from history
          continue;
        }
        try {
          if (o.store.currentFence(shard) != fence) {
            markStale(shard);
            ack(queueName, t.get().token()); // its new owner has queued it again from history
            continue;
          }
        } catch (StoreException e) {
          nack(queueName, t.get().token());
          throw e;
        }
        return t;
      }
      if (System.nanoTime() >= deadline || Context.current().isCancelled()) return Optional.empty();
      try {
        Thread.sleep(10);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return Optional.empty();
      }
    }
  }

  private void ack(String q, String token) {
    try { queue.ack(q, token); } catch (LeaseExpiredException ignored) { /* lapsed: redelivery is harmless */ }
  }

  private void nack(String q, String token) {
    try { queue.nack(q, token); } catch (LeaseExpiredException ignored) { /* lapsed */ }
  }

  // ------------------------------------------------------------ Frontend

  private final class Frontend extends FrontendGrpc.FrontendImplBase {
    @Override public void startWorkflow(StartWorkflowRequest req, StreamObserver<StartWorkflowResponse> out) {
      reply(out, () -> {
        if (req.getWorkflowId().isEmpty() || req.getWorkflowType().isEmpty()) {
          throw Status.INVALID_ARGUMENT.withDescription("workflow_id and workflow_type are required").asRuntimeException();
        }
        guard(req.getWorkflowId());
        Event start = Execution.startedEvent(req.getWorkflowId(), req.getWorkflowType(), req.getInput().toByteArray(), now());
        try {
          append(req.getWorkflowId(), 0, List.of(start));
        } catch (StoreException.VersionConflict e) {
          // Possibly a retry of a start whose ack was lost before its task was queued.
          queue.enqueueIfAbsent(WORKFLOW_QUEUE, req.getWorkflowId(), req.getWorkflowId().getBytes(java.nio.charset.StandardCharsets.UTF_8));
          throw Status.ALREADY_EXISTS.withDescription("workflow already exists").asRuntimeException();
        } catch (StoreException.Unavailable e) {
          // The start may have committed with its ack lost: if history exists, it did.
          try {
            if (o.store.getHistory(req.getWorkflowId()).isEmpty()) throw e;
          } catch (StoreException again) {
            throw e;
          }
        }
        enqueueWorkflowTask(req.getWorkflowId());
        return StartWorkflowResponse.getDefaultInstance();
      });
    }

    @Override public void describeWorkflow(DescribeWorkflowRequest req, StreamObserver<DescribeWorkflowResponse> out) {
      reply(out, () -> {
        List<Event> h = o.store.getHistory(req.getWorkflowId());
        DescribeWorkflowResponse.Builder b = DescribeWorkflowResponse.newBuilder()
            .setStatus(WorkflowStatus.WORKFLOW_STATUS_RUNNING).setHistoryLength(h.size());
        Event last = h.get(h.size() - 1);
        if (last.type() == EventType.WORKFLOW_COMPLETED) {
          b.setStatus(WorkflowStatus.WORKFLOW_STATUS_COMPLETED);
          if (last.workflowCompleted().result() != null) b.setResult(ByteString.copyFrom(last.workflowCompleted().result()));
        } else if (last.type() == EventType.WORKFLOW_FAILED) {
          b.setStatus(WorkflowStatus.WORKFLOW_STATUS_FAILED).setFailure(last.workflowFailed().error());
        }
        return b.build();
      });
    }

    @Override public void getHistory(GetHistoryRequest req, StreamObserver<GetHistoryResponse> out) {
      reply(out, () -> {
        GetHistoryResponse.Builder b = GetHistoryResponse.newBuilder();
        for (Event e : o.store.getHistory(req.getWorkflowId())) b.addEvents(toPb(e));
        return b.build();
      });
    }
  }

  // ------------------------------------------------------------- Worker

  private final class Worker extends WorkerServiceGrpc.WorkerServiceImplBase {
    @Override public void pollWorkflowTask(PollRequest req, StreamObserver<WorkflowTask> out) {
      reply(out, () -> {
        while (true) {
          Optional<Task> polled = poll(WORKFLOW_QUEUE, o.workflowTaskLease);
          if (polled.isEmpty()) return WorkflowTask.newBuilder().setHasTask(false).build();
          Task t = polled.get();
          List<Event> h;
          try {
            h = o.store.getHistory(t.workflowId());
          } catch (StoreException.NotFound e) {
            ack(WORKFLOW_QUEUE, t.token());
            continue;
          } catch (StoreException e) {
            nack(WORKFLOW_QUEUE, t.token());
            throw e;
          }
          if (terminal(h)) {
            ack(WORKFLOW_QUEUE, t.token()); // nothing left to decide
            continue;
          }
          Event.WorkflowStarted s = h.get(0).workflowStarted();
          WorkflowTask.Builder b = WorkflowTask.newBuilder().setHasTask(true).setToken(t.token())
              .setWorkflowId(t.workflowId()).setWorkflowType(s.workflowType());
          if (s.input() != null) b.setInput(ByteString.copyFrom(s.input()));
          for (Event e : h) b.addHistory(toPb(e));
          return b.build();
        }
      });
    }

    @Override public void respondWorkflowTask(RespondWorkflowTaskRequest req, StreamObserver<Empty> out) {
      reply(out, () -> {
        guard(req.getWorkflowId());
        List<Event> events = new ArrayList<>();
        for (dev.lazarus.api.Event pe : req.getNewEventsList()) {
          try {
            events.add(EventCodec.fromJson(pe.getJson().toByteArray()));
          } catch (IllegalArgumentException e) {
            throw Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException();
          }
        }
        try {
          try {
            append(req.getWorkflowId(), req.getExpectedVersion(), events);
          } catch (StoreException.Unavailable e) {
            // Ambiguous: the write may have committed. If history now ends with exactly our events, it did.
            boolean landed = false;
            if (!events.isEmpty()) {
              try {
                List<Event> h = o.store.getHistory(req.getWorkflowId());
                landed = contains(h, req.getExpectedVersion(), events);
              } catch (StoreException ignored) {
                // still unknown: report the original failure
              }
            }
            if (!landed) throw e;
          }
        } catch (StoreException.VersionConflict e) {
          nack(WORKFLOW_QUEUE, req.getToken()); // history moved on: redeliver so a fresh replay sees it
          throw e;
        }
        ack(WORKFLOW_QUEUE, req.getToken());
        for (Event ev : events) if (ev.type() == EventType.ACTIVITY_SCHEDULED) enqueueActivity(req.getWorkflowId(), ev);
        return Empty.getDefaultInstance();
      });
    }

    @Override public void pollActivityTask(PollRequest req, StreamObserver<ActivityTask> out) {
      reply(out, () -> {
        while (true) {
          Optional<Task> polled = poll(ACTIVITY_QUEUE, o.activityLease);
          if (polled.isEmpty()) return ActivityTask.newBuilder().setHasTask(false).build();
          Task t = polled.get();
          TaskPayload p;
          try {
            p = TaskPayload.decode(t.payload());
          } catch (IllegalArgumentException e) {
            ack(ACTIVITY_QUEUE, t.token()); // undecodable: unrecoverable
            continue;
          }
          List<Event> h;
          try {
            h = o.store.getHistory(p.workflowId());
          } catch (StoreException.NotFound e) {
            ack(ACTIVITY_QUEUE, t.token());
            continue;
          } catch (StoreException e) {
            nack(ACTIVITY_QUEUE, t.token());
            throw e;
          }
          if (terminal(h) || resolved(h).contains(p.scheduledEventId())) {
            // The outcome may have committed without its workflow task ever being queued.
            if (!terminal(h)) enqueueWorkflowTask(p.workflowId());
            ack(ACTIVITY_QUEUE, t.token()); // late or duplicate delivery
            continue;
          }
          int limit = p.maxAttempts() > 0 ? p.maxAttempts() : o.defaultMaxAttempts;
          int attempt;
          try {
            int used = o.store.attemptCount(p.workflowId(), p.scheduledEventId());
            if (used >= limit) {
              // The last attempt may have been handed out by the previous server and still be
              // running. Start its reporting grace when this server first observes exhaustion;
              // startup and recovery delay must not consume the worker's lease window.
              ActivityKey key = new ActivityKey(p.workflowId(), p.scheduledEventId());
              Instant now = o.clock.now();
              Instant deadline = exhaustionDeadlines.computeIfAbsent(key, ignored -> now.plus(o.activityLease));
              Duration grace = Duration.between(now, deadline);
              if (grace.isPositive()) {
                queue.nackAfter(ACTIVITY_QUEUE, t.token(), grace);
                continue;
              }
              // Poison pill: handed out as often as allowed (workers keep dying on it).
              Outcome oc = recordActivityOutcome(p.workflowId(), p.scheduledEventId(), null, ActivityWorker.EXHAUSTED_MESSAGE);
              if (oc != Outcome.RETRY) {
                metrics.exhausted();
                ack(ACTIVITY_QUEUE, t.token());
                enqueueWorkflowTask(p.workflowId());
              }
              continue;
            }
            // Persist before acting. If this is Unavailable it may have counted, so the task is
            // not handed out: an attempt can be lost this way, never gained.
            int shard = shardOf(p.workflowId());
            attempt = o.store.recordAttempt(shard, fences.get(shard), p.workflowId(), p.scheduledEventId(), t.token());
          } catch (StoreException.StaleFence e) {
            markStale(shardOf(p.workflowId()));
            throw e;
          } catch (StoreException.WorkflowClosed e) {
            ack(ACTIVITY_QUEUE, t.token());
            continue;
          }
          if (o.attemptTimeout != null) attemptDeadlines.put(t.token(), o.clock.now().plus(o.attemptTimeout));
          ActivityTask.Builder b = ActivityTask.newBuilder().setHasTask(true).setToken(t.token()).setWorkflowId(p.workflowId())
              .setScheduledEventId(p.scheduledEventId()).setActivityType(p.activityType())
              .setAttempt(attempt).setMaxAttempts(limit);
          if (p.input() != null) b.setInput(ByteString.copyFrom(p.input()));
          // The store calls took time out of the lease: restart it, capped by the attempt timeout.
          if (!extendLease(t.token())) continue;
          metrics.attempt(attempt);
          return b.build();
        }
      });
    }

    @Override public void respondActivityCompleted(RespondActivityCompletedRequest req, StreamObserver<Empty> out) {
      reply(out, () -> {
        guard(req.getWorkflowId());
        Outcome oc = recordActivityOutcome(req.getWorkflowId(), req.getScheduledEventId(), req.getResult().toByteArray(), null);
        if (oc == Outcome.RETRY) throw Status.UNAVAILABLE.withDescription("could not record the activity outcome").asRuntimeException();
        ack(ACTIVITY_QUEUE, req.getToken());
        enqueueWorkflowTask(req.getWorkflowId()); // RESOLVED too: our own append may have lost its ack
        return Empty.getDefaultInstance();
      });
    }

    @Override public void respondActivityFailed(RespondActivityFailedRequest req, StreamObserver<Empty> out) {
      reply(out, () -> {
        guard(req.getWorkflowId());
        List<Event> h = o.store.getHistory(req.getWorkflowId());
        int limit = o.defaultMaxAttempts;
        for (Event e : h) {
          if (e.type() == EventType.ACTIVITY_SCHEDULED && e.eventId() == req.getScheduledEventId() && e.activityScheduled().maxAttempts() > 0) {
            limit = e.activityScheduled().maxAttempts();
          }
        }
        // Only the current lease holder may fail an attempt: a late report from an earlier one
        // must not declare failure while a newer attempt is running.
        boolean leaseHeld = extendLease(req.getToken());
        int n = o.store.attemptCount(req.getWorkflowId(), req.getScheduledEventId());
        if (!leaseHeld && (n < limit || !o.store.isCurrentAttempt(req.getWorkflowId(), req.getScheduledEventId(), req.getToken()))) {
          throw Status.NOT_FOUND.withDescription("lease expired").asRuntimeException();
        }
        if (n < limit) {
          Duration backoff = o.retryBackoff.multipliedBy(1L << Math.min(Math.max(n - 1, 0), 6));
          try {
            queue.nackAfter(ACTIVITY_QUEUE, req.getToken(), backoff);
          } catch (LeaseExpiredException e) {
            throw Status.NOT_FOUND.withDescription("lease expired").asRuntimeException();
          }
          return Empty.getDefaultInstance();
        }
        Outcome oc = recordActivityOutcome(req.getWorkflowId(), req.getScheduledEventId(), null, req.getError());
        if (oc == Outcome.RETRY) throw Status.UNAVAILABLE.withDescription("could not record the activity outcome").asRuntimeException();
        ack(ACTIVITY_QUEUE, req.getToken());
        enqueueWorkflowTask(req.getWorkflowId()); // RESOLVED too: our own append may have lost its ack
        return Empty.getDefaultInstance();
      });
    }

    @Override public void recordActivityHeartbeat(HeartbeatRequest req, StreamObserver<Empty> out) {
      reply(out, () -> {
        if (!extendLease(req.getToken())) throw Status.NOT_FOUND.withDescription("lease expired or unknown token").asRuntimeException();
        return Empty.getDefaultInstance();
      });
    }
  }
}

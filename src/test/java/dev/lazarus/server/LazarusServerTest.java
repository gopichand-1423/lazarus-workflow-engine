package dev.lazarus.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import dev.lazarus.activity.ActivityRegistry;
import dev.lazarus.api.ActivityTask;
import dev.lazarus.api.DescribeWorkflowRequest;
import dev.lazarus.api.HeartbeatRequest;
import dev.lazarus.api.PollRequest;
import dev.lazarus.api.RespondActivityCompletedRequest;
import dev.lazarus.api.RespondActivityFailedRequest;
import dev.lazarus.api.RespondWorkflowTaskRequest;
import dev.lazarus.api.StartWorkflowRequest;
import dev.lazarus.api.WorkflowStatus;
import dev.lazarus.history.Event;
import dev.lazarus.history.EventCodec;
import dev.lazarus.history.EventType;
import dev.lazarus.sdk.ActivityRunner;
import dev.lazarus.sdk.LazarusClient;
import dev.lazarus.sdk.WorkflowWorker;
import dev.lazarus.storage.MemoryStore;
import dev.lazarus.storage.PostgresStore;
import dev.lazarus.storage.Store;
import dev.lazarus.storage.StoreException;
import dev.lazarus.storage.StoreFaults;
import dev.lazarus.workflow.WorkflowFn;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.NettyServerBuilder;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import java.util.stream.Stream;

/** Server behaviour that needs precisely placed storage faults or a precisely timed sweep. */
class LazarusServerTest {
  /** Commits the first append of {@code target}, then reports it as failed; can also black out later reads. */
  static final class AmbiguousStore implements Store {
    private final Store inner = new MemoryStore();
    private final EventType target;
    private final int failedReadsAfter;
    final AtomicInteger injected = new AtomicInteger();
    private final AtomicInteger readsToFail = new AtomicInteger();

    AmbiguousStore(EventType target, int failedReadsAfter) {
      this.target = target;
      this.failedReadsAfter = failedReadsAfter;
    }

    @Override public long acquireFence(int shard, String owner) { return inner.acquireFence(shard, owner); }
    @Override public long currentFence(int shard) { return inner.currentFence(shard); }
    @Override public List<String> listOpenWorkflowIds(int shard) { return inner.listOpenWorkflowIds(shard); }
    @Override public List<ScheduledActivity> listUnresolvedActivities(int shard, String after, long event, int limit) { return inner.listUnresolvedActivities(shard, after, event, limit); }
    @Override public int recordAttempt(int shard, long fence, String id, long scheduled) { return inner.recordAttempt(shard, fence, id, scheduled); }
    @Override public int recordAttempt(int shard, long fence, String id, long scheduled, String token) { return inner.recordAttempt(shard, fence, id, scheduled, token); }
    @Override public int attemptCount(String id, long scheduled) { return inner.attemptCount(id, scheduled); }
    @Override public boolean isCurrentAttempt(String id, long scheduled, String token) { return inner.isCurrentAttempt(id, scheduled, token); }
    @Override public int claimShardCount(int proposed) { return inner.claimShardCount(proposed); }

    @Override public void appendEvents(int shard, long fence, String id, long version, List<Event> events) {
      inner.appendEvents(shard, fence, id, version, events);
      if (events.stream().anyMatch(e -> e.type() == target) && injected.compareAndSet(0, 1)) {
        readsToFail.set(failedReadsAfter);
        throw new StoreException.Unavailable("injected: committed, ack lost");
      }
    }

    @Override public List<Event> getHistory(String id) {
      if (readsToFail.getAndUpdate(n -> Math.max(0, n - 1)) > 0) throw new StoreException.Unavailable("injected read failure");
      return inner.getHistory(id);
    }
  }

  /** Fails the first decision append WITHOUT committing it, after another writer has taken the same event id. */
  static final class OvertakenStore implements Store {
    private final Store inner = new MemoryStore();

    @Override public long acquireFence(int shard, String owner) { return inner.acquireFence(shard, owner); }
    @Override public long currentFence(int shard) { return inner.currentFence(shard); }
    @Override public List<String> listOpenWorkflowIds(int shard) { return inner.listOpenWorkflowIds(shard); }
    @Override public List<ScheduledActivity> listUnresolvedActivities(int shard, String after, long event, int limit) { return inner.listUnresolvedActivities(shard, after, event, limit); }
    @Override public int recordAttempt(int shard, long fence, String id, long scheduled) { return inner.recordAttempt(shard, fence, id, scheduled); }
    @Override public int recordAttempt(int shard, long fence, String id, long scheduled, String token) { return inner.recordAttempt(shard, fence, id, scheduled, token); }
    @Override public int attemptCount(String id, long scheduled) { return inner.attemptCount(id, scheduled); }
    @Override public boolean isCurrentAttempt(String id, long scheduled, String token) { return inner.isCurrentAttempt(id, scheduled, token); }
    @Override public int claimShardCount(int proposed) { return inner.claimShardCount(proposed); }
    @Override public List<Event> getHistory(String id) { return inner.getHistory(id); }

    @Override public void appendEvents(int shard, long fence, String id, long version, List<Event> events) {
      if (events.get(0).type() != EventType.ACTIVITY_SCHEDULED) {
        inner.appendEvents(shard, fence, id, version, events);
        return;
      }
      Event other = Event.timerFired(version + 1, Instant.now(), new Event.TimerFired(1));
      inner.appendEvents(shard, fence, id, version, List.of(other));
      throw new StoreException.Unavailable("injected: not committed");
    }
  }

  private final List<AutoCloseable> closer = new ArrayList<>();
  private final List<AutoCloseable> stores = new ArrayList<>();
  private LazarusClient client;

  private LazarusServer server;

  private void serve(Store store, Consumer<LazarusServer.Options> tune) throws Exception {
    LazarusServer.Options o = new LazarusServer.Options();
    o.store = store;
    o.pollWait = Duration.ofMillis(100);
    o.timerPoll = Duration.ofMillis(20);
    o.sweepEvery = Duration.ofMillis(100);
    o.activityLease = Duration.ofMillis(300);
    if (tune != null) tune.accept(o);
    LazarusServer core = new LazarusServer(o);
    server = core;
    NettyServerBuilder b = NettyServerBuilder.forPort(0);
    core.register(b);
    Server grpc = b.build().start();
    client = LazarusClient.connect("127.0.0.1", grpc.getPort());
    closer.add(core);
    closer.add(grpc::shutdownNow);
    closer.add(client);
  }

  private void workflowWorker(WorkflowFn fn) {
    WorkflowWorker w = new WorkflowWorker(client, "wf", Map.of("t", fn)).start();
    closer.add(w::stop);
  }

  private void activityRunner() {
    ActivityRunner r = new ActivityRunner(client, "act", new ActivityRegistry().register("Work", (a, in) -> in)).start();
    closer.add(r::stop);
  }

  private void start(String id) {
    client.frontend.startWorkflow(StartWorkflowRequest.newBuilder().setWorkflowId(id).setWorkflowType("t").build());
  }

  private void awaitCompleted(String id) throws InterruptedException {
    for (long end = System.nanoTime() + 5_000_000_000L; System.nanoTime() < end; Thread.sleep(20)) {
      try {
        var d = client.frontend.describeWorkflow(DescribeWorkflowRequest.newBuilder().setWorkflowId(id).build());
        if (d.getStatus() == WorkflowStatus.WORKFLOW_STATUS_COMPLETED) return;
      } catch (StatusRuntimeException ignored) {
        // injected read failure
      }
    }
    fail("workflow " + id + " is stuck");
  }

  @AfterEach void cleanup() throws Exception {
    for (int i = closer.size() - 1; i >= 0; i--) closer.get(i).close();
    for (int i = stores.size() - 1; i >= 0; i--) stores.get(i).close();
  }

  static Stream<String> backends() {
    String url = System.getenv("LAZARUS_PG_URL");
    return url == null || url.isBlank() ? Stream.of("memory") : Stream.of("memory", "postgres");
  }

  private Store newBackend(String backend) {
    if (backend.equals("memory")) return new MemoryStore();
    PostgresStore store = new PostgresStore(System.getenv("LAZARUS_PG_URL"));
    store.dropAll();
    store.migrate();
    stores.add(store);
    return store;
  }

  private static final WorkflowFn ONE_ACTIVITY = (ctx, in) -> ctx.executeActivity("Work", in).get(ctx);

  private static final WorkflowFn ONE_TIMER = (ctx, in) -> {
    ctx.newTimer(Duration.ofMillis(50)).get(ctx);
    return in;
  };

  /** Repeated sweeps must not give an activity that is still queued or leased a second queue entry. */
  @Test void sweepDoesNotDuplicateALeasedActivity() throws Exception {
    serve(new MemoryStore(), o -> {
      o.activityLease = Duration.ofSeconds(30);
      o.pollWait = Duration.ofMillis(10);
      o.sweepEvery = Duration.ofMillis(25);
    });
    workflowWorker(ONE_ACTIVITY);
    start("w");
    PollRequest poll = PollRequest.newBuilder().setWorkerId("p").build();
    ActivityTask first = ActivityTask.getDefaultInstance();
    for (long end = System.nanoTime() + 5_000_000_000L; !first.getHasTask() && System.nanoTime() < end; ) {
      first = client.worker.pollActivityTask(poll);
    }
    assertTrue(first.getHasTask());
    for (int sweepWindow = 0; sweepWindow < 8; sweepWindow++) {
      assertFalse(client.worker.pollActivityTask(poll).getHasTask(), "the leased activity was handed out a second time");
    }
  }

  private void completesDespite(EventType lostAck, int failedReads, WorkflowFn fn) throws Exception {
    AmbiguousStore store = new AmbiguousStore(lostAck, failedReads);
    serve(store, null);
    workflowWorker(fn);
    activityRunner();
    start("w");
    awaitCompleted("w");
    assertEquals(1, store.injected.get(), "the fault was never injected");
  }

  @Test void activityCompletionWithLostAckStillAdvancesTheWorkflow() throws Exception {
    completesDespite(EventType.ACTIVITY_COMPLETED, 0, ONE_ACTIVITY);
  }

  /** The outcome cannot even be re-read; the redelivered task finds it already recorded. */
  @Test void redeliveryAfterUnreadableOutcomeStillAdvancesTheWorkflow() throws Exception {
    completesDespite(EventType.ACTIVITY_COMPLETED, 5, ONE_ACTIVITY);
  }

  @Test void timerFireWithLostAckStillAdvancesTheWorkflow() throws Exception {
    completesDespite(EventType.TIMER_FIRED, 0, ONE_TIMER);
  }

  @Test void someoneElsesEventIsNotMistakenForOurLostDecision() throws Exception {
    serve(new OvertakenStore(), null);
    start("w");
    PollRequest poll = PollRequest.newBuilder().setWorkerId("p").build();
    var task = client.worker.pollWorkflowTask(poll);
    assertTrue(task.getHasTask());
    Event mine = Event.activityScheduled(2, Instant.now(), new Event.ActivityScheduled("a-2", "Work", new byte[0], 0));
    var request = RespondWorkflowTaskRequest.newBuilder().setToken(task.getToken()).setWorkflowId("w").setExpectedVersion(1)
        .addNewEvents(dev.lazarus.api.Event.newBuilder().setEventId(2).setType(mine.type().name())
            .setJson(ByteString.copyFromUtf8(EventCodec.toJson(mine))))
        .build();
    StatusRuntimeException e = assertThrows(StatusRuntimeException.class, () -> client.worker.respondWorkflowTask(request));
    assertEquals(Status.Code.UNAVAILABLE, e.getStatus().getCode());
    assertFalse(client.worker.pollActivityTask(poll).getHasTask(), "an activity that was never persisted got dispatched");
  }

  /** After a takeover, workers still hold the old server's lease tokens. */
  @Test void anOldServersLeaseTokenMeansNothingToTheNewOne() throws Exception {
    MemoryStore store = new MemoryStore();
    PollRequest poll = PollRequest.newBuilder().setWorkerId("p").build();
    serve(store, o -> o.sweepEvery = Duration.ofSeconds(30));
    workflowWorker(ONE_ACTIVITY);
    start("w");
    String old = pollActivity(poll).getToken();
    cleanup();
    closer.clear();
    serve(store, o -> o.activityLease = Duration.ofSeconds(30));
    // The same enqueue/poll sequence as the first server saw, so a bare counter would repeat the token.
    assertTrue(client.worker.pollWorkflowTask(poll).getHasTask());
    String fresh = pollActivity(poll).getToken();
    assertNotEquals(old, fresh);
    StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
        () -> client.worker.recordActivityHeartbeat(HeartbeatRequest.newBuilder().setToken(old).build()));
    assertEquals(Status.Code.NOT_FOUND, e.getStatus().getCode());
  }

  private double metric(String series) {
    return server.renderMetrics().lines().filter(l -> l.startsWith(series + " "))
        .mapToDouble(l -> Double.parseDouble(l.substring(series.length() + 1))).findFirst().orElseThrow();
  }

  @Test void metricsCountWhatHappened() throws Exception {
    serve(new MemoryStore(), null);
    assertEquals(0, metric("lazarus_workflows_started_total"));
    workflowWorker((ctx, in) -> {
      ctx.newTimer(Duration.ofMillis(20)).get(ctx);
      return ctx.executeActivity("Work", in).get(ctx);
    });
    activityRunner();
    start("w");
    awaitCompleted("w");
    assertEquals(1, metric("lazarus_workflows_started_total"));
    assertEquals(1, metric("lazarus_workflows_closed_total{status=\"completed\"}"));
    assertEquals(0, metric("lazarus_workflows_closed_total{status=\"failed\"}"));
    assertEquals(1, metric("lazarus_timers_fired_total"));
    assertEquals(1, metric("lazarus_activities_scheduled_total"));
    assertEquals(1, metric("lazarus_activities_closed_total{status=\"completed\"}"));
    assertEquals(1, metric("lazarus_activity_attempts_total"));
    assertEquals(0, metric("lazarus_activity_reattempts_total"));
    double appends = metric("lazarus_history_append_duration_seconds_count");
    assertEquals(appends, metric("lazarus_history_append_duration_seconds_bucket{le=\"+Inf\"}"));
    assertTrue(appends >= 4, "appends: " + appends);
    assertEquals(0, metric("lazarus_queue_tasks{queue=\"activity\"}"));
    assertEquals(0, metric("lazarus_server_fenced{shard=\"0\"}"));
  }

  @Test void metricsShowExhaustionAndAFencedServer() throws Exception {
    MemoryStore store = new MemoryStore();
    serve(store, o -> {
      o.defaultMaxAttempts = 2;
      o.activityLease = Duration.ofMillis(150);
    });
    workflowWorker(ONE_ACTIVITY);
    start("w");
    pollActivity(POLL);
    pollActivity(POLL);
    for (long end = System.nanoTime() + 5_000_000_000L; metric("lazarus_activities_exhausted_total") == 0; ) {
      assertTrue(System.nanoTime() < end);
      client.worker.pollActivityTask(POLL);
    }
    assertEquals(2, metric("lazarus_activity_attempts_total"));
    assertEquals(1, metric("lazarus_activity_reattempts_total"));
    store.acquireFence(0, "someone-else");
    assertThrows(StatusRuntimeException.class, () -> start("x"));
    assertEquals(1, metric("lazarus_server_fenced{shard=\"0\"}"));
    assertEquals(1, metric("lazarus_history_append_failures_total{reason=\"stale_fence\"}"));
  }

  @Test void metricsAreServedOverHttp() throws Exception {
    serve(new MemoryStore(), null);
    MetricsEndpoint endpoint = MetricsEndpoint.bind("127.0.0.1", 0).serve(server);
    closer.add(endpoint);
    HttpClient http = HttpClient.newHttpClient();
    String base = "http://127.0.0.1:" + endpoint.port();
    HttpResponse<String> ok = http.send(HttpRequest.newBuilder(URI.create(base + "/metrics")).build(), HttpResponse.BodyHandlers.ofString());
    assertEquals(200, ok.statusCode());
    assertEquals("text/plain; version=0.0.4; charset=utf-8", ok.headers().firstValue("content-type").orElseThrow());
    assertTrue(ok.body().contains("# TYPE lazarus_fencing_token gauge\nlazarus_fencing_token{shard=\"0\"} 1\n"), ok.body());
    assertEquals(404, http.send(HttpRequest.newBuilder(URI.create(base + "/metricsx")).build(), HttpResponse.BodyHandlers.discarding()).statusCode());
  }

  private static final PollRequest POLL = PollRequest.newBuilder().setWorkerId("p").build();

  private void takeOver(Store store, Consumer<LazarusServer.Options> tune) throws Exception {
    cleanup();
    closer.clear();
    serve(store, tune);
  }

  private static boolean has(Store store, EventType type) {
    return store.getHistory("w").stream().anyMatch(e -> e.type() == type);
  }

  private void heartbeat(String token) {
    client.worker.recordActivityHeartbeat(HeartbeatRequest.newBuilder().setToken(token).build());
  }

  private void complete(ActivityTask t) {
    client.worker.respondActivityCompleted(RespondActivityCompletedRequest.newBuilder()
        .setToken(t.getToken()).setWorkflowId(t.getWorkflowId()).setScheduledEventId(t.getScheduledEventId()).build());
  }

  private void reportFailure(ActivityTask t) {
    reportFailure(t, "boom");
  }

  private void reportFailure(ActivityTask t, String message) {
    client.worker.respondActivityFailed(RespondActivityFailedRequest.newBuilder()
        .setToken(t.getToken()).setWorkflowId(t.getWorkflowId()).setScheduledEventId(t.getScheduledEventId()).setError(message).build());
  }

  /** Attempts and the final worker report stay accurate when a replacement server recovers the activity. */
  @ParameterizedTest @MethodSource("backends")
  void takeoverPreservesAttemptNumberAndFailureReport(String backend) throws Exception {
    Store store = newBackend(backend);
    Consumer<LazarusServer.Options> two = o -> {
      o.defaultMaxAttempts = 2;
      o.activityLease = Duration.ofMillis(150);
    };
    serve(store, two);
    workflowWorker(ONE_ACTIVITY);
    start("w");
    assertEquals(1, pollActivity(POLL).getAttempt());
    takeOver(store, two);
    ActivityTask second = pollActivity(POLL);
    assertEquals(2, second.getAttempt());
    reportFailure(second, "failure from recovered attempt 2");
    Event failed = store.getHistory("w").stream().filter(e -> e.type() == EventType.ACTIVITY_FAILED).findFirst().orElseThrow();
    assertEquals("failure from recovered attempt 2", failed.activityFailed().error());
    assertEquals(0, store.attemptCount("w", second.getScheduledEventId()), "resolved attempt count was not cleaned");
  }

  @ParameterizedTest @MethodSource("backends")
  void replacementAcceptsFailureFromTheStillCurrentLastAttempt(String backend) throws Exception {
    Store store = newBackend(backend);
    Consumer<LazarusServer.Options> one = o -> {
      o.defaultMaxAttempts = 1;
      o.activityLease = Duration.ofSeconds(2);
    };
    serve(store, one);
    workflowWorker(ONE_ACTIVITY);
    start("w");
    ActivityTask last = pollActivity(POLL);
    takeOver(store, one);

    reportFailure(last, "failure returned after server takeover");
    Event failed = store.getHistory("w").stream().filter(e -> e.type() == EventType.ACTIVITY_FAILED).findFirst().orElseThrow();
    assertEquals("failure returned after server takeover", failed.activityFailed().error());
    assertEquals(0, store.attemptCount("w", last.getScheduledEventId()));
  }

  @ParameterizedTest @MethodSource("backends")
  void takeoverGraceStartsWhenTheExhaustedAttemptIsFirstObserved(String backend) throws Exception {
    Store store = newBackend(backend);
    Duration lease = Duration.ofMillis(500);
    Consumer<LazarusServer.Options> one = o -> {
      o.defaultMaxAttempts = 1;
      o.activityLease = lease;
      o.pollWait = Duration.ofMillis(80);
    };
    serve(store, one);
    workflowWorker(ONE_ACTIVITY);
    start("w");
    assertEquals(1, pollActivity(POLL).getAttempt());

    takeOver(store, one);
    Thread.sleep(lease.toMillis() + 100); // startup and recovery used the old boot-relative grace period
    assertFalse(client.worker.pollActivityTask(POLL).getHasTask(), "the exhausted activity was handed out again");
    assertFalse(has(store, EventType.ACTIVITY_FAILED), "grace elapsed before this server first inspected the attempt");

    long end = System.nanoTime() + Duration.ofSeconds(3).toNanos();
    while (!has(store, EventType.ACTIVITY_FAILED) && System.nanoTime() < end) {
      client.worker.pollActivityTask(POLL);
      Thread.sleep(20);
    }
    assertTrue(has(store, EventType.ACTIVITY_FAILED), "the exhausted activity was never failed after its grace period");
  }

  @Test void ownershipReadFailureDoesNotDropADequeuedTask() throws Exception {
    AtomicInteger failed = new AtomicInteger();
    MemoryStore store = new MemoryStore(op -> op.equals("current_fence") && failed.compareAndSet(0, 1));
    serve(store, null);
    start("w");

    StatusRuntimeException unavailable = assertThrows(StatusRuntimeException.class,
        () -> client.worker.pollWorkflowTask(POLL));
    assertEquals(Status.Code.UNAVAILABLE, unavailable.getStatus().getCode());
    assertTrue(client.worker.pollWorkflowTask(POLL).getHasTask(), "task was not nacked after the ownership read failed");
  }

  /** The previous server's last attempt may still be running: it gets a lease period to report. */
  @Test void takeoverDoesNotFailALastAttemptThatIsStillRunning() throws Exception {
    MemoryStore store = new MemoryStore();
    Consumer<LazarusServer.Options> one = o -> {
      o.defaultMaxAttempts = 1;
      o.activityLease = Duration.ofSeconds(3);
    };
    serve(store, one);
    workflowWorker(ONE_ACTIVITY);
    start("w");
    ActivityTask running = pollActivity(POLL);
    takeOver(store, one);
    workflowWorker(ONE_ACTIVITY);
    for (int i = 0; i < 3; i++) assertFalse(client.worker.pollActivityTask(POLL).getHasTask());
    assertFalse(has(store, EventType.ACTIVITY_FAILED), "failed while the attempt could still be running");
    complete(running);
    awaitCompleted("w");
  }

  @Test void heartbeatsCannotExtendAnAttemptPastItsTimeout() throws Exception {
    serve(new MemoryStore(), o -> {
      o.activityLease = Duration.ofMillis(400);
      o.attemptTimeout = Duration.ofMillis(900);
    });
    workflowWorker(ONE_ACTIVITY);
    start("w");
    ActivityTask first = pollActivity(POLL);
    long begun = System.nanoTime();
    StatusRuntimeException refused = assertThrows(StatusRuntimeException.class, () -> {
      while (System.nanoTime() - begun < 5_000_000_000L) {
        heartbeat(first.getToken());
        Thread.sleep(50);
      }
    });
    assertEquals(Status.Code.NOT_FOUND, refused.getStatus().getCode());
    assertTrue(System.nanoTime() - begun > 600_000_000L, "cut off although heartbeats should have carried it past the lease");
    assertEquals(2, pollActivity(POLL).getAttempt());
  }

  /** A late failure report from a superseded attempt must not fail the one now running. */
  @Test void aSupersededAttemptCannotFailTheActivity() throws Exception {
    MemoryStore store = new MemoryStore();
    serve(store, o -> {
      o.defaultMaxAttempts = 2;
      o.activityLease = Duration.ofMillis(500);
    });
    workflowWorker(ONE_ACTIVITY);
    start("w");
    ActivityTask first = pollActivity(POLL);
    ActivityTask second = pollActivity(POLL);
    assertEquals(2, second.getAttempt());
    assertThrows(StatusRuntimeException.class, () -> reportFailure(first));
    assertFalse(has(store, EventType.ACTIVITY_FAILED));
    complete(second);
    awaitCompleted("w");
  }

  /** The count may or may not have been saved, so the attempt must not start. */
  @Test void noAttemptStartsUnlessItsCountWasConfirmed() throws Exception {
    AtomicInteger lost = new AtomicInteger();
    MemoryStore store = new MemoryStore(new StoreFaults() {
      @Override public boolean shouldFail(String op) { return false; }
      @Override public boolean shouldFailAfterCommit(String op) { return op.equals("attempt") && lost.compareAndSet(0, 1); }
    });
    serve(store, o -> o.activityLease = Duration.ofMillis(200));
    workflowWorker(ONE_ACTIVITY);
    start("w");
    StatusRuntimeException e = assertThrows(StatusRuntimeException.class, () -> pollActivity(POLL));
    assertEquals(Status.Code.UNAVAILABLE, e.getStatus().getCode());
    assertEquals(2, pollActivity(POLL).getAttempt(), "the unconfirmed attempt still counts");
  }

  private ActivityTask pollActivity(PollRequest poll) {
    ActivityTask t = ActivityTask.getDefaultInstance();
    for (long end = System.nanoTime() + 5_000_000_000L; !t.getHasTask() && System.nanoTime() < end; ) {
      t = client.worker.pollActivityTask(poll);
    }
    assertTrue(t.getHasTask(), "no activity task");
    return t;
  }

  /** The start committed but neither the ack nor the check got through; the client retries. */
  @Test void retriedStartAfterLostAckStillRunsTheWorkflow() throws Exception {
    AmbiguousStore store = new AmbiguousStore(EventType.WORKFLOW_STARTED, 1);
    serve(store, null);
    workflowWorker(ONE_TIMER);
    for (int i = 0; i < 2; i++) {
      try {
        start("w");
      } catch (StatusRuntimeException expected) {
        // first UNAVAILABLE, then ALREADY_EXISTS
      }
    }
    awaitCompleted("w");
    assertEquals(1, store.injected.get(), "the fault was never injected");
  }
}

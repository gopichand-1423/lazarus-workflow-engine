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
import dev.lazarus.storage.Store;
import dev.lazarus.storage.StoreException;
import dev.lazarus.workflow.WorkflowFn;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.NettyServerBuilder;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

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
  private LazarusClient client;

  private void serve(Store store, Consumer<LazarusServer.Options> tune) throws Exception {
    LazarusServer.Options o = new LazarusServer.Options();
    o.store = store;
    o.pollWait = Duration.ofMillis(100);
    o.timerPoll = Duration.ofMillis(20);
    o.sweepEvery = Duration.ofMillis(100);
    o.activityLease = Duration.ofMillis(300);
    if (tune != null) tune.accept(o);
    LazarusServer core = new LazarusServer(o);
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
  }

  private static final WorkflowFn ONE_ACTIVITY = (ctx, in) -> ctx.executeActivity("Work", in).get(ctx);

  private static final WorkflowFn ONE_TIMER = (ctx, in) -> {
    ctx.newTimer(Duration.ofMillis(50)).get(ctx);
    return in;
  };

  /** Repeated sweeps must not give an activity that is still queued or leased a second queue entry. */
  @Test void sweepDoesNotDuplicateALeasedActivity() throws Exception {
    serve(new MemoryStore(), o -> o.activityLease = Duration.ofSeconds(30));
    workflowWorker(ONE_ACTIVITY);
    start("w");
    PollRequest poll = PollRequest.newBuilder().setWorkerId("p").build();
    ActivityTask first = ActivityTask.getDefaultInstance();
    for (long end = System.nanoTime() + 5_000_000_000L; !first.getHasTask() && System.nanoTime() < end; ) {
      first = client.worker.pollActivityTask(poll);
    }
    assertTrue(first.getHasTask());
    Thread.sleep(500); // several sweeps while the lease is held
    assertFalse(client.worker.pollActivityTask(poll).getHasTask(), "the leased activity was handed out a second time");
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

package dev.lazarus.e2e;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import dev.lazarus.activity.ActivityRegistry;
import dev.lazarus.api.ActivityTask;
import dev.lazarus.api.DescribeWorkflowRequest;
import dev.lazarus.api.DescribeWorkflowResponse;
import dev.lazarus.api.GetHistoryRequest;
import dev.lazarus.api.PollRequest;
import dev.lazarus.api.StartWorkflowRequest;
import dev.lazarus.api.WorkflowStatus;
import dev.lazarus.api.WorkflowTask;
import dev.lazarus.history.Event;
import dev.lazarus.history.EventCodec;
import dev.lazarus.history.EventType;
import dev.lazarus.sdk.ActivityRunner;
import dev.lazarus.sdk.LazarusClient;
import dev.lazarus.sdk.WorkflowWorker;
import dev.lazarus.server.LazarusServer;
import dev.lazarus.storage.MemoryStore;
import dev.lazarus.storage.PostgresStore;
import dev.lazarus.storage.Store;
import dev.lazarus.storage.StoreException;
import dev.lazarus.workflow.ActivityFailure;
import dev.lazarus.workflow.ActivityOptions;
import dev.lazarus.workflow.WorkflowFn;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.NettyServerBuilder;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Runs the real gRPC server, worker SDK and client together over TCP with the
 * real clock, against both storage backends (PostgreSQL when LAZARUS_PG_URL is set).
 */
class E2ETest {
  // ------------------------------------------------------------- harness

  /** One running server (core + gRPC listener). */
  static final class Node implements AutoCloseable {
    final LazarusServer core;
    final Server grpc;
    final int port;
    private boolean stopped;

    Node(Store store, Consumer<LazarusServer.Options> tune) throws Exception {
      LazarusServer.Options o = new LazarusServer.Options();
      o.store = store;
      o.pollWait = Duration.ofMillis(150);
      o.timerPoll = Duration.ofMillis(20);
      o.sweepEvery = Duration.ofMillis(400);
      o.retryBackoff = Duration.ofMillis(50);
      if (tune != null) tune.accept(o);
      this.core = new LazarusServer(o);
      NettyServerBuilder b = NettyServerBuilder.forPort(0);
      core.register(b);
      this.grpc = b.build().start();
      this.port = grpc.getPort();
    }

    LazarusClient client(List<AutoCloseable> closer) {
      LazarusClient c = LazarusClient.connect("127.0.0.1", port);
      closer.add(c);
      return c;
    }

    @Override public synchronized void close() {
      if (stopped) return;
      stopped = true;
      core.close();
      grpc.shutdownNow();
    }
  }

  private final List<AutoCloseable> closer = new ArrayList<>();
  private final List<Runnable> stoppers = new ArrayList<>();

  @AfterEach void cleanup() throws Exception {
    for (Runnable r : stoppers) r.run();
    for (int i = closer.size() - 1; i >= 0; i--) closer.get(i).close();
    stoppers.clear();
    closer.clear();
  }

  static Stream<String> backends() {
    String u = System.getenv("LAZARUS_PG_URL");
    return u != null && !u.isBlank() ? Stream.of("memory", "postgres") : Stream.of("memory");
  }

  private Store newStore(String backend) {
    if (backend.equals("memory")) return new MemoryStore();
    PostgresStore s = new PostgresStore(System.getenv("LAZARUS_PG_URL"), 24);
    s.dropAll();
    s.migrate();
    closer.add(s);
    return s;
  }

  private Node node(Store store, Consumer<LazarusServer.Options> tune) throws Exception {
    Node n = new Node(store, tune);
    closer.add(n);
    return n;
  }

  private Runnable workers(Node n, Map<String, WorkflowFn> wfs, ActivityRegistry reg, int nWf, int nAct) {
    LazarusClient c = n.client(closer);
    List<Runnable> stops = new ArrayList<>();
    if (wfs != null && nWf > 0) {
      WorkflowWorker w = new WorkflowWorker(c, "wf", wfs, nWf, null).start();
      stops.add(w::stop);
    }
    if (reg != null && nAct > 0) {
      ActivityRunner r = new ActivityRunner(c, "act", reg, nAct, null).start();
      stops.add(r::stop);
    }
    Runnable stop = () -> stops.forEach(Runnable::run);
    stoppers.add(stop);
    return stop;
  }

  private static void start(LazarusClient c, String id, String type, String input) {
    c.frontend.startWorkflow(StartWorkflowRequest.newBuilder().setWorkflowId(id).setWorkflowType(type)
        .setInput(ByteString.copyFromUtf8(input)).build());
  }

  private static DescribeWorkflowResponse await(LazarusClient c, String id, WorkflowStatus want, Duration within) {
    long deadline = System.nanoTime() + within.toNanos();
    DescribeWorkflowResponse last = null;
    while (System.nanoTime() < deadline) {
      try {
        last = c.frontend.describeWorkflow(DescribeWorkflowRequest.newBuilder().setWorkflowId(id).build());
        if (last.getStatus() == want) return last;
      } catch (StatusRuntimeException ignored) {
        // not visible yet / server busy
      }
      sleep(20);
    }
    fail("workflow " + id + " did not reach " + want + " within " + within + " (last: " + last + ")");
    return null;
  }

  private static List<Event> history(LazarusClient c, String id) {
    List<Event> out = new ArrayList<>();
    for (dev.lazarus.api.Event pe : c.frontend.getHistory(GetHistoryRequest.newBuilder().setWorkflowId(id).build()).getEventsList()) {
      out.add(EventCodec.fromJson(pe.getJson().toByteArray()));
    }
    return out;
  }

  private static void sleep(long ms) {
    try {
      Thread.sleep(ms);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static String str(DescribeWorkflowResponse r) { return r.getResult().toStringUtf8(); }

  // ----------------------------------------------------------- workflows

  /** activity, then a durable 150ms timer, then an activity with 5 attempts. */
  static final WorkflowFn GREETER = (ctx, name) -> {
    byte[] hello = ctx.executeActivity("Hello", name).get(ctx);
    ctx.newTimer(Duration.ofMillis(150)).get(ctx);
    return ctx.executeActivity("World", hello, ActivityOptions.maxAttempts(5)).get(ctx);
  };

  static final WorkflowFn SINGLE = (ctx, in) -> {
    try {
      return ctx.executeActivity("Work", in, ActivityOptions.maxAttempts(5)).get(ctx);
    } catch (ActivityFailure e) {
      throw new IllegalStateException("activity failed: " + e.getMessage());
    }
  };

  static ActivityRegistry greeterRegistry() {
    return new ActivityRegistry()
        .register("Hello", (a, in) -> ("hello " + new String(in)).getBytes())
        .register("World", (a, in) -> (new String(in) + " world").getBytes());
  }

  // --------------------------------------------------------------- tests

  @ParameterizedTest @MethodSource("backends")
  void workflowsCompleteOverGrpc(String backend) throws Exception {
    Node n = node(newStore(backend), null);
    LazarusClient c = n.client(closer);
    workers(n, Map.of("greeter", GREETER), greeterRegistry(), 2, 3);

    int count = 12;
    for (int i = 0; i < count; i++) start(c, "g-" + i, "greeter", "user" + i);
    for (int i = 0; i < count; i++) {
      String id = "g-" + i;
      DescribeWorkflowResponse r = await(c, id, WorkflowStatus.WORKFLOW_STATUS_COMPLETED, Duration.ofSeconds(20));
      assertEquals("hello user" + i + " world", str(r), id);
      java.time.Instant started = null, fired = null;
      for (Event e : history(c, id)) {
        if (e.type() == EventType.TIMER_STARTED) started = e.timestamp();
        if (e.type() == EventType.TIMER_FIRED) fired = e.timestamp();
      }
      assertTrue(Duration.between(started, fired).toMillis() >= 150, id + ": the durable timer fired after only " + Duration.between(started, fired));
    }
    StatusRuntimeException dup = assertThrows(StatusRuntimeException.class, () -> start(c, "g-0", "greeter", ""));
    assertEquals(Status.Code.ALREADY_EXISTS, dup.getStatus().getCode());
  }

  /** A worker that takes an activity and dies must not lose it: the lease lapses and another worker finishes it. */
  @ParameterizedTest @MethodSource("backends")
  void activityWorkerCrashIsRedelivered(String backend) throws Exception {
    Node n = node(newStore(backend), o -> o.activityLease = Duration.ofMillis(300));
    LazarusClient c = n.client(closer);
    workers(n, Map.of("single", SINGLE), null, 1, 0); // workflow worker only
    start(c, "crash-1", "single", "x");

    ActivityTask crashed = null;
    for (long deadline = System.nanoTime() + 5_000_000_000L; crashed == null && System.nanoTime() < deadline; ) {
      ActivityTask t = c.worker.pollActivityTask(PollRequest.newBuilder().setWorkerId("doomed").build());
      if (t.getHasTask()) crashed = t; // leased... then the "worker" dies without reporting
    }
    assertTrue(crashed != null, "never received the activity task");
    assertEquals(1, crashed.getAttempt());

    ActivityRegistry reg = new ActivityRegistry().register("Work", (a, in) -> ("attempt-" + a.attempt()).getBytes());
    workers(n, null, reg, 0, 1);
    assertEquals("attempt-2", str(await(c, "crash-1", WorkflowStatus.WORKFLOW_STATUS_COMPLETED, Duration.ofSeconds(10))),
        "the redelivered attempt should have finished it");
  }

  /** An activity that kills every worker it touches must fail its workflow instead of stalling it forever. */
  @ParameterizedTest @MethodSource("backends")
  void poisonActivityFailsTheWorkflow(String backend) throws Exception {
    WorkflowFn plain = (ctx, in) -> {
      try {
        return ctx.executeActivity("Work", in).get(ctx);
      } catch (ActivityFailure e) {
        throw new IllegalStateException("activity failed: " + e.getMessage());
      }
    };
    Node n = node(newStore(backend), o -> {
      o.activityLease = Duration.ofMillis(150);
      o.defaultMaxAttempts = 2;
    });
    LazarusClient c = n.client(closer);
    workers(n, Map.of("plain", plain), null, 1, 0);

    AtomicBoolean stop = new AtomicBoolean();
    AtomicInteger taken = new AtomicInteger();
    Thread doomed = Thread.ofPlatform().daemon().start(() -> { // workers that die on every task they receive
      while (!stop.get()) {
        try {
          if (c.worker.pollActivityTask(PollRequest.newBuilder().setWorkerId("doomed").build()).getHasTask()) taken.incrementAndGet();
        } catch (StatusRuntimeException ignored) {
          sleep(20);
        }
      }
    });
    stoppers.add(() -> { stop.set(true); try { doomed.join(3000); } catch (InterruptedException ignored) { /* shutting down */ } });

    start(c, "poison-1", "plain", "x");
    DescribeWorkflowResponse r = await(c, "poison-1", WorkflowStatus.WORKFLOW_STATUS_FAILED, Duration.ofSeconds(10));
    assertTrue(r.getFailure().contains("exhausted"), "failure \"" + r.getFailure() + "\" should mention exhausted attempts");
    assertEquals(2, taken.get(), "the poison task must be handed out exactly the limit (2) times");
  }

  /** A failing activity is retried with exponential backoff and eventually succeeds. */
  @ParameterizedTest @MethodSource("backends")
  void retryWithBackoff(String backend) throws Exception {
    Node n = node(newStore(backend), o -> o.retryBackoff = Duration.ofMillis(100));
    LazarusClient c = n.client(closer);
    AtomicInteger calls = new AtomicInteger();
    List<Long> callTimes = new java.util.concurrent.CopyOnWriteArrayList<>();
    ActivityRegistry reg = new ActivityRegistry().register("Work", (a, in) -> {
      callTimes.add(System.nanoTime());
      if (calls.incrementAndGet() < 3) throw new IllegalStateException("transient failure");
      return "ok".getBytes();
    });
    workers(n, Map.of("single", SINGLE), reg, 1, 1);

    start(c, "retry-1", "single", "x");
    DescribeWorkflowResponse r = await(c, "retry-1", WorkflowStatus.WORKFLOW_STATUS_COMPLETED, Duration.ofSeconds(10));
    assertEquals("ok", str(r));
    assertEquals(3, calls.get());
    assertTrue(callTimes.get(1) - callTimes.get(0) >= Duration.ofMillis(100).toNanos(),
        "second attempt started before the first 100ms backoff elapsed");
    assertTrue(callTimes.get(2) - callTimes.get(1) >= Duration.ofMillis(200).toNanos(),
        "third attempt started before the second 200ms backoff elapsed");
  }

  /**
   * The whole server dies mid-flight. A new server takes over the shard
   * (higher fencing token) and recovers everything from history; the
   * workflows finish and no activity outcome is recorded twice.
   */
  @ParameterizedTest @MethodSource("backends")
  void serverRestartRecoversInFlightWork(String backend) throws Exception {
    Store store = newStore(backend);
    Node a = node(store, o -> o.activityLease = Duration.ofMillis(400));
    LazarusClient clA = a.client(closer);

    CountDownLatch gate = new CountDownLatch(1);
    int count = 6;
    CountDownLatch entered = new CountDownLatch(count);
    ActivityRegistry reg = new ActivityRegistry()
        .register("Hello", (act, in) -> {
          entered.countDown();
          gate.await(); // the work is "in progress" until the test releases it
          return ("hello " + new String(in)).getBytes();
        })
        .register("World", (act, in) -> (new String(in) + " world").getBytes());
    Runnable stopA = workers(a, Map.of("greeter", GREETER), reg, 2, 6);

    for (int i = 0; i < count; i++) start(clA, "r-" + i, "greeter", "u" + i);
    assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS),
        "only " + (count - entered.getCount()) + " activities started");

    a.close(); // the server dies with all that work in flight...
    new Thread(stopA).start(); // ...and so do its workers (stopping must not block the test)

    Node b = node(store, o -> o.activityLease = Duration.ofMillis(400));
    assertTrue(b.core.fence() > a.core.fence(), "new server's fence " + b.core.fence() + " must exceed the old one's " + a.core.fence());
    LazarusClient clB = b.client(closer);
    workers(b, Map.of("greeter", GREETER), reg, 2, 6);
    gate.countDown(); // let the (re-run) activities finish

    for (int i = 0; i < count; i++) {
      String id = "r-" + i;
      assertEquals("hello u" + i + " world", str(await(clB, id, WorkflowStatus.WORKFLOW_STATUS_COMPLETED, Duration.ofSeconds(20))), id);
      Map<Long, Integer> done = new HashMap<>();
      for (Event e : history(clB, id)) if (e.type() == EventType.ACTIVITY_COMPLETED) done.merge(e.activityCompleted().scheduledEventId(), 1, Integer::sum);
      done.forEach((sched, cnt) -> assertEquals(1, cnt, id + ": activity " + sched + " has " + cnt + " recorded completions"));
    }
  }

  /**
   * Two servers on one store: the later one owns the shard. The earlier one,
   * still running and reachable, is a zombie: the store must reject its writes
   * and it must refuse work.
   */
  @ParameterizedTest @MethodSource("backends")
  void staleServerDoesNotDispatchQueuedWorkAfterTakeover(String backend) throws Exception {
    Store store = newStore(backend);
    Node old = node(store, null);
    LazarusClient oldClient = old.client(closer);
    start(oldClient, "queued-before-takeover", "x", "");

    Node current = node(store, null);
    LazarusClient currentClient = current.client(closer);
    StatusRuntimeException refused = assertThrows(StatusRuntimeException.class,
        () -> currentTask(oldClient));
    assertEquals(Status.Code.FAILED_PRECONDITION, refused.getStatus().getCode());
    assertTrue(currentTask(currentClient).getHasTask(), "the new owner did not retain the recovered task");
  }

  private static WorkflowTask currentTask(LazarusClient client) {
    return client.worker.pollWorkflowTask(PollRequest.newBuilder().setWorkerId("handoff-check").build());
  }

  @ParameterizedTest @MethodSource("backends")
  void zombieServerIsFencedOff(String backend) throws Exception {
    Store store = newStore(backend);
    Node a = node(store, null);
    Node b = node(store, null); // takes over the shard
    assertTrue(b.core.fence() > a.core.fence());
    LazarusClient clA = a.client(closer), clB = b.client(closer);

    StatusRuntimeException e = assertThrows(StatusRuntimeException.class, () -> start(clA, "zombie-wf", "x", ""));
    assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode(), "the zombie accepted a write (or failed oddly)");
    assertThrows(StoreException.NotFound.class, () -> store.getHistory("zombie-wf"), "the zombie's rejected write left a workflow in the store");

    StatusRuntimeException poll = assertThrows(StatusRuntimeException.class,
        () -> clA.worker.pollWorkflowTask(PollRequest.newBuilder().setWorkerId("w").build()));
    assertEquals(Status.Code.FAILED_PRECONDITION, poll.getStatus().getCode(), "once stale, the zombie must refuse polls");

    start(clB, "ok-wf", "x", ""); // the real owner works normally
    assertFalse(store.getHistory("ok-wf").isEmpty());
  }
}

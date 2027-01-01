package dev.lazarus.chaos;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.lazarus.activity.ActivityRegistry;
import dev.lazarus.api.ActivityTask;
import dev.lazarus.api.DescribeWorkflowRequest;
import dev.lazarus.api.PollRequest;
import dev.lazarus.api.RespondActivityCompletedRequest;
import dev.lazarus.api.StartWorkflowRequest;
import dev.lazarus.history.Event;
import dev.lazarus.history.EventType;
import dev.lazarus.sdk.ActivityRunner;
import dev.lazarus.sdk.LazarusClient;
import dev.lazarus.sdk.WorkflowWorker;
import dev.lazarus.server.LazarusServer;
import dev.lazarus.storage.PostgresStore;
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
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/** Real network faults between the processes' sockets, via toxiproxy-server. */
@EnabledIfEnvironmentVariable(named = "LAZARUS_TOXIPROXY_URL", matches = ".+")
@EnabledIfEnvironmentVariable(named = "LAZARUS_PG_URL", matches = ".+")
@Timeout(value = 100, threadMode = Timeout.ThreadMode.SEPARATE_THREAD) // a hang is a failure, not a stuck build
class NetworkFaultTest {
  private static final String DIRECT = System.getenv("LAZARUS_PG_URL");

  private static String through(Toxiproxy proxy) {
    String url = DIRECT.replaceFirst("//[^/]+/", "//127.0.0.1:" + proxy.port + "/");
    assertTrue(!url.equals(DIRECT), "cannot redirect " + DIRECT);
    return url;
  }

  @BeforeEach void freshSchema() {
    try (PostgresStore s = new PostgresStore(DIRECT)) {
      s.dropAll();
      s.migrate();
    }
  }

  private static Event started() {
    return Event.workflowStarted(1, Instant.parse("2026-01-01T00:00:00Z"), new Event.WorkflowStarted("w", "t", null));
  }

  /** Silence in the middle of a statement: the case the pool's health check cannot catch. */
  @Test void storeCallGivesUpWhenTheDatabaseGoesSilent() throws Exception {
    try (Toxiproxy proxy = new Toxiproxy(5432); PostgresStore s = new PostgresStore(through(proxy))) {
      Call call = Call.start(() -> s.queryScalar("SELECT pg_sleep(2)"));
      Thread.sleep(1000);
      proxy.silence("downstream");
      assertTrue(call.failedWithin(45) instanceof StoreException.Unavailable, String.valueOf(call.failure));
    }
  }

  /** The only connection breaks while another caller waits for it, and nobody else comes along. */
  @Test void aWaiterGetsAReplacementForABrokenConnection() throws Exception {
    try (Toxiproxy proxy = new Toxiproxy(5432); PostgresStore s = new PostgresStore(through(proxy), 1)) {
      Call holder = Call.start(() -> s.queryScalar("SELECT pg_sleep(3)"));
      Thread.sleep(1000);
      Call waiter = Call.start(() -> s.queryScalar("SELECT 1"));
      Thread.sleep(500);
      proxy.down();
      assertTrue(holder.failedWithin(20) instanceof StoreException.Unavailable);
      proxy.up();
      // Either outcome is fine, as long as it has one.
      assertTrue(waiter.thread.join(java.time.Duration.ofSeconds(30)), "the waiter is stuck for good");
    }
  }

  private static final class Call {
    Thread thread;
    volatile Throwable failure;

    static Call start(Runnable r) {
      Call c = new Call();
      c.thread = Thread.ofPlatform().daemon().start(() -> {
        try {
          r.run();
        } catch (Throwable t) {
          c.failure = t;
        }
      });
      return c;
    }

    Throwable failedWithin(int seconds) throws InterruptedException {
      assertTrue(thread.join(java.time.Duration.ofSeconds(seconds)), "still blocked after " + seconds + "s");
      return failure;
    }
  }

  /** A server cut off mid-transaction must not keep the shard row locked against its successor. */
  @Test void partitionedTransactionDoesNotBlockTakeover() throws Exception {
    try (Toxiproxy proxy = new Toxiproxy(5432);
        PostgresStore old = new PostgresStore(through(proxy));
        PostgresStore next = new PostgresStore(DIRECT)) {
      long fence = old.acquireFence(0, "old");
      proxy.latency("upstream", 700); // slow statements leave the transaction visibly open between them
      Thread write = Thread.ofPlatform().daemon().start(() -> {
        try {
          old.appendEvents(0, fence, "w", 0, List.of(started()));
        } catch (StoreException expected) {
          // cut off
        }
      });
      String locked = "SELECT count(*) FROM pg_stat_activity WHERE state = 'idle in transaction' AND query LIKE '%FOR SHARE%'";
      for (long end = System.nanoTime() + 20_000_000_000L; next.queryScalar(locked).equals("0"); Thread.sleep(10)) {
        assertTrue(System.nanoTime() < end, "never saw the transaction open");
      }
      proxy.silence("upstream");
      long began = System.nanoTime();
      assertEquals(fence + 1, next.acquireFence(0, "next"));
      long seconds = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - began);
      assertTrue(seconds < 40, "takeover took " + seconds + "s");
      write.join(40_000);
    }
  }

  @Test void clientCallGivesUpWhenTheServerGoesSilent() throws Exception {
    try (PostgresStore store = new PostgresStore(DIRECT)) {
      LazarusServer.Options o = new LazarusServer.Options();
      o.store = store;
      try (LazarusServer core = new LazarusServer(o)) {
        NettyServerBuilder b = NettyServerBuilder.forPort(0);
        core.register(b);
        Server grpc = b.build().start();
        try (Toxiproxy proxy = new Toxiproxy(grpc.getPort()); LazarusClient client = LazarusClient.connect("127.0.0.1", proxy.port)) {
          proxy.silence("downstream");
          long began = System.nanoTime();
          StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
              () -> client.frontend.describeWorkflow(DescribeWorkflowRequest.newBuilder().setWorkflowId("w").build()));
          assertEquals(Status.Code.DEADLINE_EXCEEDED, e.getStatus().getCode());
          assertTrue(System.nanoTime() - began < TimeUnit.SECONDS.toNanos(45));
        } finally {
          grpc.shutdownNow();
        }
      }
    }
  }

  /** The old connection never works again and never errors: the client has to abandon it. */
  @Test void clientAbandonsADeadConnection() throws Exception {
    try (PostgresStore store = new PostgresStore(DIRECT)) {
      LazarusServer.Options o = new LazarusServer.Options();
      o.store = store;
      try (LazarusServer core = new LazarusServer(o)) {
        NettyServerBuilder b = NettyServerBuilder.forPort(0);
        core.register(b);
        Server grpc = b.build().start();
        try (FreezingProxy proxy = new FreezingProxy(grpc.getPort()); LazarusClient client = LazarusClient.connect("127.0.0.1", proxy.port())) {
          assertEquals(Status.Code.NOT_FOUND, describe(client));
          proxy.freezeOpenConnections();
          long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(75);
          Status.Code last = describe(client);
          while (last != Status.Code.NOT_FOUND && System.nanoTime() < end) last = describe(client);
          assertEquals(Status.Code.NOT_FOUND, last, "never reached the server again");
        } finally {
          grpc.shutdownNow();
        }
      }
    }
  }

  private static Status.Code describe(LazarusClient client) {
    try {
      client.frontend.describeWorkflow(DescribeWorkflowRequest.newBuilder().setWorkflowId("none").build());
      return Status.Code.OK;
    } catch (StatusRuntimeException e) {
      return e.getStatus().getCode();
    }
  }

  /** Cuts, resets and latency on both links while workflows run; all must finish, each step recorded once. */
  @Test void workflowsSurviveAStormOfNetworkFaults() throws Exception {
    try (PostgresStore observer = new PostgresStore(DIRECT);
        Toxiproxy database = new Toxiproxy(5432);
        Cluster a = new Cluster(through(database));
        Toxiproxy network = new Toxiproxy(a.port());
        LazarusClient starter = LazarusClient.connect("127.0.0.1", a.port())) { // not through the faults
      a.startWorkers(network.port);
      database.latency("upstream", 700);
      Call disrupted = Call.start(() -> starter.frontend.startWorkflow(StartWorkflowRequest.newBuilder()
          .setWorkflowId("w0").setWorkflowType("t").build()));
      String openAppend = "SELECT count(*) FROM pg_stat_activity WHERE state = 'idle in transaction' AND query LIKE '%FOR SHARE%'";
      long appendDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
      while (observer.queryScalar(openAppend).equals("0")) {
        assertTrue(System.nanoTime() < appendDeadline, "the probe append never opened its transaction");
        Thread.sleep(10);
      }
      database.down(); // cut the server off after its fence read and before its history insert
      Throwable failure = disrupted.failedWithin(15);
      assertTrue(failure instanceof StatusRuntimeException, "append returned unexpectedly: " + failure);
      assertEquals(Status.Code.UNAVAILABLE, ((StatusRuntimeException) failure).getStatus().getCode());
      assertTrue(failedWriteCount(a.core) > 0, "the coordinated in-flight append was not counted as unavailable");
      database.up();
      database.remove("latency-upstream");
      start(starter, "w0"); // the uncertain failed start can be retried after the database returns

      Random random = new Random(1); // the fault schedule repeats; thread timing does not
      for (int i = 0; i < 25; i++) {
        start(starter, "w" + i); // so that its writes meet the fault that follows
        Thread.sleep(random.nextInt(40));
        switch (random.nextInt(4)) {
          case 0 -> { database.down(); Thread.sleep(150); database.up(); }
          case 1 -> { network.down(); Thread.sleep(150); network.up(); }
          case 2 -> { database.latency("downstream", 100); Thread.sleep(300); database.remove("latency-downstream"); }
          default -> { network.silence("downstream"); Thread.sleep(300); network.remove("silence-downstream"); }
        }
        Thread.sleep(100);
      }
      try (PostgresStore direct = new PostgresStore(DIRECT)) {
        for (int i = 0; i < 25; i++) assertCompletedOnce(direct, "w" + i);
      }
      // Guards against a vacuous pass: the faults must have reached the server's writes.
      assertTrue(failedWriteCount(a.core) > 0, "no write was disrupted");
    }
  }

  private static long failedWriteCount(LazarusServer server) {
    return server.renderMetrics().lines()
        .filter(l -> l.startsWith("lazarus_history_append_failures_total{reason=\"unavailable\"}"))
        .mapToLong(l -> Long.parseLong(l.substring(l.lastIndexOf(' ') + 1))).sum();
  }

  /** The old server loses its database, is replaced, then gets the database back. It must not write. */
  @Test void aPartitionedServerCannotWriteAfterItIsReplaced() throws Exception {
    try (Toxiproxy database = new Toxiproxy(5432);
        Cluster old = new Cluster(through(database));
        PostgresStore direct = new PostgresStore(DIRECT)) {
      old.client = LazarusClient.connect("127.0.0.1", old.port());
      old.workflowWorker();
      old.start("w");
      PollRequest poll = PollRequest.newBuilder().setWorkerId("p").build();
      ActivityTask task = ActivityTask.getDefaultInstance();
      while (!task.getHasTask()) task = old.client.worker.pollActivityTask(poll);
      database.down();
      try (Cluster next = new Cluster(DIRECT)) {
        database.up();
        RespondActivityCompletedRequest report = RespondActivityCompletedRequest.newBuilder()
            .setToken(task.getToken()).setWorkflowId("w").setScheduledEventId(task.getScheduledEventId()).build();
        long before = direct.getHistory("w").size();
        StatusRuntimeException refused = assertThrows(StatusRuntimeException.class,
            () -> old.client.worker.respondActivityCompleted(report));
        assertEquals(Status.Code.UNAVAILABLE, refused.getStatus().getCode(), refused.getMessage());
        assertEquals(before, direct.getHistory("w").size(), "the replaced server wrote to history");
        assertTrue(old.core.renderMetrics().contains("lazarus_server_fenced{shard=\"0\"} 1"), "the old server does not know it was replaced");
        next.startWorkers(next.port());
        assertCompletedOnce(direct, "w");
      }
    }
  }

  /** A start may find a connection the last fault broke; retry until the server has the workflow. */
  private static void start(LazarusClient client, String id) throws InterruptedException {
    for (int attempt = 0; ; attempt++) {
      try {
        client.frontend.startWorkflow(StartWorkflowRequest.newBuilder().setWorkflowId(id).setWorkflowType("t").build());
        return;
      } catch (StatusRuntimeException e) {
        if (e.getStatus().getCode() == Status.Code.ALREADY_EXISTS) return;
        if (attempt > 100) throw e;
        Thread.sleep(20);
      }
    }
  }

  private static void assertCompletedOnce(PostgresStore store, String id) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    List<Event> h = store.getHistory(id);
    while (h.getLast().type() != EventType.WORKFLOW_COMPLETED) {
      assertTrue(h.getLast().type() != EventType.WORKFLOW_FAILED, id + " failed");
      assertTrue(System.nanoTime() < end, id + " is stuck at " + h.getLast().type());
      Thread.sleep(50);
      h = store.getHistory(id);
    }
    assertEquals(2, h.stream().filter(e -> e.type() == EventType.ACTIVITY_COMPLETED).count(), id);
  }

  /** A server on the given database, with a client and workers running two activities around a timer. */
  private static final class Cluster implements AutoCloseable {
    private static final WorkflowFn FLOW = (ctx, in) -> {
      byte[] first = ctx.executeActivity("Work", in).get(ctx);
      ctx.newTimer(Duration.ofMillis(500)).get(ctx);
      return ctx.executeActivity("Work", first).get(ctx);
    };
    private final PostgresStore store;
    final LazarusServer core;
    private final Server grpc;
    private final List<Runnable> stops = new ArrayList<>();
    LazarusClient client;

    Cluster(String url) throws Exception {
      store = new PostgresStore(url);
      LazarusServer.Options o = new LazarusServer.Options();
      o.store = store;
      o.activityLease = Duration.ofSeconds(2);
      o.workflowTaskLease = Duration.ofSeconds(2);
      o.sweepEvery = Duration.ofMillis(500);
      o.defaultMaxAttempts = 1000; // lost responses use up attempts; this test is not about the limit
      core = new LazarusServer(o);
      NettyServerBuilder b = NettyServerBuilder.forPort(0);
      core.register(b);
      grpc = b.build().start();
    }

    int port() { return grpc.getPort(); }

    void workflowWorker() {
      WorkflowWorker w = new WorkflowWorker(client, "wf", Map.of("t", FLOW)).start();
      stops.add(w::stop);
    }

    void startWorkers(int port) {
      client = LazarusClient.connect("127.0.0.1", port);
      workflowWorker();
      ActivityRunner r = new ActivityRunner(client, "act", new ActivityRegistry().register("Work", (a, in) -> in)).start();
      stops.add(r::stop);
    }

    void start(String id) {
      client.frontend.startWorkflow(StartWorkflowRequest.newBuilder().setWorkflowId(id).setWorkflowType("t").build());
    }

    @Override public void close() {
      stops.forEach(Runnable::run);
      if (client != null) client.close();
      grpc.shutdownNow();
      core.close();
      store.close();
    }
  }
}


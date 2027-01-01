package dev.lazarus.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.lazarus.activity.ActivityRegistry;
import dev.lazarus.api.DescribeWorkflowRequest;
import dev.lazarus.api.StartWorkflowRequest;
import dev.lazarus.api.WorkflowStatus;
import dev.lazarus.history.Event;
import dev.lazarus.history.EventType;
import dev.lazarus.sdk.ActivityRunner;
import dev.lazarus.sdk.LazarusClient;
import dev.lazarus.sdk.ShardRouter;
import dev.lazarus.sdk.WorkflowWorker;
import dev.lazarus.storage.MemoryStore;
import dev.lazarus.storage.PostgresStore;
import dev.lazarus.storage.Sharding;
import dev.lazarus.storage.Store;
import dev.lazarus.workflow.WorkflowFn;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.NettyServerBuilder;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class ShardingTest {
  private static final int SHARDS = 4;
  private static final WorkflowFn FLOW = (ctx, in) -> {
    byte[] first = ctx.executeActivity("Work", in).get(ctx);
    ctx.newTimer(Duration.ofMillis(100)).get(ctx);
    return ctx.executeActivity("Work", first).get(ctx);
  };

  private final List<AutoCloseable> closer = new ArrayList<>();

  private record Node(LazarusServer core, Server grpc) {
    String address() { return "127.0.0.1:" + grpc.getPort(); }
  }

  static Stream<String> stores() {
    return System.getenv("LAZARUS_PG_URL") == null ? Stream.of("memory") : Stream.of("memory", "postgres");
  }

  private Store store(String kind) {
    if (kind.equals("memory")) return new MemoryStore();
    PostgresStore s = new PostgresStore(System.getenv("LAZARUS_PG_URL"));
    s.dropAll();
    s.migrate();
    closer.add(s);
    return s;
  }

  private Node serve(Store store, String shards) throws Exception {
    LazarusServer.Options o = new LazarusServer.Options();
    o.store = store;
    o.shardCount = SHARDS;
    o.shards = Sharding.parse(shards);
    o.pollWait = Duration.ofMillis(100);
    o.sweepEvery = Duration.ofMillis(100);
    LazarusServer core = new LazarusServer(o);
    NettyServerBuilder b = NettyServerBuilder.forPort(0);
    core.register(b);
    Server grpc = b.build().start();
    closer.add(core);
    closer.add(grpc::shutdownNow);
    return new Node(core, grpc);
  }

  private LazarusClient client(Node n) {
    LazarusClient c = LazarusClient.connect("127.0.0.1", n.grpc().getPort());
    closer.add(c);
    return c;
  }

  private void work(LazarusClient c) {
    WorkflowWorker w = new WorkflowWorker(c, "wf", Map.of("t", FLOW)).start();
    ActivityRunner r = new ActivityRunner(c, "act", new ActivityRegistry().register("Work", (a, in) -> in)).start();
    closer.add(w::stop);
    closer.add(r::stop);
  }

  private ShardRouter router(String assignment) throws Exception {
    ShardRouter r = ShardRouter.connect(SHARDS, assignment, LazarusClient::connect);
    closer.add(r);
    return r;
  }

  private static void start(LazarusClient c, String id) {
    c.frontend.startWorkflow(StartWorkflowRequest.newBuilder().setWorkflowId(id).setWorkflowType("t").build());
  }

  private static void awaitCompleted(LazarusClient c, String id) throws InterruptedException {
    DescribeWorkflowRequest req = DescribeWorkflowRequest.newBuilder().setWorkflowId(id).build();
    for (long end = System.nanoTime() + 20_000_000_000L; c.frontend.describeWorkflow(req).getStatus() != WorkflowStatus.WORKFLOW_STATUS_COMPLETED; Thread.sleep(20)) {
      assertTrue(System.nanoTime() < end, id + " did not complete");
    }
  }

  /** An id that hashes to the wanted shard. */
  private static String idOn(int shard) { return idOn(shard, "w"); }

  private static String idOn(int shard, String prefix) {
    for (int i = 0; ; i++) if (Sharding.of(prefix + i, SHARDS) == shard) return prefix + i;
  }

  private static double metric(Node n, String series) {
    return n.core().renderMetrics().lines().filter(l -> l.startsWith(series + " "))
        .mapToDouble(l -> Double.parseDouble(l.substring(series.length() + 1))).findFirst().orElseThrow();
  }

  @AfterEach void cleanup() throws Exception {
    for (int i = closer.size() - 1; i >= 0; i--) closer.get(i).close();
  }

  /** Stored data depends on the placement function: a change to it must fail here. */
  @Test void placementIsPinned() {
    assertEquals((int) (0xCBF43926L % 1000), Sharding.of("123456789", 1000)); // the standard CRC-32 check value
    assertEquals(0, Sharding.of("anything", 1));
  }

  @ParameterizedTest @MethodSource("stores")
  void twoServersShareTheWork(String kind) throws Exception {
    Store store = store(kind);
    Node a = serve(store, "0-1");
    Node b = serve(store, "2,3");
    ShardRouter router = router("0-1=" + a.address() + ";2-3=" + b.address());
    router.servers().forEach(this::work);
    for (int i = 0; i < 20; i++) start(router.forWorkflow("w" + i), "w" + i);
    for (int i = 0; i < 20; i++) awaitCompleted(router.forWorkflow("w" + i), "w" + i);
    double onA = metric(a, "lazarus_workflows_started_total");
    double onB = metric(b, "lazarus_workflows_started_total");
    assertEquals(20, onA + onB);
    assertTrue(onA > 0 && onB > 0, onA + " / " + onB);
    for (int i = 0; i < 20; i++) {
      assertEquals(2, store.getHistory("w" + i).stream().filter(e -> e.type() == EventType.ACTIVITY_COMPLETED).count());
      assertTrue(store.listOpenWorkflowIds(Sharding.of("w" + i, SHARDS)).isEmpty());
    }
  }

  @Test void aServerRefusesWorkflowsOfShardsItDoesNotServe() throws Exception {
    MemoryStore store = new MemoryStore();
    LazarusClient c = client(serve(store, "0-1"));
    StatusRuntimeException e = assertThrows(StatusRuntimeException.class, () -> start(c, idOn(2)));
    assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
    assertTrue(e.getStatus().getDescription().contains("shard 2 is not served here"), e.getMessage());
    for (int shard = 0; shard < SHARDS; shard++) assertTrue(store.listOpenWorkflowIds(shard).isEmpty());
  }

  /** Taking one shard from a server must leave its other shards working. */
  @ParameterizedTest @MethodSource("stores")
  void losingOneShardLeavesTheOthersServed(String kind) throws Exception {
    Store store = store(kind);
    Node old = serve(store, "0-1");
    LazarusClient toOld = client(old);
    String kept = idOn(0);
    String moved = idOn(1);
    start(toOld, kept);
    start(toOld, moved); // both have a workflow task queued on the old server, and no workers yet
    Node next = serve(store, "1");
    LazarusClient toNext = client(next);
    // The old server still thinks it owns shard 1; its worker's write is what teaches it otherwise.
    work(toOld);
    awaitCompleted(toOld, kept);
    for (long end = System.nanoTime() + 10_000_000_000L; metric(old, "lazarus_server_fenced{shard=\"1\"}") == 0; Thread.sleep(20)) {
      assertTrue(System.nanoTime() < end, "the old server never noticed");
    }
    assertEquals(0, metric(old, "lazarus_server_fenced{shard=\"0\"}"));
    assertEquals(Status.Code.FAILED_PRECONDITION,
        assertThrows(StatusRuntimeException.class, () -> start(toOld, idOn(1, "never"))).getStatus().getCode());
    String again = idOn(0, "again");
    start(toOld, again);
    awaitCompleted(toOld, again);
    work(toNext);
    awaitCompleted(toNext, moved);
    List<Event> h = store.getHistory(moved);
    assertEquals(2, h.stream().filter(e -> e.type() == EventType.ACTIVITY_COMPLETED).count());
  }

  @Test void theShardCountCannotChangeAndTryingTakesNothing() throws Exception {
    MemoryStore store = new MemoryStore();
    serve(store, "0-3");
    long before = store.currentFence(0);
    LazarusServer.Options o = new LazarusServer.Options();
    o.store = store;
    o.shardCount = 8;
    IllegalStateException e = assertThrows(IllegalStateException.class, () -> new LazarusServer(o));
    assertTrue(e.getMessage().contains("4 shard(s), not 8"), e.getMessage());
    assertEquals(before, store.currentFence(0));
  }

  @Test void impossibleShardSetsAreRejected() {
    for (String bad : new String[] {"", "-1", "3-1", "a", "1-2-3", "0,,1", "1024"}) {
      assertThrows(IllegalArgumentException.class, () -> Sharding.parse(bad), bad);
    }
    for (NavigableSet<Integer> bad : List.of(Sharding.parse("4"), java.util.Collections.<Integer>emptyNavigableSet())) {
      LazarusServer.Options o = new LazarusServer.Options();
      o.store = new MemoryStore();
      o.shardCount = SHARDS;
      o.shards = bad;
      assertThrows(IllegalArgumentException.class, () -> new LazarusServer(o), bad.toString());
    }
  }

  @Test void theRouterRejectsGapsAndOverlapsBeforeConnecting() {
    for (String bad : new String[] {"0-2=a:1", "0-3=a:1;3=b:1", "0-4=a:1", "0-1=a:1;2-3=a:1", "0-3=a", "0-3"}) {
      assertThrows(IllegalArgumentException.class,
          () -> ShardRouter.connect(SHARDS, bad, (h, p) -> { throw new AssertionError("connected for " + bad); }), bad);
    }
  }
}

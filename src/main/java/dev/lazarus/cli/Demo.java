package dev.lazarus.cli;

import com.google.protobuf.ByteString;
import dev.lazarus.activity.ActivityFn;
import dev.lazarus.activity.ActivityRegistry;
import dev.lazarus.api.DescribeWorkflowRequest;
import dev.lazarus.api.DescribeWorkflowResponse;
import dev.lazarus.api.StartWorkflowRequest;
import dev.lazarus.api.WorkflowStatus;
import dev.lazarus.history.Event;
import dev.lazarus.history.EventType;
import dev.lazarus.sdk.ActivityRunner;
import dev.lazarus.sdk.LazarusClient;
import dev.lazarus.sdk.WorkflowWorker;
import dev.lazarus.server.LazarusServer;
import dev.lazarus.storage.MemoryStore;
import dev.lazarus.storage.Store;
import dev.lazarus.workflow.WorkflowFn;
import io.grpc.Server;
import io.grpc.netty.NettyServerBuilder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/**
 * A server dies mid-flight and a second one takes over, with the same workers.
 * Everything runs in one process: "killing" a server means closing it and its
 * listener, and the durable store is an in-memory one that outlives it.
 */
public final class Demo {
  private Demo() {}

  private record Node(LazarusServer core, Server grpc) {
    static Node start(Store store, String name, int port) throws Exception {
      LazarusServer.Options o = new LazarusServer.Options();
      o.store = store;
      o.owner = name;
      o.log = m -> say("  [" + name + "] " + m);
      LazarusServer core = new LazarusServer(o);
      NettyServerBuilder b = NettyServerBuilder.forPort(port);
      core.register(b);
      return new Node(core, b.build().start());
    }

    void kill() throws InterruptedException {
      core.close();
      grpc.shutdownNow();
      grpc.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  /** Charge the card, wait out a review period on a durable timer, then ship. */
  private static final WorkflowFn ORDER = (ctx, order) -> {
    byte[] charge = ctx.executeActivity("Charge", order).get(ctx);
    ctx.newTimer(Duration.ofSeconds(2)).get(ctx);
    return ctx.executeActivity("Ship", charge).get(ctx);
  };

  /** How often any activity body ran, and the distinct effects an idempotent downstream would apply. */
  private static final AtomicInteger runs = new AtomicInteger();
  private static final Set<String> effects = ConcurrentHashMap.newKeySet();

  public static void main(String[] args) throws Exception {
    Store store = new MemoryStore();
    CountDownLatch carrier = new CountDownLatch(1); // Ship hangs until the takeover is over
    AtomicInteger shipping = new AtomicInteger();

    ActivityFn charge = (a, in) -> effect(a.idempotencyKey(), "charged " + new String(in, StandardCharsets.UTF_8));
    ActivityFn ship = (a, in) -> {
      shipping.incrementAndGet();
      carrier.await();
      return effect(a.idempotencyKey(), "shipped");
    };

    say("1. server A takes the shard");
    Node a = Node.start(store, "server-A", 0);
    int port = a.grpc().getPort();
    LazarusClient client = LazarusClient.connect("127.0.0.1", port);
    WorkflowWorker workflows = new WorkflowWorker(client, "wf", Map.of("order", ORDER), 2, null).start();
    ActivityRunner activities = new ActivityRunner(client, "act",
        new ActivityRegistry().register("Charge", charge).register("Ship", ship), 8, null).start();

    say("2. three orders reach Ship, which is still in progress");
    for (int i = 1; i <= 3; i++) start(client, "order-" + i);
    await("three shipments in flight", () -> shipping.get() == 3);
    say("   a fourth order is charged and waiting on its review timer");
    start(client, "order-4");
    await("order-4's timer", () -> store.getHistory("order-4").stream().anyMatch(e -> e.type() == EventType.TIMER_STARTED));

    say("3. killing server A");
    a.kill();
    say("4. server B takes over and rebuilds its queues from history");
    Node b = Node.start(store, "server-B", port);
    // B re-dispatches the unfinished shipments; order-4's timer also fires under B.
    await("shipments to be re-dispatched", () -> shipping.get() == 7);
    carrier.countDown();

    say("5. results");
    for (int i = 1; i <= 4; i++) {
      String id = "order-" + i;
      await(id + " to complete", () -> describe(client, id).getStatus() == WorkflowStatus.WORKFLOW_STATUS_COMPLETED);
      List<Event> h = store.getHistory(id);
      long completions = h.stream().filter(e -> e.type() == EventType.ACTIVITY_COMPLETED).count();
      check(completions == 2, id + " has " + completions + " recorded activity results, expected 2");
      say("   " + id + ": completed, " + completions + " activity results recorded");
    }
    check(effects.size() == 8, "expected 8 distinct effects, got " + effects.size());
    await("the first server's shipments to finish", () -> runs.get() == 11);
    say("Activity bodies ran " + runs.get() + " times for " + effects.size() + " distinct effects: the three shipments in flight");
    say("at the kill ran twice, and their stable idempotency keys made the repeat harmless.");

    workflows.stop();
    activities.stop();
    client.close();
    b.kill();
  }

  private static byte[] effect(String idempotencyKey, String what) {
    runs.incrementAndGet();
    effects.add(idempotencyKey);
    return what.getBytes(StandardCharsets.UTF_8);
  }

  private static void start(LazarusClient c, String id) {
    c.frontend.startWorkflow(StartWorkflowRequest.newBuilder().setWorkflowId(id).setWorkflowType("order")
        .setInput(ByteString.copyFromUtf8(id)).build());
  }

  private static DescribeWorkflowResponse describe(LazarusClient c, String id) {
    return c.frontend.describeWorkflow(DescribeWorkflowRequest.newBuilder().setWorkflowId(id).build());
  }

  private static void await(String what, BooleanSupplier done) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (true) {
      try {
        if (done.getAsBoolean()) return;
      } catch (RuntimeException e) {
        // the client is still reconnecting
        if (System.nanoTime() >= deadline) throw e;
      }
      check(System.nanoTime() < deadline, "timed out waiting for " + what);
      Thread.sleep(20);
    }
  }

  private static void check(boolean ok, String problem) {
    if (ok) return;
    System.err.println("DEMO FAILED: " + problem);
    System.exit(1);
  }

  private static void say(String s) { System.out.println(s); }
}

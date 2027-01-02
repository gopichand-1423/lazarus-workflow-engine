package dev.lazarus.cli;

import com.google.protobuf.ByteString;
import dev.lazarus.activity.ActivityRegistry;
import dev.lazarus.api.DescribeWorkflowRequest;
import dev.lazarus.api.DescribeWorkflowResponse;
import dev.lazarus.api.StartWorkflowRequest;
import dev.lazarus.api.WorkflowStatus;
import dev.lazarus.sdk.ActivityRunner;
import dev.lazarus.sdk.LazarusClient;
import dev.lazarus.sdk.WorkflowWorker;
import dev.lazarus.server.LazarusServer;
import dev.lazarus.storage.MemoryStore;
import dev.lazarus.storage.PostgresStore;
import dev.lazarus.storage.Store;
import dev.lazarus.workflow.WorkflowFn;
import io.grpc.Server;
import io.grpc.netty.NettyServerBuilder;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * End-to-end throughput and latency of a real gRPC server, workers and client in one process, over
 * loopback. The load is closed-loop: each of C client threads starts one workflow, waits for it to
 * finish, then starts the next, so at most C workflows are open at a time.
 *
 * <p>{@code --mode=memory} replaces only the database with {@link MemoryStore}. {@code --mode=postgres}
 * uses {@link PostgresStore}. Starting it TAKES OVER the database's shard, exactly like a second
 * server, so give it a database of its own.
 */
public final class Benchmark {
  private Benchmark() {}

  private static final String USAGE = "usage: Benchmark [--mode=memory|postgres] [--pg-url=jdbc:postgresql://...] [--migrate]\n"
      + "       [--workflows=200] [--warmup=20] [--concurrency=8] [--activities=2] [--timeout=SECONDS per workflow, 60]";

  private static final String WORKFLOW = "benchmark";
  private static final String ACTIVITY = "BenchmarkEcho";
  /** How often a client asks whether its workflow has finished; part of every latency sample. */
  private static final long DESCRIBE_EVERY_MILLIS = 5;

  record Config(boolean postgres, String pgUrl, boolean migrate, int workflows, int warmup,
      int concurrency, int activities, int timeoutSeconds) {}

  /** Latencies are those of completed, measured workflows, ascending. {@code failure} is null on success. */
  record Result(long[] latencyNanos, long elapsedNanos, String failure) {}

  public static void main(String[] args) {
    Config c;
    try {
      c = parse(args);
    } catch (IllegalArgumentException e) {
      System.err.println(e.getMessage());
      System.err.println(USAGE);
      System.exit(2);
      return;
    }
    try {
      System.out.print(header(c));
      Result r = run(c);
      if (r.failure() != null) {
        System.err.println("BENCHMARK FAILED: " + r.failure());
        System.exit(1);
      }
      System.out.print(report(c, r));
      System.exit(0);
    } catch (Exception e) {
      System.err.println("BENCHMARK FAILED: " + e);
      System.exit(1);
    }
  }

  static Config parse(String[] args) {
    String mode = null;
    String pgUrl = null;
    boolean migrate = false;
    int workflows = 200;
    int warmup = 20;
    int concurrency = 8;
    int activities = 2;
    int timeout = 60;
    for (String a : args) {
      String value = a.substring(a.indexOf('=') + 1);
      if (a.startsWith("--mode=")) mode = value;
      else if (a.startsWith("--pg-url=")) pgUrl = value;
      else if (a.equals("--migrate")) migrate = true;
      else if (a.startsWith("--workflows=")) workflows = number(a, value, 1);
      else if (a.startsWith("--warmup=")) warmup = number(a, value, 0);
      else if (a.startsWith("--concurrency=")) concurrency = number(a, value, 1);
      else if (a.startsWith("--activities=")) activities = number(a, value, 1);
      else if (a.startsWith("--timeout=")) timeout = number(a, value, 1);
      else throw new IllegalArgumentException("unknown flag: " + a);
    }
    if (mode == null) mode = pgUrl == null ? "memory" : "postgres";
    if (!mode.equals("memory") && !mode.equals("postgres")) throw new IllegalArgumentException("unknown mode: " + mode);
    boolean postgres = mode.equals("postgres");
    if (postgres && (pgUrl == null || pgUrl.isBlank())) throw new IllegalArgumentException("--mode=postgres needs --pg-url");
    if (!postgres && (pgUrl != null || migrate)) throw new IllegalArgumentException("--pg-url and --migrate need --mode=postgres");
    return new Config(postgres, pgUrl, migrate, workflows, warmup, concurrency, activities, timeout);
  }

  private static int number(String flag, String value, int min) {
    try {
      int n = Integer.parseInt(value);
      if (n >= min) return n;
    } catch (NumberFormatException e) {
      // reported below
    }
    throw new IllegalArgumentException("invalid value (minimum " + min + "): " + flag);
  }

  /** Nearest-rank percentile: the smallest sample with at least {@code p} percent of samples at or below it. */
  static long percentile(long[] ascending, double p) {
    if (ascending.length == 0) throw new IllegalArgumentException("no samples");
    if (!(p > 0 && p <= 100)) throw new IllegalArgumentException("percentile must be in (0, 100]: " + p);
    return ascending[(int) Math.ceil(p * ascending.length / 100.0) - 1];
  }

  static Result run(Config c) throws Exception {
    PostgresStore pg = c.postgres() ? new PostgresStore(c.pgUrl()) : null;
    try {
      if (pg != null) {
        if (c.migrate() && !pg.schemaIsCurrent()) pg.migrate();
        if (!pg.schemaIsCurrent()) throw new IllegalStateException("the database schema is missing or out of date: run with --migrate");
      }
      return serveAndMeasure(c, pg != null ? pg : new MemoryStore());
    } finally {
      if (pg != null) pg.close();
    }
  }

  private static Result serveAndMeasure(Config c, Store store) throws Exception {
    LazarusServer.Options o = new LazarusServer.Options();
    o.store = store;
    o.owner = "benchmark-" + ProcessHandle.current().pid();
    try (LazarusServer core = new LazarusServer(o)) {
      NettyServerBuilder builder = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0));
      builder.permitKeepAliveTime(10, TimeUnit.SECONDS);
      core.register(builder);
      Server grpc = builder.build().start();
      try (LazarusClient client = LazarusClient.connect("127.0.0.1", grpc.getPort())) {
        int steps = c.activities();
        WorkflowFn chain = (ctx, input) -> {
          byte[] value = input;
          for (int i = 0; i < steps; i++) value = ctx.executeActivity(ACTIVITY, value).get(ctx);
          return value;
        };
        WorkflowWorker workflows = new WorkflowWorker(client, "bench-wf", Map.of(WORKFLOW, chain), c.concurrency(), System.err::println).start();
        ActivityRunner activities = new ActivityRunner(client, "bench-act",
            new ActivityRegistry().register(ACTIVITY, (ctx, in) -> in), c.concurrency(), System.err::println).start();
        try {
          // Unique per run, so a database can be reused.
          String run = "bench-" + UUID.randomUUID().toString().substring(0, 8);
          if (c.warmup() > 0) {
            Result warm = phase(client, c, run + "-warmup-", c.warmup());
            if (warm.failure() != null) return warm;
          }
          return phase(client, c, run + "-", c.workflows());
        } finally {
          workflows.stop();
          activities.stop();
        }
      } finally {
        grpc.shutdownNow();
        grpc.awaitTermination(5, TimeUnit.SECONDS);
      }
    }
  }

  /** Runs {@code count} workflows on C client threads; the first failure stops new ones from starting. */
  private static Result phase(LazarusClient client, Config c, String prefix, int count) throws InterruptedException {
    long[] latency = new long[count]; // each slot has one writer, and join() publishes it
    AtomicInteger next = new AtomicInteger();
    AtomicReference<String> failure = new AtomicReference<>();
    Thread[] threads = new Thread[Math.min(c.concurrency(), count)];
    long began = System.nanoTime();
    for (int t = 0; t < threads.length; t++) {
      threads[t] = Thread.ofPlatform().daemon().name("bench-client-" + t).start(() -> {
        for (int i = next.getAndIncrement(); i < count && failure.get() == null; i = next.getAndIncrement()) {
          String id = prefix + i;
          try {
            latency[i] = oneWorkflow(client, id, c.timeoutSeconds());
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failure.compareAndSet(null, id + ": interrupted");
          } catch (RuntimeException e) {
            failure.compareAndSet(null, id + ": " + e.getMessage());
          }
        }
      });
    }
    for (Thread t : threads) t.join();
    long elapsed = System.nanoTime() - began;
    if (failure.get() != null) return new Result(new long[0], elapsed, failure.get());
    Arrays.sort(latency);
    return new Result(latency, elapsed, null);
  }

  /** Starts a workflow and waits for it to complete with its input as the result; returns the nanoseconds taken. */
  private static long oneWorkflow(LazarusClient client, String id, int timeoutSeconds) throws InterruptedException {
    ByteString input = ByteString.copyFromUtf8(id);
    long began = System.nanoTime();
    client.frontend.startWorkflow(StartWorkflowRequest.newBuilder()
        .setWorkflowId(id).setWorkflowType(WORKFLOW).setInput(input).build());
    DescribeWorkflowRequest describe = DescribeWorkflowRequest.newBuilder().setWorkflowId(id).build();
    while (true) {
      DescribeWorkflowResponse d = client.frontend.describeWorkflow(describe);
      long taken = System.nanoTime() - began;
      if (d.getStatus() == WorkflowStatus.WORKFLOW_STATUS_COMPLETED) {
        if (!d.getResult().equals(input)) throw new IllegalStateException("wrong result");
        return taken;
      }
      if (d.getStatus() == WorkflowStatus.WORKFLOW_STATUS_FAILED) throw new IllegalStateException("workflow failed: " + d.getFailure());
      if (taken > TimeUnit.SECONDS.toNanos(timeoutSeconds)) throw new IllegalStateException("not finished after " + timeoutSeconds + " s");
      Thread.sleep(DESCRIBE_EVERY_MILLIS);
    }
  }

  static String header(Config c) {
    return String.format(Locale.ROOT, "Java %s, %s %s, %d CPU core(s)%n"
            + "mode=%s workflows=%d warmup=%d concurrency=%d activities=%d%n",
        System.getProperty("java.version"), System.getProperty("os.name"), System.getProperty("os.arch"),
        Runtime.getRuntime().availableProcessors(), c.postgres() ? "postgres" : "memory",
        c.workflows(), c.warmup(), c.concurrency(), c.activities());
  }

  static String report(Config c, Result r) {
    long[] l = r.latencyNanos();
    double seconds = r.elapsedNanos() / 1e9;
    double rate = l.length / seconds;
    return String.format(Locale.ROOT,
        "%n| Mode | Workflows | Concurrency | Activities/workflow | Elapsed (s) | Workflows/sec | Activities/sec | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |%n"
            + "|---|---|---|---|---|---|---|---|---|---|---|%n"
            + "| %s | %d | %d | %d | %.2f | %.1f | %.1f | %.1f | %.1f | %.1f | %.1f |%n",
        c.postgres() ? "postgres" : "memory", l.length, c.concurrency(), c.activities(), seconds, rate, rate * c.activities(),
        percentile(l, 50) / 1e6, percentile(l, 95) / 1e6, percentile(l, 99) / 1e6, percentile(l, 100) / 1e6);
  }
}

package dev.lazarus.cli;

import dev.lazarus.server.LazarusServer;
import dev.lazarus.server.MetricsEndpoint;
import dev.lazarus.storage.PostgresStore;
import io.grpc.Server;
import io.grpc.netty.NettyServerBuilder;
import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Runs a Lazarus server on PostgreSQL. Starting a second one against the same
 * database is a takeover: it gets a higher fencing token and the first is
 * rejected from then on.
 */
public final class ServerMain {
  private ServerMain() {}

  private static final String USAGE = "usage: ServerMain --pg-url=jdbc:postgresql://... [--port=7233] [--migrate]\n"
      + "       [--activity-attempt-timeout=SECONDS] [--metrics-port=N [--metrics-host=127.0.0.1]]";

  public static void main(String[] args) throws Exception {
    int port = 7233;
    String pgUrl = null;
    boolean migrate = false;
    Duration attemptTimeout = null;
    int metricsPort = 0;
    String metricsHost = "127.0.0.1";
    for (String a : args) {
      if (a.startsWith("--port=")) port = parsePort(a.substring("--port=".length()));
      else if (a.startsWith("--pg-url=")) pgUrl = a.substring("--pg-url=".length());
      else if (a.equals("--migrate")) migrate = true;
      else if (a.startsWith("--activity-attempt-timeout=")) attemptTimeout = parseSeconds(a.substring("--activity-attempt-timeout=".length()));
      else if (a.startsWith("--metrics-port=")) metricsPort = parsePort(a.substring("--metrics-port=".length()));
      else if (a.startsWith("--metrics-host=")) metricsHost = a.substring("--metrics-host=".length());
      else usage("unknown flag: " + a);
    }
    if (pgUrl == null || pgUrl.isBlank()) usage("--pg-url is required");

    // Check the port BEFORE taking the shard: a mistaken second start on a busy port
    // would otherwise fence off the server that is already running there.
    try (ServerSocket probe = new ServerSocket(port)) {
      probe.getLocalPort();
    } catch (IOException e) {
      System.err.println("cannot listen on port " + port + ": " + e.getMessage());
      System.exit(1);
    }

    // Bound before the shard is taken, for the same reason.
    MetricsEndpoint endpoint = null;
    if (metricsPort != 0) {
      try {
        endpoint = MetricsEndpoint.bind(metricsHost, metricsPort);
      } catch (IOException e) {
        System.err.println("cannot serve metrics on " + metricsHost + ":" + metricsPort + ": " + e.getMessage());
        System.exit(1);
      }
    }

    PostgresStore store = new PostgresStore(pgUrl);
    // Only adds what is missing, so --migrate is safe on every start.
    if (migrate && !store.schemaIsCurrent()) {
      store.migrate();
      log("created or upgraded the database schema");
    }
    // Checked before taking the shard, so an unusable server never fences off a working one.
    if (!store.schemaIsCurrent()) {
      System.err.println("the database schema is missing or out of date: run with --migrate");
      System.exit(1);
    }

    LazarusServer.Options o = new LazarusServer.Options();
    o.store = store;
    o.attemptTimeout = attemptTimeout;
    o.owner = "server-" + ProcessHandle.current().pid();
    o.log = ServerMain::log;
    LazarusServer core = new LazarusServer(o);
    NettyServerBuilder builder = NettyServerBuilder.forPort(port);
    builder.permitKeepAliveTime(10, TimeUnit.SECONDS); // clients ping a silent connection after 20 s
    core.register(builder);
    Server grpc = builder.build().start();
    log("listening on port " + grpc.getPort() + " (plaintext, no authentication)");
    if (endpoint != null) {
      endpoint.serve(core);
      log("metrics on http://" + metricsHost + ":" + endpoint.port() + "/metrics");
    }

    Runtime.getRuntime().addShutdownHook(new Thread(() -> {
      core.close();
      grpc.shutdown();
      try {
        if (!grpc.awaitTermination(5, TimeUnit.SECONDS)) grpc.shutdownNow();
      } catch (InterruptedException e) {
        grpc.shutdownNow();
      }
      store.close();
      log("stopped");
    }));
    grpc.awaitTermination();
  }

  private static int parsePort(String s) {
    try {
      int p = Integer.parseInt(s);
      if (p > 0 && p <= 65535) return p;
    } catch (NumberFormatException e) {
      // reported below
    }
    usage("invalid port: " + s);
    return 0; // unreachable
  }

  private static Duration parseSeconds(String s) {
    try {
      long n = Long.parseLong(s);
      if (n > 0 && n <= 7 * 24 * 3600) return Duration.ofSeconds(n);
    } catch (NumberFormatException e) {
      // reported below
    }
    usage("invalid number of seconds: " + s);
    return null; // unreachable
  }

  private static void usage(String problem) {
    System.err.println(problem);
    System.err.println(USAGE);
    System.exit(2);
  }

  private static void log(String message) { System.out.println("lazarus: " + message); }
}

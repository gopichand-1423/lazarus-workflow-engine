package dev.lazarus.cli;

import dev.lazarus.server.LazarusServer;
import dev.lazarus.server.MetricsEndpoint;
import dev.lazarus.server.TokenAuth;
import dev.lazarus.storage.PostgresStore;
import dev.lazarus.storage.Sharding;
import io.grpc.Server;
import io.grpc.netty.NettyServerBuilder;
import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.NavigableSet;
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
      + "       [--shard-count=N [--shards=0-3,6]]\n"
      + "       [--activity-attempt-timeout=SECONDS] [--metrics-port=N [--metrics-host=127.0.0.1]]\n"
      + "       [--tls-cert=chain.pem --tls-key=key.pem [--token-file=FILE]]   (or LAZARUS_TOKEN)";

  public static void main(String[] args) throws Exception {
    int port = 7233;
    String pgUrl = null;
    boolean migrate = false;
    Duration attemptTimeout = null;
    int metricsPort = 0;
    String metricsHost = "127.0.0.1";
    int shardCount = 1;
    NavigableSet<Integer> shards = null;
    String tlsCert = null;
    String tlsKey = null;
    String tokenFile = null;
    for (String a : args) {
      if (a.startsWith("--port=")) port = parsePort(a.substring("--port=".length()));
      else if (a.startsWith("--pg-url=")) pgUrl = a.substring("--pg-url=".length());
      else if (a.equals("--migrate")) migrate = true;
      else if (a.startsWith("--activity-attempt-timeout=")) attemptTimeout = parseSeconds(a.substring("--activity-attempt-timeout=".length()));
      else if (a.startsWith("--metrics-port=")) metricsPort = parsePort(a.substring("--metrics-port=".length()));
      else if (a.startsWith("--metrics-host=")) metricsHost = a.substring("--metrics-host=".length());
      else if (a.startsWith("--tls-cert=")) tlsCert = a.substring("--tls-cert=".length());
      else if (a.startsWith("--tls-key=")) tlsKey = a.substring("--tls-key=".length());
      else if (a.startsWith("--token-file=")) tokenFile = a.substring("--token-file=".length());
      else if (a.startsWith("--shard-count=")) shardCount = parseShardCount(a.substring("--shard-count=".length()));
      else if (a.startsWith("--shards=")) shards = parseShards(a.substring("--shards=".length()));
      else usage("unknown flag: " + a);
    }
    if (pgUrl == null || pgUrl.isBlank()) usage("--pg-url is required");

    if (shards != null && shards.last() >= shardCount) usage("--shards must be below --shard-count (" + shardCount + ")");
    // Certificates and token are loaded before anything else, so a mistake in them stops here.
    if ((tlsCert == null) != (tlsKey == null)) usage("--tls-cert and --tls-key go together");
    String token = readToken(tokenFile);
    if (token != null && tlsCert == null) usage("a token needs TLS, or it would cross the network in the clear");
    NettyServerBuilder builder = NettyServerBuilder.forPort(port);
    if (tlsCert != null) {
      try {
        builder.useTransportSecurity(new File(tlsCert), new File(tlsKey));
      } catch (RuntimeException e) {
        System.err.println("cannot use the TLS certificate and key: " + e.getMessage());
        System.exit(1);
      }
    }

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
    o.authToken = token;
    o.shardCount = shardCount;
    o.shards = shards;
    o.attemptTimeout = attemptTimeout;
    o.owner = "server-" + ProcessHandle.current().pid();
    o.log = ServerMain::log;
    LazarusServer core;
    try {
      core = new LazarusServer(o);
    } catch (IllegalStateException e) {
      System.err.println(e.getMessage());
      System.exit(1);
      return;
    }
    builder.permitKeepAliveTime(10, TimeUnit.SECONDS); // clients ping a silent connection after 20 s
    core.register(builder);
    Server grpc = builder.build().start();
    log("listening on port " + grpc.getPort() + (tlsCert == null ? " (PLAINTEXT" : " (TLS")
        + (token == null ? ", NO AUTHENTICATION: anyone who can reach it has full control)" : ", token required)"));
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

  /** From the file if given, else the environment; never a flag, which other users could see in ps. */
  private static String readToken(String file) {
    try {
      String token = file != null ? Files.readString(Path.of(file)).strip() : System.getenv("LAZARUS_TOKEN");
      return token == null ? null : TokenAuth.requireUsable(token);
    } catch (IOException e) {
      usage("cannot read the token file: " + e);
    } catch (IllegalArgumentException e) {
      usage(e.getMessage());
    }
    return null; // unreachable
  }

  private static int parseShardCount(String s) {
    try {
      int n = Integer.parseInt(s);
      if (n >= 1 && n <= Sharding.MAX_SHARDS) return n;
    } catch (NumberFormatException e) {
      // reported below
    }
    usage("invalid shard count: " + s);
    return 0; // unreachable
  }

  private static NavigableSet<Integer> parseShards(String s) {
    try {
      return Sharding.parse(s);
    } catch (IllegalArgumentException e) {
      usage(e.getMessage());
      return null; // unreachable
    }
  }

  private static void usage(String problem) {
    System.err.println(problem);
    System.err.println(USAGE);
    System.exit(2);
  }

  private static void log(String message) { System.out.println("lazarus: " + message); }
}

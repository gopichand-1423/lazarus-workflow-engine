package dev.lazarus.cli;

import dev.lazarus.server.LazarusServer;
import dev.lazarus.storage.PostgresStore;
import io.grpc.Server;
import io.grpc.netty.NettyServerBuilder;
import java.io.IOException;
import java.net.ServerSocket;
import java.util.concurrent.TimeUnit;

/**
 * Runs a Lazarus server on PostgreSQL. Starting a second one against the same
 * database is a takeover: it gets a higher fencing token and the first is
 * rejected from then on.
 */
public final class ServerMain {
  private ServerMain() {}

  private static final String USAGE = "usage: ServerMain --pg-url=jdbc:postgresql://... [--port=7233] [--migrate]";

  public static void main(String[] args) throws Exception {
    int port = 7233;
    String pgUrl = null;
    boolean migrate = false;
    for (String a : args) {
      if (a.startsWith("--port=")) port = parsePort(a.substring("--port=".length()));
      else if (a.startsWith("--pg-url=")) pgUrl = a.substring("--pg-url=".length());
      else if (a.equals("--migrate")) migrate = true;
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

    PostgresStore store = new PostgresStore(pgUrl);
    // Creating the tables is skipped when they exist, so --migrate is safe on every start.
    if (migrate && store.queryScalar("SELECT to_regclass('shards')") == null) {
      store.migrate();
      log("created the database schema");
    }

    LazarusServer.Options o = new LazarusServer.Options();
    o.store = store;
    o.owner = "server-" + ProcessHandle.current().pid();
    o.log = ServerMain::log;
    LazarusServer core = new LazarusServer(o);
    NettyServerBuilder builder = NettyServerBuilder.forPort(port);
    core.register(builder);
    Server grpc = builder.build().start();
    log("listening on port " + grpc.getPort() + " (plaintext, no authentication)");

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

  private static void usage(String problem) {
    System.err.println(problem);
    System.err.println(USAGE);
    System.exit(2);
  }

  private static void log(String message) { System.out.println("lazarus: " + message); }
}

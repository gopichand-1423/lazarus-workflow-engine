package dev.lazarus.server;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

/** Serves {@code GET /metrics}. No authentication or TLS: keep it on a private interface. */
public final class MetricsEndpoint implements AutoCloseable {
  private final HttpServer http;

  private MetricsEndpoint(HttpServer http) { this.http = http; }

  /** Takes the port without serving yet, so a busy port is found before the shard is taken. */
  public static MetricsEndpoint bind(String host, int port) throws IOException {
    return new MetricsEndpoint(HttpServer.create(new InetSocketAddress(host, port), 0));
  }

  public MetricsEndpoint serve(LazarusServer server) {
    http.createContext("/metrics", exchange -> {
      try (exchange) {
        if (!exchange.getRequestURI().getPath().equals("/metrics")) {
          exchange.sendResponseHeaders(404, -1);
        } else if (!exchange.getRequestMethod().equals("GET")) {
          exchange.sendResponseHeaders(405, -1);
        } else {
          byte[] body = server.renderMetrics().getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
          exchange.sendResponseHeaders(200, body.length);
          exchange.getResponseBody().write(body);
        }
      }
    });
    http.start();
    return this;
  }

  public int port() { return http.getAddress().getPort(); }

  @Override public void close() { http.stop(0); }
}

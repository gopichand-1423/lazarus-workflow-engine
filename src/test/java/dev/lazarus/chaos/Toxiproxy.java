package dev.lazarus.chaos;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

/** One proxy on a running toxiproxy-server, driven through its HTTP API. */
final class Toxiproxy implements AutoCloseable {
  private static final HttpClient HTTP = HttpClient.newHttpClient();
  private final String api = System.getenv("LAZARUS_TOXIPROXY_URL") + "/proxies";
  private final String name;
  final int port;

  Toxiproxy(int upstreamPort) {
    try (ServerSocket s = new ServerSocket(0)) {
      port = s.getLocalPort();
    } catch (IOException e) {
      throw new AssertionError(e);
    }
    name = "lazarus-" + port;
    call("POST", api, "{\"name\":\"" + name + "\",\"listen\":\"127.0.0.1:" + port + "\",\"upstream\":\"127.0.0.1:" + upstreamPort + "\"}");
  }

  /** Refuses new connections and closes the open ones. */
  void down() { call("POST", api + "/" + name, "{\"enabled\":false}"); }

  void up() { call("POST", api + "/" + name, "{\"enabled\":true}"); }

  /** Connections stay open but nothing arrives: the failure that only a timeout can detect. */
  void silence(String stream) { toxic("silence-" + stream, "timeout", stream, "{\"timeout\":0}"); }

  void latency(String stream, int millis) { toxic("latency-" + stream, "latency", stream, "{\"latency\":" + millis + "}"); }

  void remove(String toxic) { call("DELETE", api + "/" + name + "/toxics/" + toxic, null); }

  private void toxic(String toxic, String type, String stream, String attributes) {
    call("POST", api + "/" + name + "/toxics",
        "{\"name\":\"" + toxic + "\",\"type\":\"" + type + "\",\"stream\":\"" + stream + "\",\"attributes\":" + attributes + "}");
  }

  private static void call(String method, String url, String body) {
    try {
      HttpRequest req = HttpRequest.newBuilder(URI.create(url))
          .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body)).build();
      HttpResponse<String> res = HTTP.send(req, HttpResponse.BodyHandlers.ofString());
      if (res.statusCode() >= 300) throw new AssertionError(method + " " + url + ": " + res.statusCode() + " " + res.body());
    } catch (IOException | InterruptedException e) {
      throw new AssertionError(e);
    }
  }

  @Override public void close() { call("DELETE", api + "/" + name, null); }
}

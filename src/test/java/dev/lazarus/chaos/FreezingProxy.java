package dev.lazarus.chaos;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A TCP relay that can freeze the connections open now while letting new ones through, like a NAT
 * box that forgets its table. Toxiproxy cannot do this: its toxics apply to new connections too.
 */
final class FreezingProxy implements AutoCloseable {
  private final ServerSocket listener;
  private final List<AtomicBoolean> frozen = new CopyOnWriteArrayList<>();
  private final List<Socket> sockets = new CopyOnWriteArrayList<>();

  FreezingProxy(int upstreamPort) throws IOException {
    listener = new ServerSocket(0);
    Thread.ofPlatform().daemon().start(() -> {
      while (!listener.isClosed()) {
        try {
          Socket in = listener.accept();
          Socket out = new Socket("127.0.0.1", upstreamPort);
          sockets.add(in);
          sockets.add(out);
          AtomicBoolean ice = new AtomicBoolean();
          frozen.add(ice);
          pump(in, out, ice);
          pump(out, in, ice);
        } catch (IOException e) {
          // closing
        }
      }
    });
  }

  private static void pump(Socket from, Socket to, AtomicBoolean ice) {
    Thread.ofPlatform().daemon().start(() -> {
      try (InputStream in = from.getInputStream()) {
        OutputStream out = to.getOutputStream();
        byte[] buf = new byte[8192];
        for (int n = in.read(buf); n >= 0; n = in.read(buf)) {
          if (!ice.get()) out.write(buf, 0, n);
        }
        if (!ice.get()) to.close();
      } catch (IOException e) {
        // the connection ended
      }
    });
  }

  int port() { return listener.getLocalPort(); }

  void freezeOpenConnections() { frozen.forEach(f -> f.set(true)); }

  @Override public void close() throws IOException {
    listener.close();
    for (Socket s : sockets) s.close();
  }
}

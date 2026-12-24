package dev.lazarus.sdk;

import dev.lazarus.api.FrontendGrpc;
import dev.lazarus.api.WorkerServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.netty.NettyChannelBuilder;
import java.util.concurrent.TimeUnit;

/** A connection to a Lazarus server (plaintext; put TLS in front for production). */
public final class LazarusClient implements AutoCloseable {
  private final ManagedChannel channel;
  /** Client-facing API: start workflows, describe them, read their history. */
  public final FrontendGrpc.FrontendBlockingStub frontend;
  /** Worker-facing API: poll and answer workflow and activity tasks. */
  public final WorkerServiceGrpc.WorkerServiceBlockingStub worker;

  private LazarusClient(ManagedChannel channel) {
    this.channel = channel;
    this.frontend = FrontendGrpc.newBlockingStub(channel);
    this.worker = WorkerServiceGrpc.newBlockingStub(channel);
  }

  public static LazarusClient connect(String host, int port) {
    return new LazarusClient(NettyChannelBuilder.forAddress(host, port).usePlaintext().build());
  }

  @Override public void close() {
    channel.shutdownNow();
    try {
      channel.awaitTermination(2, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}

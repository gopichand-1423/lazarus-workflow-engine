package dev.lazarus.sdk;

import dev.lazarus.api.FrontendGrpc;
import dev.lazarus.api.WorkerServiceGrpc;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.netty.NettyChannelBuilder;
import java.time.Duration;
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

  /** No call waits longer than this for an answer. It must exceed the server's long-poll wait. */
  private static final Duration CALL_DEADLINE = Duration.ofSeconds(30);

  public static LazarusClient connect(String host, int port) {
    return new LazarusClient(NettyChannelBuilder.forAddress(host, port).usePlaintext()
        // A connection that has gone silent is closed, so later calls use a new one.
        .keepAliveTime(20, TimeUnit.SECONDS).keepAliveTimeout(10, TimeUnit.SECONDS)
        .intercept(new ClientInterceptor() {
          @Override public <Q, R> ClientCall<Q, R> interceptCall(MethodDescriptor<Q, R> method, CallOptions call, Channel next) {
            if (call.getDeadline() == null) call = call.withDeadlineAfter(CALL_DEADLINE.toMillis(), TimeUnit.MILLISECONDS);
            return next.newCall(method, call);
          }
        })
        .build());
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

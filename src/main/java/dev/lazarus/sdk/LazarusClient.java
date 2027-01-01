package dev.lazarus.sdk;

import dev.lazarus.api.FrontendGrpc;
import dev.lazarus.api.WorkerServiceGrpc;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.Metadata;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import io.netty.handler.ssl.SslContextBuilder;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLException;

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

  /** Plaintext and unauthenticated: for a server on the same machine or a trusted network only. */
  public static LazarusClient connect(String host, int port) {
    return new LazarusClient(channel(host, port, null).usePlaintext().build());
  }

  /**
   * TLS, verifying the server's certificate and host name.
   *
   * @param trustedCerts PEM file of the CA (or self-signed server certificate) to trust; null for the
   *     JVM's default authorities
   * @param token the server's shared token, or null if it requires none
   */
  public static LazarusClient connectTls(String host, int port, Path trustedCerts, String token) throws SSLException {
    SslContextBuilder tls = GrpcSslContexts.forClient();
    if (trustedCerts != null) tls.trustManager(trustedCerts.toFile());
    return new LazarusClient(channel(host, port, token).sslContext(tls.build()).build());
  }

  private static NettyChannelBuilder channel(String host, int port, String token) {
    Metadata.Key<String> authorization = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    return NettyChannelBuilder.forAddress(host, port)
        // A connection that has gone silent is closed, so later calls use a new one.
        .keepAliveTime(20, TimeUnit.SECONDS).keepAliveTimeout(10, TimeUnit.SECONDS)
        .intercept(new ClientInterceptor() {
          @Override public <Q, R> ClientCall<Q, R> interceptCall(MethodDescriptor<Q, R> method, CallOptions call, Channel next) {
            if (call.getDeadline() == null) call = call.withDeadlineAfter(CALL_DEADLINE.toMillis(), TimeUnit.MILLISECONDS);
            ClientCall<Q, R> inner = next.newCall(method, call);
            if (token == null) return inner;
            return new ForwardingClientCall.SimpleForwardingClientCall<Q, R>(inner) {
              @Override public void start(Listener<R> listener, Metadata headers) {
                headers.put(authorization, "Bearer " + token);
                super.start(listener, headers);
              }
            };
          }
        });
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

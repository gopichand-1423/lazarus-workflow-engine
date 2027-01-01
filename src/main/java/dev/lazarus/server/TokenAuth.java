package dev.lazarus.server;

import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Admits only calls carrying the shared token. There is one token and one role: whoever holds it can
 * do everything. Use it only over TLS, or anyone on the path can read it.
 */
public final class TokenAuth implements ServerInterceptor {
  private static final Metadata.Key<String> AUTHORIZATION = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

  private final byte[] expected;

  TokenAuth(String token) { this.expected = digest("Bearer " + requireUsable(token)); }

  /** Rejects tokens that are easy to guess or cannot travel in a header. */
  public static String requireUsable(String token) {
    if (token == null || token.length() < 16 || !token.chars().allMatch(c -> c > ' ' && c < 127)) {
      throw new IllegalArgumentException("the token must be at least 16 printable ASCII characters, without spaces");
    }
    return token;
  }

  @Override public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
    String given = headers.get(AUTHORIZATION);
    // Comparing digests takes the same time whatever the length or the first wrong character.
    if (given == null || !MessageDigest.isEqual(expected, digest(given))) {
      call.close(Status.UNAUTHENTICATED.withDescription("missing or wrong token"), new Metadata());
      return new ServerCall.Listener<Q>() {};
    }
    return next.startCall(call, headers);
  }

  private static byte[] digest(String s) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8));
    } catch (NoSuchAlgorithmException e) {
      throw new AssertionError(e);
    }
  }
}

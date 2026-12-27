package dev.lazarus.network;

import java.time.Duration;
import java.util.Optional;

/**
 * Leased, AT-LEAST-ONCE task delivery. A task whose lease is not renewed
 * ({@link #heartbeat}) or completed ({@link #ack}) in time becomes visible
 * again, so the same activity can run more than once. That is deliberate: it
 * forces effectively-once execution to be solved with stable idempotency
 * keys rather than assumed from the transport.
 */
public interface TaskQueue {
  void enqueue(String queue, String workflowId, byte[] payload);

  /**
   * Enqueues unless the queue already holds an unacked task (waiting, leased or
   * backing off) with this workflow id and payload. A second entry would carry
   * its own delivery count and let a poison task escape its delivery limit.
   */
  void enqueueIfAbsent(String queue, String workflowId, byte[] payload);

  /** Leases the next visible task, or empty if none. Never blocks. */
  Optional<Task> poll(String queue, Duration lease);

  /** Unacked tasks: waiting, leased or backing off. */
  int depth(String queue);

  /** Extends a lease. @throws LeaseExpiredException if the lease already lapsed or the token is unknown */
  void heartbeat(String queue, String token, Duration extend);

  /** Permanently removes a task. @throws LeaseExpiredException on an unknown token */
  void ack(String queue, String token);

  /** Releases a task for immediate redelivery. */
  void nack(String queue, String token);

  /** Releases a task but keeps it invisible for {@code delay} (retry backoff). */
  void nackAfter(String queue, String token, Duration delay);
}

package dev.lazarus.activity;

/** Handed to every activity invocation. */
public final class ActivityContext {
  private final String workflowId;
  private final long scheduledEventId;
  private final int attempt;
  private final Runnable heartbeat;

  public ActivityContext(String workflowId, long scheduledEventId, int attempt, Runnable heartbeat) {
    this.workflowId = workflowId;
    this.scheduledEventId = scheduledEventId;
    this.attempt = attempt;
    this.heartbeat = heartbeat;
  }

  public String workflowId() { return workflowId; }

  public long scheduledEventId() { return scheduledEventId; }

  /**
   * This task's delivery count: 1 on first delivery, 2+ on every redelivery.
   * NOT a reliable count of how many times the body ran to completion: a worker
   * can crash after finishing real work but before acknowledging, so the next
   * delivery is attempt 2 though the work already happened. Key external side
   * effects on {@link #idempotencyKey()}, never on the attempt.
   */
  public int attempt() { return attempt; }

  /**
   * Stable across every delivery of the same logical invocation: derived only
   * from the ActivityScheduled event id, the one identity the engine assigns
   * deterministically and never regenerates on redelivery. Pass it to payment
   * gateways etc. as an Idempotency-Key so however many times the body runs,
   * the effect happens once.
   */
  public String idempotencyKey() { return workflowId + ":" + scheduledEventId; }

  /** Extends this task's lease; long-running activities must call it periodically. */
  public void heartbeat() {
    if (heartbeat != null) heartbeat.run();
  }
}

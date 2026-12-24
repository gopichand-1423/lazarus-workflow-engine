package dev.lazarus.activity;

import dev.lazarus.network.LeaseExpiredException;
import dev.lazarus.network.Task;
import dev.lazarus.network.TaskQueue;
import java.time.Duration;
import java.util.Optional;

/**
 * Executes one task at a time from one queue. It NEVER acks or nacks on the
 * caller's behalf, not even on success: only the driver knows whether the
 * result has been durably persisted into the workflow's history, and acking
 * earlier would let a storage fault lose a finished activity's result forever.
 * The driver acks after a successful persist, nacks to retry, or acks and
 * reports a terminal failure once a retry policy says so.
 */
public final class ActivityWorker {
  /** Outcome of one {@link #pollAndExecute()}. */
  public record Result(boolean found, String workflowId, long scheduledEventId, byte[] output, String error,
      boolean exhausted, int maxAttempts, int deliveryCount, String token) {
    static Result none() { return new Result(false, null, 0, null, null, false, 0, 0, null); }
  }

  public static final String EXHAUSTED_MESSAGE = "activity attempts exhausted";

  private final ActivityRegistry registry;
  private final TaskQueue queue;
  private final String queueName;
  private final Duration lease;
  private final int defaultMaxAttempts;

  /** @param defaultMaxAttempts bounds deliveries when the workflow set no limit; 0 = unbounded */
  public ActivityWorker(ActivityRegistry registry, TaskQueue queue, String queueName, Duration lease, int defaultMaxAttempts) {
    this.registry = registry;
    this.queue = queue;
    this.queueName = queueName;
    this.lease = lease;
    this.defaultMaxAttempts = defaultMaxAttempts;
  }

  public Result pollAndExecute() {
    Optional<Task> polled = queue.poll(queueName, lease);
    if (polled.isEmpty()) return Result.none();
    Task task = polled.get();

    TaskPayload p;
    try {
      p = TaskPayload.decode(task.payload());
    } catch (IllegalArgumentException e) {
      queue.nack(queueName, task.token());
      return new Result(true, null, 0, null, e.getMessage(), false, 0, task.deliveryCount(), task.token());
    }

    var fn = registry.get(p.activityType());
    if (fn.isEmpty()) {
      queue.nack(queueName, task.token());
      return new Result(true, p.workflowId(), p.scheduledEventId(), null,
          "no implementation registered for \"" + p.activityType() + "\"", false, p.maxAttempts(), task.deliveryCount(), task.token());
    }

    int limit = p.maxAttempts() > 0 ? p.maxAttempts() : defaultMaxAttempts;
    if (limit > 0 && task.deliveryCount() > limit) {
      // Poison pill: delivered more often than allowed (workers keep dying on it). Do NOT run the body.
      return new Result(true, p.workflowId(), p.scheduledEventId(), null,
          EXHAUSTED_MESSAGE + " (" + (task.deliveryCount() - 1) + " deliveries, limit " + limit + ")",
          true, p.maxAttempts(), task.deliveryCount(), task.token());
    }

    ActivityContext ctx = new ActivityContext(p.workflowId(), p.scheduledEventId(), task.deliveryCount(), () -> {
      try {
        queue.heartbeat(queueName, task.token(), lease);
      } catch (LeaseExpiredException ignored) {
        // the lease lapsed; another worker will take over
      }
    });
    try {
      byte[] out = fn.get().run(ctx, p.input());
      return new Result(true, p.workflowId(), p.scheduledEventId(), out, null, false, p.maxAttempts(), task.deliveryCount(), task.token());
    } catch (Exception e) {
      String msg = e.getMessage() != null ? e.getMessage() : e.toString();
      return new Result(true, p.workflowId(), p.scheduledEventId(), null, msg, false, p.maxAttempts(), task.deliveryCount(), task.token());
    }
  }
}

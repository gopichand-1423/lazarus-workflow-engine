package dev.lazarus.history;

import java.time.Instant;

/**
 * One immutable fact in a workflow's history. A run's entire state is a pure
 * function of replaying its history from event 1; nothing about a workflow is
 * ever stored "live". Exactly one attribute record is non-null, matching
 * {@link #type()}.
 *
 * <p>{@code eventId} is the 1-based, gapless, per-workflow sequence number.
 */
public record Event(
    long eventId, EventType type, Instant timestamp,
    WorkflowStarted workflowStarted, WorkflowCompleted workflowCompleted, WorkflowFailed workflowFailed,
    ActivityScheduled activityScheduled, ActivityCompleted activityCompleted, ActivityFailed activityFailed,
    TimerStarted timerStarted, TimerFired timerFired, TimerCancelled timerCancelled,
    SideEffect sideEffect) {

  public record WorkflowStarted(String workflowId, String workflowType, byte[] input) {}
  public record WorkflowCompleted(byte[] result) {}
  public record WorkflowFailed(String error) {}
  /** {@code id} is derived from the scheduling event id, never random: it is the idempotency key's seed. */
  public record ActivityScheduled(String id, String activityType, byte[] input, int maxAttempts) {}
  public record ActivityCompleted(long scheduledEventId, byte[] result) {}
  public record ActivityFailed(long scheduledEventId, String error) {}
  public record TimerStarted(String id, Instant fireTime) {}
  public record TimerFired(long startedEventId) {}
  public record TimerCancelled(long startedEventId) {}
  /** A recorded nondeterministic value (random, Now()) so replay returns the same one. */
  public record SideEffect(String id, byte[] value) {}

  public static Event workflowStarted(long id, Instant ts, WorkflowStarted a) {
    return new Event(id, EventType.WORKFLOW_STARTED, ts, a, null, null, null, null, null, null, null, null, null);
  }
  public static Event workflowCompleted(long id, Instant ts, WorkflowCompleted a) {
    return new Event(id, EventType.WORKFLOW_COMPLETED, ts, null, a, null, null, null, null, null, null, null, null);
  }
  public static Event workflowFailed(long id, Instant ts, WorkflowFailed a) {
    return new Event(id, EventType.WORKFLOW_FAILED, ts, null, null, a, null, null, null, null, null, null, null);
  }
  public static Event activityScheduled(long id, Instant ts, ActivityScheduled a) {
    return new Event(id, EventType.ACTIVITY_SCHEDULED, ts, null, null, null, a, null, null, null, null, null, null);
  }
  public static Event activityCompleted(long id, Instant ts, ActivityCompleted a) {
    return new Event(id, EventType.ACTIVITY_COMPLETED, ts, null, null, null, null, a, null, null, null, null, null);
  }
  public static Event activityFailed(long id, Instant ts, ActivityFailed a) {
    return new Event(id, EventType.ACTIVITY_FAILED, ts, null, null, null, null, null, a, null, null, null, null);
  }
  public static Event timerStarted(long id, Instant ts, TimerStarted a) {
    return new Event(id, EventType.TIMER_STARTED, ts, null, null, null, null, null, null, a, null, null, null);
  }
  public static Event timerFired(long id, Instant ts, TimerFired a) {
    return new Event(id, EventType.TIMER_FIRED, ts, null, null, null, null, null, null, null, a, null, null);
  }
  public static Event timerCancelled(long id, Instant ts, TimerCancelled a) {
    return new Event(id, EventType.TIMER_CANCELLED, ts, null, null, null, null, null, null, null, null, a, null);
  }
  public static Event sideEffect(long id, Instant ts, SideEffect a) {
    return new Event(id, EventType.SIDE_EFFECT_RECORDED, ts, null, null, null, null, null, null, null, null, null, a);
  }
}

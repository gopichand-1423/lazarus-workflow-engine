package dev.lazarus.storage;

import dev.lazarus.history.Event;
import java.util.List;

/**
 * Durable, event-sourced history with fencing. The in-memory implementation
 * runs under deterministic simulation; the PostgreSQL implementation is the
 * production store. Both pass the same {@code StoreContract} suite.
 *
 * <p>Every write carries a fencing token. A shard owner gets one from
 * {@link #acquireFence}, which strictly increases the shard's epoch; a write
 * tagged with an older token is rejected, so a failed-over-from owner that
 * keeps writing for a while cannot corrupt history.
 */
public interface Store {
  /** One unresolved scheduled activity. */
  record ScheduledActivity(String workflowId, Event event) {}
  /** Takes ownership of {@code shard}, strictly increasing its epoch. Every earlier token becomes stale. */
  /**
   * Records the number of shards if none is recorded, and returns the recorded number. A database
   * that already has shards from before the number was recorded has 1.
   */
  int claimShardCount(int proposed);

  long acquireFence(int shard, String owner);

  /** The shard's current epoch, or 0 if never acquired. */
  long currentFence(int shard);

  /**
   * Atomically appends events provided {@code expectedVersion} equals the
   * number of events currently stored (optimistic concurrency) and
   * {@code fence} is not older than the shard's epoch. Check order is part of
   * the contract: fence, shard, version, closed, then event validity.
   *
   * @throws StoreException.StaleFence if the shard was never acquired or the token is stale
   * @throws StoreException.VersionConflict on a version mismatch
   * @throws StoreException.WorkflowClosed if the workflow already has a terminal event
   * @throws StoreException.InvalidEvents on non-contiguous ids or a bad first event
   * @throws StoreException.ShardMismatch if the workflow lives on another shard
   * @throws StoreException.Unavailable if the outcome is unknown (the append may have committed)
   */
  void appendEvents(int shard, long fence, String workflowId, long expectedVersion, List<Event> events);

  /** The full ordered history. @throws StoreException.NotFound if the workflow does not exist */
  List<Event> getHistory(String workflowId);

  /** Ids of workflows ON THIS SHARD with no terminal event yet, ascending. */
  /**
   * Durably counts one more attempt at an activity and returns the new total. Fenced like
   * {@link #appendEvents}; a known workflow must be open and on {@code shard}. An Unavailable
   * MAY have counted: do not start the attempt.
   * @throws StoreException.StaleFence if this owner has been replaced
   * @throws StoreException.ShardMismatch if the workflow belongs to a different shard
   * @throws StoreException.WorkflowClosed if the workflow is already terminal
   */
  int recordAttempt(int shard, long fence, String workflowId, long scheduledEventId);

  /** Records an attempt together with the queue token handed to its worker. */
  default int recordAttempt(int shard, long fence, String workflowId, long scheduledEventId, String leaseToken) {
    return recordAttempt(shard, fence, workflowId, scheduledEventId);
  }

  /** Attempts recorded so far; 0 if none. */
  int attemptCount(String workflowId, long scheduledEventId);

  /** True only while {@code leaseToken} belongs to the latest recorded attempt. */
  boolean isCurrentAttempt(String workflowId, long scheduledEventId, String leaseToken);

  List<String> listOpenWorkflowIds(int shard);

  /** Returns at most {@code limit} unresolved activities for this shard in stable workflow/event order. */
  List<ScheduledActivity> listUnresolvedActivities(int shard, String afterWorkflowId, long afterEventId, int limit);
}

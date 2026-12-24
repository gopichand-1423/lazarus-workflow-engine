package dev.lazarus.engine;

/**
 * Replay produced a command that does not match what history says happened
 * at that point, almost always because workflow code changed in a way that
 * alters control flow for runs already partway through.
 *
 * <p>An {@link Error} on purpose: it is thrown from inside workflow code, and
 * an ordinary {@code catch (Exception)} there must not be able to swallow it.
 * It is never persisted as a workflow failure.
 */
public final class NonDeterminismError extends Error {
  private final String workflowId;
  private final long eventId;

  public NonDeterminismError(String workflowId, long eventId, String reason) {
    super("non-determinism detected for workflow " + workflowId + " at event " + eventId + ": " + reason);
    this.workflowId = workflowId;
    this.eventId = eventId;
  }

  public String workflowId() { return workflowId; }

  public long eventId() { return eventId; }
}

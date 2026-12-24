package dev.lazarus.storage;

/** Base type for storage contract violations and failures. Unchecked by design. */
public class StoreException extends RuntimeException {
  public StoreException(String message) { super(message); }

  /** The fencing token is older than the shard's current epoch: the caller is a zombie owner. */
  public static final class StaleFence extends StoreException {
    public StaleFence() { super("storage: stale fencing token"); }
  }
  /** expectedVersion did not match: someone else already appended. */
  public static final class VersionConflict extends StoreException {
    public VersionConflict() { super("storage: version conflict"); }
  }
  public static final class NotFound extends StoreException {
    public NotFound() { super("storage: workflow not found"); }
  }
  /** Event ids not contiguous from expectedVersion+1, or a new workflow not starting with WorkflowStarted. */
  public static final class InvalidEvents extends StoreException {
    public InvalidEvents(String why) { super("storage: invalid events: " + why); }
  }
  /** The workflow already has a terminal event; nothing may follow it. */
  public static final class WorkflowClosed extends StoreException {
    public WorkflowClosed() { super("storage: workflow already closed"); }
  }
  public static final class ShardMismatch extends StoreException {
    public ShardMismatch() { super("storage: workflow belongs to a different shard"); }
  }
  /**
   * The operation failed in a way that leaves its outcome possibly unknown
   * (connection lost, timeout, injected fault). A failed append may still
   * have committed: callers must re-read history before assuming it did not.
   */
  public static final class Unavailable extends StoreException {
    public Unavailable(String why) { super("storage: unavailable: " + why); }
    public Unavailable(String why, Throwable cause) { super("storage: unavailable: " + why); initCause(cause); }
  }
}

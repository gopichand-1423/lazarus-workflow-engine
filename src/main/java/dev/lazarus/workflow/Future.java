package dev.lazarus.workflow;

/**
 * The eventual result of a command issued to the outside world. Workflow
 * code never polls it: {@link #get} parks the calling coroutine so the
 * dispatcher can run others while it waits.
 */
public final class Future {
  private boolean ready;
  private byte[] result;
  private String error;

  private Future() {}

  public static Future create() { return new Future(); }

  public boolean isReady() { return ready; }

  /** Blocks the current coroutine until resolved. @throws ActivityFailure if it resolved with an error */
  public byte[] get(WorkflowContext ctx) {
    if (!ready) ctx.coroutine().yieldUntil(() -> ready);
    if (error != null) throw new ActivityFailure(error);
    return result;
  }

  /** Resolves this future. Called by the engine, or by workflow code for its own futures. */
  public void resolve(byte[] result, String error) {
    this.result = result;
    this.error = error;
    this.ready = true;
  }
}

package dev.lazarus.workflow;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Deterministic coroutine scheduler. {@code ctx.go()} spawns a LOGICAL
 * coroutine, but exactly one runs at a time, resumed in a fixed order
 * (creation order, then readiness). Because ordering never depends on OS
 * thread scheduling, two runs of the same workflow code against the same
 * history make the exact same sequence of decisions.
 *
 * <p>Each coroutine is backed by a virtual thread that spends almost all of
 * its life parked on a semaphore; control is handed back and forth with
 * semaphore pairs, which also gives the happens-before edges that make the
 * plain fields below safe.
 */
public final class Dispatcher {
  /** Thrown inside a coroutine to unwind it on {@link #close}. An Error so {@code catch (Exception)} in workflow code cannot swallow it. */
  static final class Killed extends Error {
    Killed() { super("coroutine killed", null, false, false); }
  }

  /** The workflow's root function. */
  @FunctionalInterface
  public interface Root { byte[] run(WorkflowContext ctx) throws Exception; }

  /** A child coroutine's body. */
  @FunctionalInterface
  public interface Body { void run(WorkflowContext ctx) throws Exception; }

  private static final AtomicInteger LIVE = new AtomicInteger();

  /**
   * Diagnostic: coroutine threads started and not yet terminated, process-wide.
   * Virtual threads are invisible to thread dumps, so this is how tests prove
   * abandoned executions are fully released (it must not grow).
   */
  public static int liveCoroutineThreads() { return LIVE.get(); }

  final Semaphore back = new Semaphore(0);
  private final CommandSink sink;
  private final List<Coroutine> coros = new ArrayList<>();
  private boolean finished, closed;
  private byte[] result;
  private Throwable error;

  public Dispatcher(CommandSink sink, Root root) {
    this.sink = sink;
    Coroutine c = new Coroutine(0, "root", this);
    coros.add(c);
    WorkflowContext ctx = new WorkflowContext(this, c);
    start(() -> {
      c.resume.acquireUninterruptibly();
      try {
        if (!c.killed) result = root.run(ctx);
      } catch (Throwable t) {
        if (!c.killed) error = t;
      } finally {
        if (!c.killed) finished = true;
        c.done = true;
        back.release();
      }
    });
  }

  CommandSink sink() { return sink; }

  /**
   * Adds a coroutine. Only ever called from the coroutine currently holding
   * the turn, so creation order is itself a deterministic function of the
   * workflow code path and ids are replay-stable.
   */
  void spawn(String name, Body body) {
    Coroutine c = new Coroutine(coros.size(), name, this);
    coros.add(c);
    WorkflowContext ctx = new WorkflowContext(this, c);
    start(() -> {
      c.resume.acquireUninterruptibly();
      try {
        if (!c.killed) body.run(ctx);
      } catch (Throwable t) {
        if (!c.killed) c.err = t;
      } finally {
        c.done = true;
        back.release();
      }
    });
  }

  private static void start(Runnable r) {
    LIVE.incrementAndGet();
    Thread.ofVirtual().start(() -> {
      try {
        r.run();
      } finally {
        LIVE.decrementAndGet();
      }
    });
  }

  /**
   * Runs coroutines, in a fixed order, for as long as any can make progress;
   * returns when the workflow finishes or everything left is blocked on
   * something the outside world has not provided (an activity result, a
   * timer fire). That return point is a "workflow task boundary".
   */
  public void drain() {
    if (closed || finished) return;
    while (true) {
      boolean progressed = false;
      for (int i = 0; i < coros.size(); i++) { // index loop: children spawned mid-pass run in the same pass
        Coroutine c = coros.get(i);
        if (c.done) continue;
        if (c.blocked) {
          if (c.ready == null || !c.ready.getAsBoolean()) continue;
          c.blocked = false;
          c.ready = null;
        }
        c.resume.release();
        back.acquireUninterruptibly();
        progressed = true;
        if (finished) return;
        if (c.err != null) {
          // A panic in a child is a workflow failure, not something to swallow.
          finished = true;
          error = c.err;
          return;
        }
      }
      if (!progressed) return;
    }
  }

  /**
   * Unwinds every unfinished coroutine so its thread exits and no further
   * workflow code runs. Safe to call repeatedly; the dispatcher is unusable
   * afterwards. Without this every abandoned execution would leak parked
   * threads.
   */
  public void close() {
    if (closed) return;
    closed = true;
    for (int i = 0; i < coros.size(); i++) {
      Coroutine c = coros.get(i);
      if (c.done) continue;
      c.killed = true;
      c.resume.release();
      back.acquireUninterruptibly();
    }
  }

  public boolean isFinished() { return finished; }

  public byte[] result() { return result; }

  /** The exception that ended the workflow, or null if it returned normally. */
  public Throwable error() { return error; }

  /** Test hook: true if every coroutine has terminated. */
  public boolean allDone() { return coros.stream().allMatch(c -> c.done); }
}

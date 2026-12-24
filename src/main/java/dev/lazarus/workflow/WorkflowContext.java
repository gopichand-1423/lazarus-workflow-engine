package dev.lazarus.workflow;

import java.time.Duration;
import java.time.Instant;
import java.util.function.Supplier;

/**
 * Passed to workflow code and to every coroutine it spawns. Deliberately
 * not a general-purpose context: workflow code must not be able to smuggle
 * in nondeterministic values.
 */
public final class WorkflowContext {
  private final Dispatcher d;
  private final Coroutine co;

  WorkflowContext(Dispatcher d, Coroutine co) { this.d = d; this.co = co; }

  Coroutine coroutine() { return co; }

  /** Spawns a logical coroutine. {@code name} is for diagnostics only. */
  public void go(String name, Dispatcher.Body body) { d.spawn(name, body); }

  public Future executeActivity(String activityType, byte[] input) {
    return d.sink().scheduleActivity(activityType, input, ActivityOptions.DEFAULT);
  }

  public Future executeActivity(String activityType, byte[] input, ActivityOptions opts) {
    return d.sink().scheduleActivity(activityType, input, opts);
  }

  /** A durable timer: it lives in history, not in any process's memory. */
  public Future newTimer(Duration duration) { return d.sink().startTimer(duration); }

  /** Cancels a timer; typical use is racing an activity against a timeout. */
  public void cancelTimer(Future timer) { d.sink().cancelTimer(timer); }

  /** The only sanctioned way to consult something nondeterministic (randomness, a UUID). */
  public byte[] sideEffect(Supplier<byte[]> fn) { return d.sink().sideEffect(fn); }

  /** Workflow time: recorded in history, identical on every replay. */
  public Instant now() { return d.sink().now(); }

  public Selector newSelector() { return new Selector(); }
}

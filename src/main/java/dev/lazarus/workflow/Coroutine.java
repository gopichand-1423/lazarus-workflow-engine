package dev.lazarus.workflow;

import java.util.concurrent.Semaphore;
import java.util.function.BooleanSupplier;

/** One logical goroutine-like thread of workflow execution, run by the {@link Dispatcher}. */
public final class Coroutine {
  final int id;
  final String name;
  final Semaphore resume = new Semaphore(0);
  final Dispatcher d;
  boolean done, blocked, killed;
  BooleanSupplier ready;
  Throwable err;

  Coroutine(int id, String name, Dispatcher d) { this.id = id; this.name = name; this.d = d; }

  /**
   * Parks this coroutine, handing control back to the dispatcher, until
   * {@code ready} is true on some later poll. The only blocking primitive in
   * the SDK: {@link Future#get} and {@link Selector#select} are built on it.
   */
  void yieldUntil(BooleanSupplier ready) {
    this.ready = ready;
    this.blocked = true;
    d.back.release();                // hand control back to the dispatcher
    resume.acquireUninterruptibly(); // wait to be resumed on a future turn
    if (killed) throw new Dispatcher.Killed(); // Close: unwind so no further workflow code runs
  }
}

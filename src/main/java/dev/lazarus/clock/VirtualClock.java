package dev.lazarus.clock;

import java.time.Instant;

/**
 * A clock that never advances on its own. The deterministic simulator moves
 * it with {@link #advanceTo}, so days of workflow time pass in milliseconds
 * and two runs of the same seed see byte-identical timestamps.
 */
public final class VirtualClock implements Clock {
  private Instant now;

  public VirtualClock(Instant start) { this.now = start; }

  @Override public synchronized Instant now() { return now; }

  /** Moves time forward to {@code t}; never backwards. */
  public synchronized void advanceTo(Instant t) {
    if (t.isAfter(now)) now = t;
  }
}

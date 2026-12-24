package dev.lazarus.clock;

import java.time.Instant;

/** The production clock. */
public final class RealClock implements Clock {
  @Override public Instant now() { return Instant.now(); }
}

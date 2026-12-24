package dev.lazarus.clock;

import java.time.Instant;

/**
 * The seam between the engine and wall-clock time. Nothing in the engine,
 * queues or workers may call {@code Instant.now()} directly; production
 * wires {@link RealClock}, simulation wires {@link VirtualClock}.
 */
public interface Clock {
  Instant now();
}

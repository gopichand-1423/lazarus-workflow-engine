package dev.lazarus.activity;

/**
 * An activity implementation. Unlike a workflow this is ordinary,
 * non-deterministic code: it may call real services, read the real clock,
 * use real randomness. Throwing reports a failure that may be retried.
 */
@FunctionalInterface
public interface ActivityFn {
  byte[] run(ActivityContext ctx, byte[] input) throws Exception;
}

package dev.lazarus.workflow;

import java.time.Duration;
import java.time.Instant;
import java.util.function.Supplier;

/**
 * The boundary between the deterministic dispatcher and the replay engine.
 * Every call a workflow makes that touches the outside world goes through
 * here; on replay the engine answers from recorded history instead of asking
 * the real world again.
 */
public interface CommandSink {
  Future scheduleActivity(String activityType, byte[] input, ActivityOptions opts);

  Future startTimer(Duration d);

  /** Cancels a pending timer; a no-op if it already fired or was cancelled. */
  void cancelTimer(Future timer);

  /** Runs {@code fn} exactly once ever (first live call), recording its result; replay returns the recording. */
  byte[] sideEffect(Supplier<byte[]> fn);

  /** The workflow's logical clock: recorded in history, identical on every replay. */
  Instant now();
}

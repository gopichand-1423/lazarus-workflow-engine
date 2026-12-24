package dev.lazarus.workflow;

/** Thrown by {@link Future#get} when the awaited activity (or cancelled timer) failed terminally. */
public class ActivityFailure extends RuntimeException {
  public ActivityFailure(String message) { super(message); }
}

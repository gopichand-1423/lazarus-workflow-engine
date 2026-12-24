package dev.lazarus.workflow;

/** Tuning for one activity invocation. */
public record ActivityOptions(int maxAttempts) {
  public static final ActivityOptions DEFAULT = new ActivityOptions(0);

  /** How many deliveries/failures are allowed before the failure becomes terminal; 0 = cluster default. */
  public static ActivityOptions maxAttempts(int n) { return new ActivityOptions(n); }
}

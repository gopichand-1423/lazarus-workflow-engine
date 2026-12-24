package dev.lazarus.activity;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/** Maps activity type names (as recorded in history) to implementations. */
public final class ActivityRegistry {
  private final Map<String, ActivityFn> fns = new HashMap<>();

  public ActivityRegistry register(String activityType, ActivityFn fn) {
    fns.put(activityType, fn);
    return this;
  }

  public Optional<ActivityFn> get(String activityType) { return Optional.ofNullable(fns.get(activityType)); }
}

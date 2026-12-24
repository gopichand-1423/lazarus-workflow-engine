package dev.lazarus.storage;

import dev.lazarus.history.Event;
import java.util.List;

/**
 * Test-only escape hatches that let the simulator prove its invariant checks
 * have teeth by deliberately injecting the bugs they must catch. Never used
 * by production code paths.
 */
public interface StoreTestHooks {
  /** Appends with NO fencing or version checks. */
  void dangerouslyForceAppend(String workflowId, List<Event> events);

  /** Makes appendEvents ignore fencing tokens. */
  void dangerouslyDisableFencing();

  /** Writes committed with a token older than the shard epoch; always 0 while fencing is enforced. */
  int staleFenceCommits();
}

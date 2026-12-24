package dev.lazarus.sim;

import dev.lazarus.history.Event;
import java.util.List;

/**
 * Checks one workflow's complete final history and returns a description of
 * each violation (empty = none). Generic invariants live in {@link Invariants};
 * domain invariants belong next to the workflow they are about.
 */
@FunctionalInterface
public interface Invariant {
  List<String> check(String workflowId, List<Event> history);
}

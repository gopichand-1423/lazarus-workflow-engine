package dev.lazarus.sim;

import dev.lazarus.history.Event;
import java.util.List;
import java.util.Map;

/** Everything observed about one run, including every workflow's complete final history. */
public record SimResult(
    long seed, int ticks, int completed, int failed, int stillOpen,
    int failovers, int zombieWritesRejected, int ambiguousCommits, int workerCrashes, int activityRuns,
    List<String> violations, Map<String, List<Event>> finalHistories) {}

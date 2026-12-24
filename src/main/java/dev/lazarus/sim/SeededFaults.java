package dev.lazarus.sim;

import dev.lazarus.network.QueueFaults;
import dev.lazarus.storage.StoreFaults;
import java.util.Random;

/**
 * Fault injectors fed by the run's single seeded RNG. Because every fault
 * decision anywhere in a run consumes from one sequence, two runs with the
 * same seed make the identical decisions in the identical order.
 */
final class SeededFaults {
  private SeededFaults() {}

  static final class Store implements StoreFaults {
    private final Random rng;
    private final double rate, ambiguousRate;
    int ambiguousHits;

    Store(Random rng, double rate, double ambiguousRate) { this.rng = rng; this.rate = rate; this.ambiguousRate = ambiguousRate; }

    @Override public boolean shouldFail(String op) { return rate > 0 && rng.nextDouble() < rate; }

    @Override public boolean shouldFailAfterCommit(String op) {
      if (ambiguousRate <= 0) return false;
      boolean hit = rng.nextDouble() < ambiguousRate;
      if (hit) ambiguousHits++;
      return hit;
    }
  }

  static final class Queue implements QueueFaults {
    private final Random rng;
    private final double dropRate, dupRate;

    Queue(Random rng, double dropRate, double dupRate) { this.rng = rng; this.dropRate = dropRate; this.dupRate = dupRate; }

    @Override public boolean dropEnqueue() { return dropRate > 0 && rng.nextDouble() < dropRate; }

    @Override public boolean duplicateOnPoll() { return dupRate > 0 && rng.nextDouble() < dupRate; }
  }
}

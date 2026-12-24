package dev.lazarus.network;

/** Pluggable delivery faults for {@link MemoryQueue}. */
public interface QueueFaults {
  /** The enqueue silently vanishes (a lost publish). */
  boolean dropEnqueue();

  /** A successful poll also leaves a second copy visible (duplicate delivery). */
  boolean duplicateOnPoll();

  QueueFaults NONE = new QueueFaults() {
    @Override public boolean dropEnqueue() { return false; }
    @Override public boolean duplicateOnPoll() { return false; }
  };
}

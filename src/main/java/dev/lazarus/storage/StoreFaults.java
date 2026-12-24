package dev.lazarus.storage;

/** Pluggable fault injection for {@link MemoryStore}; the simulator supplies a seeded one. */
public interface StoreFaults {
  /** Fail this operation before it does anything, as an unreachable node would. */
  boolean shouldFail(String op);

  /**
   * After a successful append, report failure anyway: the write is durable
   * but the caller is told otherwise (a lost ack after COMMIT).
   */
  default boolean shouldFailAfterCommit(String op) { return false; }

  StoreFaults NONE = op -> false;
}

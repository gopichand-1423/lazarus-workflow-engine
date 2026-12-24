package dev.lazarus.network;

import dev.lazarus.clock.Clock;

class MemoryQueueTest extends QueueContract {
  @Override protected TaskQueue newQueue(Clock clock) { return new MemoryQueue(clock); }
}

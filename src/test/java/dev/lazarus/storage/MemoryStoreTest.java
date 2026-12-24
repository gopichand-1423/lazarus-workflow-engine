package dev.lazarus.storage;

class MemoryStoreTest extends StoreContract {
  @Override protected Store newStore() { return new MemoryStore(); }
}

package dev.lazarus.storage;

/** The exact suite the in-memory store passes: identical contract on real PostgreSQL. */
class PostgresStoreTest extends StoreContract {
  private PostgresStore last;

  @Override protected Store newStore() {
    if (last != null) last.close(); // each contract test gets empty tables; release the previous pool
    last = PostgresTestSupport.fresh();
    return last;
  }
}

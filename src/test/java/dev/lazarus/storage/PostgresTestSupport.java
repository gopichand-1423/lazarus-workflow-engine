package dev.lazarus.storage;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Tests that need a real database read LAZARUS_PG_URL, e.g.
 * {@code jdbc:postgresql://127.0.0.1:5432/lazarus?user=lazarus&password=lazarus}.
 * Without it they are skipped, so the build works anywhere. They DROP and
 * recreate the lazarus tables in that database.
 */
final class PostgresTestSupport {
  private PostgresTestSupport() {}

  static String url() {
    String u = System.getenv("LAZARUS_PG_URL");
    assumeTrue(u != null && !u.isBlank(), "LAZARUS_PG_URL not set; skipping PostgreSQL tests");
    return u;
  }

  /** A store over freshly recreated, empty tables. */
  static PostgresStore fresh() {
    PostgresStore s = new PostgresStore(url(), 32);
    s.dropAll();
    s.migrate();
    return s;
  }
}

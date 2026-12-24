package dev.lazarus.dst;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import dev.lazarus.examples.paymentsaga.SimOptions;
import dev.lazarus.sim.SimConfig;
import dev.lazarus.sim.SimResult;
import dev.lazarus.sim.Simulator;
import dev.lazarus.storage.PostgresStore;
import dev.lazarus.storage.Store;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** The deterministic simulator, with every fault enabled, running against real PostgreSQL. */
class PostgresSimulationTest {
  static String url() {
    String u = System.getenv("LAZARUS_PG_URL");
    assumeTrue(u != null && !u.isBlank(), "LAZARUS_PG_URL not set; skipping PostgreSQL tests");
    return u;
  }

  static SimOptions opts(long seed) {
    SimOptions o = SimOptions.standard(seed);
    o.workflows = 4;
    return o;
  }

  /** Yields an EMPTY database per call and closes the previous run's connection pool. */
  static Supplier<Store> factory(String url) {
    PostgresStore[] prev = {null};
    return () -> {
      if (prev[0] != null) prev[0].close();
      PostgresStore s = new PostgresStore(url, 8);
      s.dropAll();
      s.migrate();
      prev[0] = s;
      return s;
    };
  }

  /**
   * Storage unavailability, ambiguous commits (the write really lands but the
   * caller is told it failed), dropped/duplicated tasks, worker crashes, and
   * shard failovers whose zombie engines PostgreSQL itself must fence off.
   */
  @Test void simulationSweepOnPostgres() {
    Supplier<Store> f = factory(url());
    int completed = 0, failed = 0, failovers = 0, rejected = 0, ambiguous = 0;
    int seeds = 60;
    for (long seed = 0; seed < seeds; seed++) {
      SimConfig c = opts(seed).toConfig();
      c.newStore = f;
      SimResult r = Simulator.run(c);
      if (!r.violations().isEmpty() || r.stillOpen() > 0) fail("seed " + seed + " on PostgreSQL: open=" + r.stillOpen() + " " + r.violations());
      completed += r.completed(); failed += r.failed(); failovers += r.failovers(); rejected += r.zombieWritesRejected(); ambiguous += r.ambiguousCommits();
    }
    System.out.printf("%d seeds on PostgreSQL: %d completed, %d failed, %d failovers, %d zombie writes rejected BY POSTGRES, %d ambiguous commits%n",
        seeds, completed, failed, failovers, rejected, ambiguous);
    assertTrue(completed > 0 && failed > 0 && failovers > 0 && rejected > 0 && ambiguous > 0, "expected every outcome and fault to occur");
  }

  /**
   * DIFFERENTIAL TEST. The fault wrapper draws random numbers at exactly the
   * points the in-memory store's internal injector does, so a given seed must
   * play out IDENTICALLY on both stores (same ticks, fault counts, outcomes,
   * byte-identical histories) if and only if PostgreSQL behaves exactly like
   * the in-memory store the simulator was built on. Any semantic gap shows up
   * as a diverging seed, including data corruption a conformance suite cannot see.
   */
  @Test void postgresBehavesIdenticallyToInMemoryStore() {
    Supplier<Store> f = factory(url());
    int seeds = 40;
    for (long seed = 0; seed < seeds; seed++) {
      SimResult mem = Simulator.run(opts(seed).toConfig());
      SimConfig pgCfg = opts(seed).toConfig();
      pgCfg.newStore = f;
      SimResult pg = Simulator.run(pgCfg);
      assertEquals(mem.ticks(), pg.ticks(), "seed " + seed + " ticks");
      assertEquals(mem.completed(), pg.completed(), "seed " + seed + " completed");
      assertEquals(mem.failed(), pg.failed(), "seed " + seed + " failed");
      assertEquals(mem.failovers(), pg.failovers(), "seed " + seed + " failovers");
      assertEquals(mem.zombieWritesRejected(), pg.zombieWritesRejected(), "seed " + seed + " zombie rejections");
      assertEquals(mem.ambiguousCommits(), pg.ambiguousCommits(), "seed " + seed + " ambiguous commits");
      assertEquals(mem.activityRuns(), pg.activityRuns(), "seed " + seed + " activity runs");
      assertEquals(Simulator.historiesJson(mem), Simulator.historiesJson(pg), "seed " + seed + ": final histories differ between the in-memory store and PostgreSQL");
    }
    System.out.println(seeds + " seeds: PostgreSQL and the in-memory store produced byte-identical histories and counters");
  }

  @Test void postgresSimulationIsDeterministic() {
    Supplier<Store> f = factory(url());
    for (long seed = 200; seed < 205; seed++) {
      long s = seed;
      assertNull(Simulator.verifyDeterminism(() -> {
        SimConfig c = opts(s).toConfig();
        c.newStore = f;
        return c;
      }));
    }
  }
}

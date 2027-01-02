package dev.lazarus.cli;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class BenchmarkTest {
  @Test void percentileUsesNearestRank() {
    long[] hundred = new long[100];
    for (int i = 0; i < hundred.length; i++) hundred[i] = i + 1;
    assertEquals(50, Benchmark.percentile(hundred, 50));
    assertEquals(95, Benchmark.percentile(hundred, 95));
    assertEquals(99, Benchmark.percentile(hundred, 99));
    assertEquals(100, Benchmark.percentile(hundred, 100));
    long[] five = {10, 20, 30, 40, 50};
    assertEquals(30, Benchmark.percentile(five, 50));
    assertEquals(50, Benchmark.percentile(five, 95));
    assertEquals(7, Benchmark.percentile(new long[] {7}, 1));
    assertThrows(IllegalArgumentException.class, () -> Benchmark.percentile(new long[0], 50));
    assertThrows(IllegalArgumentException.class, () -> Benchmark.percentile(five, 0));
  }

  @Test void rejectsContradictoryFlags() {
    assertThrows(IllegalArgumentException.class, () -> Benchmark.parse(new String[] {"--mode=postgres"}));
    assertThrows(IllegalArgumentException.class, () -> Benchmark.parse(new String[] {"--mode=memory", "--pg-url=jdbc:x"}));
    assertThrows(IllegalArgumentException.class, () -> Benchmark.parse(new String[] {"--workflows=0"}));
    assertThrows(IllegalArgumentException.class, () -> Benchmark.parse(new String[] {"--nope"}));
    assertTrue(Benchmark.parse(new String[] {"--pg-url=jdbc:x?user=a&password=b"}).postgres());
  }

  @Test @Timeout(value = 60, unit = TimeUnit.SECONDS) void fiveWorkflowsRunInMemory() throws Exception {
    Benchmark.Config c = Benchmark.parse(new String[] {"--workflows=5", "--warmup=1", "--concurrency=2", "--activities=2"});
    Benchmark.Result r = Benchmark.run(c);
    assertNull(r.failure());
    assertEquals(5, r.latencyNanos().length);
    long[] sorted = r.latencyNanos().clone();
    Arrays.sort(sorted);
    assertArrayEquals(sorted, r.latencyNanos());
    assertTrue(sorted[0] > 0 && r.elapsedNanos() >= sorted[4]);
  }
}

package dev.lazarus.storage;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.NavigableSet;
import java.util.TreeSet;
import java.util.zip.CRC32;

/**
 * Which shard a workflow lives on. Servers, clients and stored data all depend on this function, so it
 * can never change for an existing database, and neither can the number of shards.
 */
public final class Sharding {
  public static final int MAX_SHARDS = 1024;

  private Sharding() {}

  public static int of(String workflowId, int shardCount) {
    CRC32 crc = new CRC32();
    crc.update(workflowId.getBytes(StandardCharsets.UTF_8));
    return (int) (crc.getValue() % shardCount);
  }

  /** Parses a list such as {@code 0-3,6}. */
  public static NavigableSet<Integer> parse(String list) {
    NavigableSet<Integer> out = new TreeSet<>();
    for (String part : list.split(",", -1)) {
      String[] ends = part.strip().split("-", -1);
      int first;
      int last;
      try {
        first = Integer.parseInt(ends[0]);
        last = ends.length == 2 ? Integer.parseInt(ends[1]) : first;
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException("not a shard list: " + list);
      }
      if (ends.length > 2 || first < 0 || last < first || last >= MAX_SHARDS) throw new IllegalArgumentException("not a shard list: " + list);
      for (int i = first; i <= last; i++) out.add(i);
    }
    return Collections.unmodifiableNavigableSet(out);
  }
}

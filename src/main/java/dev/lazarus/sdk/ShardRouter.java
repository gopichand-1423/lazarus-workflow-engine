package dev.lazarus.sdk;

import dev.lazarus.storage.Sharding;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;

/**
 * Clients for a cluster with a fixed assignment of shards to servers. Calls about one workflow go to
 * {@link #forWorkflow}; workers must run against every one of {@link #servers}, since each server hands
 * out only its own shards' tasks.
 */
public final class ShardRouter implements AutoCloseable {
  public interface Connector {
    LazarusClient connect(String host, int port) throws Exception;
  }

  private final LazarusClient[] byShard;
  private final List<LazarusClient> servers = new ArrayList<>();

  private ShardRouter(int shardCount) { this.byShard = new LazarusClient[shardCount]; }

  /**
   * @param assignment every shard exactly once, e.g. {@code 0-3=host-a:7233;4-7=host-b:7233}
   * @param connector how to reach a server, e.g. {@code LazarusClient::connect}
   */
  public static ShardRouter connect(int shardCount, String assignment, Connector connector) throws Exception {
    if (shardCount < 1 || shardCount > Sharding.MAX_SHARDS) throw new IllegalArgumentException("shard count out of range: " + shardCount);
    // The whole assignment is checked before anything is opened.
    Map<String, NavigableSet<Integer>> parsed = new LinkedHashMap<>();
    boolean[] seen = new boolean[shardCount];
    for (String entry : assignment.split(";")) {
      String[] sides = entry.strip().split("=", -1);
      if (sides.length != 2 || sides[1].lastIndexOf(':') < 1) throw new IllegalArgumentException("expected shards=host:port, got " + entry);
      NavigableSet<Integer> shards = Sharding.parse(sides[0]);
      for (int s : shards) {
        if (s >= shardCount || seen[s]) throw new IllegalArgumentException("shard " + s + " is out of range or listed twice");
        seen[s] = true;
      }
      if (parsed.put(sides[1].strip(), shards) != null) throw new IllegalArgumentException("server listed twice: " + sides[1]);
    }
    for (int s = 0; s < shardCount; s++) if (!seen[s]) throw new IllegalArgumentException("no server for shard " + s);

    ShardRouter router = new ShardRouter(shardCount);
    for (var e : parsed.entrySet()) {
      int colon = e.getKey().lastIndexOf(':');
      LazarusClient c = connector.connect(e.getKey().substring(0, colon), Integer.parseInt(e.getKey().substring(colon + 1)));
      router.servers.add(c);
      for (int s : e.getValue()) router.byShard[s] = c;
    }
    return router;
  }

  public LazarusClient forWorkflow(String workflowId) { return byShard[Sharding.of(workflowId, byShard.length)]; }

  public List<LazarusClient> servers() { return List.copyOf(servers); }

  @Override public void close() { servers.forEach(LazarusClient::close); }
}

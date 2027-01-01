package dev.lazarus.storage;

import dev.lazarus.history.Event;
import dev.lazarus.history.EventCodec;
import dev.lazarus.history.EventType;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

/**
 * The production {@link Store}: event-sourced history in PostgreSQL,
 * hash-partitioned by workflow ID, with fencing enforced by the database's own
 * row locking. It passes the same {@code StoreContract} suite as the in-memory
 * store the simulator runs on, so behavior proven under simulation carries over.
 *
 * <p>Fencing: {@code shards.epoch} IS the fencing token. {@link #acquireFence}
 * increments it; every {@link #appendEvents} reads it {@code FOR SHARE} inside
 * its transaction. A takeover (an UPDATE of that row) therefore waits for
 * in-flight writes, and any later write with the old token is rejected: a
 * zombie owner's commit is impossible, not merely unlikely.
 */
public final class PostgresStore implements Store, AutoCloseable {
  private static final String ATTEMPTS_TABLE = """
      CREATE TABLE IF NOT EXISTS activity_attempts (
          workflow_id        text    NOT NULL,
          scheduled_event_id bigint  NOT NULL,
          attempts           integer NOT NULL CHECK (attempts > 0),
          attempt_token      text,
          PRIMARY KEY (workflow_id, scheduled_event_id)
      );
      ALTER TABLE activity_attempts ADD COLUMN IF NOT EXISTS attempt_token text;
      CREATE TABLE IF NOT EXISTS unresolved_activities (
          shard_id integer NOT NULL,
          workflow_id text NOT NULL,
          scheduled_event_id bigint NOT NULL,
          data jsonb NOT NULL,
          PRIMARY KEY (shard_id, workflow_id, scheduled_event_id)
      );
      """;

  private static final String CLUSTER_TABLE = """
      CREATE TABLE IF NOT EXISTS cluster (
          only_row    boolean PRIMARY KEY DEFAULT true CHECK (only_row),
          shard_count integer NOT NULL CHECK (shard_count > 0)
      );
      """;

  /** The full schema (a real deployment would use a migration tool). */
  public static final String SCHEMA = """
      CREATE TABLE shards (
          shard_id integer PRIMARY KEY,
          epoch    bigint  NOT NULL CHECK (epoch > 0),
          owner    text    NOT NULL
      );
      CREATE TABLE workflows (
          workflow_id text    PRIMARY KEY,
          shard_id    integer NOT NULL,
          version     bigint  NOT NULL DEFAULT 0 CHECK (version >= 0),
          closed      boolean NOT NULL DEFAULT false
      );
      CREATE INDEX workflows_open_by_shard ON workflows (shard_id, workflow_id) WHERE NOT closed;
      CREATE TABLE events (
          workflow_id text   NOT NULL,
          event_id    bigint NOT NULL CHECK (event_id > 0),
          event_type  text   NOT NULL,
          data        jsonb  NOT NULL,
          PRIMARY KEY (workflow_id, event_id)
      ) PARTITION BY HASH (workflow_id);
      """ + partitions() + ATTEMPTS_TABLE + CLUSTER_TABLE;

  private static String partitions() {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < 16; i++) {
      sb.append(String.format("CREATE TABLE events_p%02d PARTITION OF events FOR VALUES WITH (MODULUS 16, REMAINDER %d);%n", i, i));
    }
    return sb.toString();
  }

  private final String url;
  private final BlockingQueue<Connection> idle;
  private final Semaphore permits; // one per connection in use, so a discarded one always frees a place

  // Without these, a network that goes silent blocks a caller for ever. Parameters in the URL win.
  private static final int CONNECT_TIMEOUT_SECONDS = 10;
  private static final int SOCKET_TIMEOUT_SECONDS = 30;
  /** The database ends a session this long idle inside a transaction, freeing a cut-off server's locks. */
  private static final int IDLE_IN_TRANSACTION_SECONDS = 10;

  /** @param url a JDBC URL including credentials, e.g. jdbc:postgresql://127.0.0.1:5432/db?user=u&amp;password=p */
  public PostgresStore(String url, int maxConnections) {
    this.url = url;
    this.permits = new Semaphore(maxConnections, true);
    this.idle = new ArrayBlockingQueue<>(maxConnections);
  }

  public PostgresStore(String url) { this(url, 16); }

  // ------------------------------------------------------------ pool

  private Connection borrow() throws SQLException {
    try {
      if (!permits.tryAcquire(SOCKET_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
        throw new SQLException("no database connection became free");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new SQLException("interrupted waiting for a connection", e);
    }
    boolean borrowed = false;
    try {
      for (Connection c = idle.poll(); c != null; c = idle.poll()) {
        if (!c.isClosed() && c.isValid(1)) {
          borrowed = true;
          return c;
        }
        close(c);
      }
      Connection fresh = open();
      borrowed = true;
      return fresh;
    } finally {
      if (!borrowed) permits.release();
    }
  }

  private Connection open() throws SQLException {
    Properties p = new Properties();
    p.setProperty("connectTimeout", Integer.toString(CONNECT_TIMEOUT_SECONDS));
    p.setProperty("socketTimeout", Integer.toString(SOCKET_TIMEOUT_SECONDS));
    p.setProperty("tcpKeepAlive", "true");
    Connection c = DriverManager.getConnection(url, p);
    try (Statement st = c.createStatement()) {
      st.execute("SET idle_in_transaction_session_timeout = '" + IDLE_IN_TRANSACTION_SECONDS + "s'");
      c.setAutoCommit(false);
      return c;
    } catch (SQLException e) {
      close(c);
      throw e;
    }
  }

  private void release(Connection c) {
    try {
      if (c.isClosed()) return;
      c.rollback(); // never hand back a connection with an open transaction
      if (!idle.offer(c)) close(c);
    } catch (SQLException | RuntimeException | AssertionError e) {
      close(c);
    } finally {
      permits.release();
    }
  }

  private static void close(Connection c) {
    try { c.close(); } catch (SQLException | RuntimeException | AssertionError ignored) { /* already broken */ }
  }

  /** A driver assertion during I/O means the connection cannot safely return to the pool. */
  private void discard(Connection c) {
    try {
      close(c);
    } finally {
      permits.release();
    }
  }

  @Override public void close() {
    for (Connection c = idle.poll(); c != null; c = idle.poll()) close(c);
  }

  /** Runs {@code work} in one transaction; any SQLException becomes Unavailable (outcome possibly unknown). */
  private <T> T tx(SqlWork<T> work) {
    Connection c = null;
    try {
      c = borrow();
      T out = work.run(c);
      c.commit();
      return out;
    } catch (SQLException e) {
      throw new StoreException.Unavailable(e.getMessage(), e);
    } catch (AssertionError e) {
      if (c != null) {
        discard(c);
        c = null;
      }
      throw new StoreException.Unavailable("PostgreSQL driver failed during store operation", e);
    } finally {
      if (c != null) release(c);
    }
  }

  @FunctionalInterface
  private interface SqlWork<T> { T run(Connection c) throws SQLException; }

  /** Creates the schema, or adds what an older one lacks. Safe to run again. */
  public void migrate() {
    String sql = queryScalar("SELECT to_regclass('shards')") == null ? SCHEMA : ATTEMPTS_TABLE + CLUSTER_TABLE;
    tx(c -> {
      try (Statement st = c.createStatement()) { st.execute(sql); }
      return null;
    });
    tx(c -> {
      String backfill = "INSERT INTO unresolved_activities (shard_id, workflow_id, scheduled_event_id, data) "
          + "SELECT w.shard_id, scheduled.workflow_id, scheduled.event_id, scheduled.data FROM workflows w "
          + "JOIN events scheduled ON scheduled.workflow_id = w.workflow_id AND scheduled.event_type = 'ACTIVITY_SCHEDULED' "
          + "WHERE NOT w.closed AND NOT EXISTS (SELECT 1 FROM events outcome WHERE outcome.workflow_id = scheduled.workflow_id "
          + "AND outcome.event_type IN ('ACTIVITY_COMPLETED', 'ACTIVITY_FAILED') "
          + "AND COALESCE(outcome.data->'activityCompleted'->>'scheduledEventId', outcome.data->'activityFailed'->>'scheduledEventId') = scheduled.event_id::text) "
          + "ON CONFLICT DO NOTHING";
      try (Statement st = c.createStatement()) { st.executeUpdate(backfill); }
      return null;
    });
  }

  /** Whether every table this version needs exists. */
  public boolean schemaIsCurrent() {
    return queryScalar("SELECT to_regclass('shards')") != null && queryScalar("SELECT to_regclass('activity_attempts')") != null
        && queryScalar("SELECT to_regclass('cluster')") != null;
  }

  /** Drops the Lazarus tables (tests only). */
  public void dropAll() {
    tx(c -> {
      try (Statement st = c.createStatement()) { st.execute("DROP TABLE IF EXISTS events, workflows, shards, activity_attempts, unresolved_activities, cluster CASCADE"); }
      return null;
    });
  }

  /** Runs arbitrary read-only SQL for diagnostics and tests; returns the first column of the first row. */
  public String queryScalar(String sql) {
    return tx(c -> {
      try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
        return rs.next() ? rs.getString(1) : null;
      }
    });
  }

  // ----------------------------------------------------------- Store

  @Override public int claimShardCount(int proposed) {
    return tx(c -> {
      try (PreparedStatement ps = c.prepareStatement("INSERT INTO cluster (shard_count) "
          + "SELECT CASE WHEN EXISTS (SELECT 1 FROM shards) THEN 1 ELSE ? END ON CONFLICT DO NOTHING")) {
        ps.setInt(1, proposed);
        ps.executeUpdate();
      }
      try (PreparedStatement ps = c.prepareStatement("SELECT shard_count FROM cluster"); ResultSet rs = ps.executeQuery()) {
        rs.next();
        return rs.getInt(1);
      }
    });
  }

  @Override public long acquireFence(int shard, String owner) {
    return tx(c -> {
      try (PreparedStatement ps = c.prepareStatement(
          "INSERT INTO shards (shard_id, epoch, owner) VALUES (?, 1, ?) "
              + "ON CONFLICT (shard_id) DO UPDATE SET epoch = shards.epoch + 1, owner = EXCLUDED.owner RETURNING epoch")) {
        ps.setInt(1, shard);
        ps.setString(2, owner);
        try (ResultSet rs = ps.executeQuery()) {
          rs.next();
          return rs.getLong(1);
        }
      }
    });
  }

  @Override public long currentFence(int shard) {
    return tx(c -> {
      try (PreparedStatement ps = c.prepareStatement("SELECT epoch FROM shards WHERE shard_id = ?")) {
        ps.setInt(1, shard);
        try (ResultSet rs = ps.executeQuery()) { return rs.next() ? rs.getLong(1) : 0L; }
      }
    });
  }

  /**
   * One transaction: (1) read the shard epoch FOR SHARE, so a concurrent
   * takeover must wait for us and we reject a stale token; (2) lock the
   * workflow row FOR UPDATE, serializing appenders so the version check is
   * exact; (3) validate, insert, bump the version. Check order mirrors the
   * in-memory store so both raise identical errors.
   */
  @Override public void appendEvents(int shard, long fence, String workflowId, long expectedVersion, List<Event> events) {
    Connection c = null;
    try {
      c = borrow();
      doAppend(c, shard, fence, workflowId, expectedVersion, events);
      try {
        c.commit();
      } catch (SQLException e) {
        // The commit may or may not have taken effect: exactly the ambiguity the contract warns about.
        throw new StoreException.Unavailable("commit: " + e.getMessage(), e);
      }
    } catch (StoreException e) {
      throw e;
    } catch (SQLException e) {
      throw new StoreException.Unavailable(e.getMessage(), e);
    } catch (AssertionError e) {
      if (c != null) {
        discard(c);
        c = null;
      }
      throw new StoreException.Unavailable("PostgreSQL driver failed during history append", e);
    } finally {
      if (c != null) release(c); // rolls back anything uncommitted, releasing the row locks
    }
  }

  private void doAppend(Connection c, int shard, long fence, String workflowId, long expectedVersion, List<Event> events) throws SQLException {
    long epoch;
    try (PreparedStatement ps = c.prepareStatement("SELECT epoch FROM shards WHERE shard_id = ? FOR SHARE")) {
      ps.setInt(1, shard);
      try (ResultSet rs = ps.executeQuery()) {
        if (!rs.next()) throw new StoreException.StaleFence(); // shard never acquired
        epoch = rs.getLong(1);
      }
    }
    if (fence < epoch) throw new StoreException.StaleFence();

    boolean exists = false, closed = false;
    int wfShard = 0;
    long version = 0;
    try (PreparedStatement ps = c.prepareStatement("SELECT shard_id, version, closed FROM workflows WHERE workflow_id = ? FOR UPDATE")) {
      ps.setString(1, workflowId);
      try (ResultSet rs = ps.executeQuery()) {
        if (rs.next()) {
          exists = true;
          wfShard = rs.getInt(1);
          version = rs.getLong(2);
          closed = rs.getBoolean(3);
        }
      }
    }
    if (exists && wfShard != shard) throw new StoreException.ShardMismatch();
    if (version != expectedVersion) throw new StoreException.VersionConflict();
    if (exists && closed) throw new StoreException.WorkflowClosed();
    if (events.isEmpty()) return;
    for (int i = 0; i < events.size(); i++) {
      if (events.get(i).eventId() != expectedVersion + 1 + i) throw new StoreException.InvalidEvents("event ids must be contiguous");
    }
    if (!exists && events.get(0).type() != EventType.WORKFLOW_STARTED) throw new StoreException.InvalidEvents("first event must be WorkflowStarted");

    if (!exists) {
      try (PreparedStatement ps = c.prepareStatement(
          "INSERT INTO workflows (workflow_id, shard_id, version, closed) VALUES (?, ?, 0, false) ON CONFLICT (workflow_id) DO NOTHING")) {
        ps.setString(1, workflowId);
        ps.setInt(2, shard);
        // Another transaction created it between our lookup and insert: we lost the race for version 0.
        if (ps.executeUpdate() == 0) throw new StoreException.VersionConflict();
      }
    }
    try (PreparedStatement ps = c.prepareStatement("INSERT INTO events (workflow_id, event_id, event_type, data) VALUES (?, ?, ?, ?::jsonb)")) {
      for (Event ev : events) {
        ps.setString(1, workflowId);
        ps.setLong(2, ev.eventId());
        ps.setString(3, ev.type().name());
        ps.setString(4, EventCodec.toJson(ev));
        ps.executeUpdate();
      }
    }
    try (PreparedStatement ps = c.prepareStatement("UPDATE workflows SET version = ?, closed = ? WHERE workflow_id = ?")) {
      ps.setLong(1, expectedVersion + events.size());
      ps.setBoolean(2, events.get(events.size() - 1).type().isTerminal());
      ps.setString(3, workflowId);
      ps.executeUpdate();
    }
    if (events.get(events.size() - 1).type().isTerminal()) {
      try (PreparedStatement ps = c.prepareStatement("DELETE FROM activity_attempts WHERE workflow_id = ?")) {
        ps.setString(1, workflowId);
        ps.executeUpdate();
      }
      try (PreparedStatement ps = c.prepareStatement("DELETE FROM unresolved_activities WHERE workflow_id = ?")) {
        ps.setString(1, workflowId);
        ps.executeUpdate();
      }
    } else {
      try (PreparedStatement ps = c.prepareStatement(
          "DELETE FROM activity_attempts WHERE workflow_id = ? AND scheduled_event_id = ?")) {
        for (Event event : events) {
          long scheduledId = switch (event.type()) {
            case ACTIVITY_COMPLETED -> event.activityCompleted().scheduledEventId();
            case ACTIVITY_FAILED -> event.activityFailed().scheduledEventId();
            default -> 0;
          };
          if (scheduledId == 0) continue;
          ps.setString(1, workflowId);
          ps.setLong(2, scheduledId);
          ps.executeUpdate();
        }
      }
      try (PreparedStatement add = c.prepareStatement("INSERT INTO unresolved_activities (shard_id, workflow_id, scheduled_event_id, data) VALUES (?, ?, ?, ?::jsonb) ON CONFLICT DO NOTHING");
           PreparedStatement remove = c.prepareStatement("DELETE FROM unresolved_activities WHERE workflow_id = ? AND scheduled_event_id = ?")) {
        for (Event event : events) {
          if (event.type() == EventType.ACTIVITY_SCHEDULED) {
            add.setInt(1, shard); add.setString(2, workflowId); add.setLong(3, event.eventId()); add.setString(4, EventCodec.toJson(event)); add.executeUpdate();
          } else {
            long scheduledId = switch (event.type()) {
              case ACTIVITY_COMPLETED -> event.activityCompleted().scheduledEventId();
              case ACTIVITY_FAILED -> event.activityFailed().scheduledEventId();
              default -> 0;
            };
            if (scheduledId != 0) { remove.setString(1, workflowId); remove.setLong(2, scheduledId); remove.executeUpdate(); }
          }
        }
      }
    }
  }

  @Override public int recordAttempt(int shard, long fence, String workflowId, long scheduledEventId) {
    return recordAttempt(shard, fence, workflowId, scheduledEventId, null);
  }

  @Override public int recordAttempt(int shard, long fence, String workflowId, long scheduledEventId, String leaseToken) {
    return tx(c -> {
      // FOR SHARE for the same reason as in appendEvents: a takeover must wait for us.
      try (PreparedStatement ps = c.prepareStatement("SELECT epoch FROM shards WHERE shard_id = ? FOR SHARE")) {
        ps.setInt(1, shard);
        try (ResultSet rs = ps.executeQuery()) {
          if (!rs.next() || fence < rs.getLong(1)) throw new StoreException.StaleFence();
        }
      }
      try (PreparedStatement ps = c.prepareStatement("SELECT shard_id, closed FROM workflows WHERE workflow_id = ? FOR UPDATE")) {
        ps.setString(1, workflowId);
        try (ResultSet rs = ps.executeQuery()) {
          if (rs.next()) {
            if (rs.getInt(1) != shard) throw new StoreException.ShardMismatch();
            if (rs.getBoolean(2)) throw new StoreException.WorkflowClosed();
          }
        }
      }
      try (PreparedStatement ps = c.prepareStatement(
          "INSERT INTO activity_attempts (workflow_id, scheduled_event_id, attempts, attempt_token) VALUES (?, ?, 1, ?) "
              + "ON CONFLICT (workflow_id, scheduled_event_id) DO UPDATE SET attempts = activity_attempts.attempts + 1, "
              + "attempt_token = EXCLUDED.attempt_token RETURNING attempts")) {
        ps.setString(1, workflowId);
        ps.setLong(2, scheduledEventId);
        ps.setString(3, leaseToken);
        try (ResultSet rs = ps.executeQuery()) {
          rs.next();
          return rs.getInt(1);
        }
      }
    });
  }

  @Override public int attemptCount(String workflowId, long scheduledEventId) {
    return tx(c -> {
      try (PreparedStatement ps = c.prepareStatement("SELECT attempts FROM activity_attempts WHERE workflow_id = ? AND scheduled_event_id = ?")) {
        ps.setString(1, workflowId);
        ps.setLong(2, scheduledEventId);
        try (ResultSet rs = ps.executeQuery()) { return rs.next() ? rs.getInt(1) : 0; }
      }
    });
  }

  @Override public boolean isCurrentAttempt(String workflowId, long scheduledEventId, String leaseToken) {
    if (leaseToken == null) return false;
    return tx(c -> {
      try (PreparedStatement ps = c.prepareStatement(
          "SELECT attempt_token FROM activity_attempts WHERE workflow_id = ? AND scheduled_event_id = ?")) {
        ps.setString(1, workflowId);
        ps.setLong(2, scheduledEventId);
        try (ResultSet rs = ps.executeQuery()) { return rs.next() && leaseToken.equals(rs.getString(1)); }
      }
    });
  }

  @Override public List<Event> getHistory(String workflowId) {
    List<Event> out = tx(c -> {
      List<Event> events = new ArrayList<>();
      try (PreparedStatement ps = c.prepareStatement("SELECT data::text FROM events WHERE workflow_id = ? ORDER BY event_id")) {
        ps.setString(1, workflowId);
        try (ResultSet rs = ps.executeQuery()) {
          while (rs.next()) events.add(EventCodec.fromJson(rs.getString(1)));
        }
      }
      return events;
    });
    if (out.isEmpty()) throw new StoreException.NotFound();
    return out;
  }

  @Override public List<String> listOpenWorkflowIds(int shard) {
    return tx(c -> {
      List<String> ids = new ArrayList<>();
      try (PreparedStatement ps = c.prepareStatement("SELECT workflow_id FROM workflows WHERE shard_id = ? AND NOT closed ORDER BY workflow_id")) {
        ps.setInt(1, shard);
        try (ResultSet rs = ps.executeQuery()) {
          while (rs.next()) ids.add(rs.getString(1));
        }
      }
      return ids;
    });
  }

  @Override public List<ScheduledActivity> listUnresolvedActivities(int shard, String afterWorkflowId, long afterEventId, int limit) {
    if (limit <= 0) return List.of();
    return tx(c -> {
      List<ScheduledActivity> out = new ArrayList<>();
      String cursor = afterWorkflowId == null ? "" : " AND (workflow_id, scheduled_event_id) > (?, ?)";
      try (PreparedStatement ps = c.prepareStatement("SELECT workflow_id, data::text FROM unresolved_activities WHERE shard_id = ?" + cursor + " ORDER BY workflow_id, scheduled_event_id LIMIT ?")) {
        ps.setInt(1, shard);
        if (afterWorkflowId == null) ps.setInt(2, limit);
        else { ps.setString(2, afterWorkflowId); ps.setLong(3, afterEventId); ps.setInt(4, limit); }
        try (ResultSet rs = ps.executeQuery()) {
          while (rs.next()) out.add(new ScheduledActivity(rs.getString(1), EventCodec.fromJson(rs.getString(2))));
        }
      }
      return out;
    });
  }
}

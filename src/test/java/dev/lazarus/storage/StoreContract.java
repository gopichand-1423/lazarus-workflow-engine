package dev.lazarus.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.lazarus.history.Event;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The behavioral contract every {@link Store} must satisfy. Subclass it and
 * supply a fresh, empty store; the in-memory store and the PostgreSQL store
 * run this exact suite, so behavior proven under simulation carries over.
 */
public abstract class StoreContract {
  protected abstract Store newStore();

  private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

  static Event started(long id, String wf) {
    return Event.workflowStarted(id, T0, new Event.WorkflowStarted(wf, "t", null));
  }
  static Event sched(long id) {
    return Event.activityScheduled(id, T0, new Event.ActivityScheduled("x", "A", null, 0));
  }
  static Event completed(long id) {
    return Event.workflowCompleted(id, T0, new Event.WorkflowCompleted(null));
  }

  private Store s;
  private long fresh(int shard) { s = newStore(); return s.acquireFence(shard, "owner"); }

  @Test void fenceStrictlyIncreasesAndStartsAtOne() {
    s = newStore();
    assertEquals(0, s.currentFence(0));
    long prev = 0;
    for (int i = 0; i < 5; i++) {
      long f = s.acquireFence(0, "o");
      assertTrue(f > prev, "fence " + f + " not > " + prev);
      prev = f;
    }
    assertEquals(prev, s.currentFence(0));
  }

  @Test void fencesAreIndependentPerShard() {
    s = newStore();
    s.acquireFence(0, "a");
    s.acquireFence(0, "a");
    assertEquals(1, s.acquireFence(1, "b"));
  }

  /** Replay must see the recorded times exactly; a store that rounds them changes what workflow code observes. */
  @Test void timestampsRoundTripToTheNanosecond() {
    long f = fresh(0);
    Instant at = Instant.parse("2026-01-01T00:00:00.123456789Z");
    Instant fire = Instant.parse("2026-01-01T01:00:00.987654321Z");
    s.appendEvents(0, f, "w", 0, List.of(
        Event.workflowStarted(1, at, new Event.WorkflowStarted("w", "t", null)),
        Event.timerStarted(2, at, new Event.TimerStarted("2", fire))));
    List<Event> h = s.getHistory("w");
    assertEquals(at, h.get(0).timestamp());
    assertEquals(at, h.get(1).timestamp());
    assertEquals(fire, h.get(1).timerStarted().fireTime());
  }

  @Test void attemptsAreCountedPerActivityAndSurviveATakeover() {
    long f = fresh(0);
    assertEquals(0, s.attemptCount("w", 2));
    assertEquals(1, s.recordAttempt(0, f, "w", 2));
    assertEquals(2, s.recordAttempt(0, f, "w", 2));
    assertEquals(1, s.recordAttempt(0, f, "w", 3));
    assertEquals(1, s.recordAttempt(0, f, "v", 2));
    long g = s.acquireFence(0, "next");
    assertThrows(StoreException.StaleFence.class, () -> s.recordAttempt(0, f, "w", 2));
    assertEquals(2, s.attemptCount("w", 2), "a rejected write must not count");
    assertEquals(3, s.recordAttempt(0, g, "w", 2));
  }

  @Test void latestAttemptTokenSurvivesTakeoverAndSupersedesOlderTokens() {
    long f = fresh(0);
    s.appendEvents(0, f, "w", 0, List.of(started(1, "w"), sched(2)));
    assertEquals(1, s.recordAttempt(0, f, "w", 2, "lease-1"));
    assertTrue(s.isCurrentAttempt("w", 2, "lease-1"));
    long next = s.acquireFence(0, "next");
    assertTrue(s.isCurrentAttempt("w", 2, "lease-1"), "takeover lost the last attempt token");

    assertEquals(2, s.recordAttempt(0, next, "w", 2, "lease-2"));
    assertFalse(s.isCurrentAttempt("w", 2, "lease-1"), "superseded lease token still identifies the current attempt");
    assertTrue(s.isCurrentAttempt("w", 2, "lease-2"));
    s.appendEvents(0, next, "w", 2, List.of(Event.activityFailed(3, T0, new Event.ActivityFailed(2, "failed"))));
    assertFalse(s.isCurrentAttempt("w", 2, "lease-2"), "resolved activity retained its lease token");
  }

  @Test void attemptsAreRemovedWithTheirOutcomeAndWorkflowClosure() {
    long f = fresh(0);
    s.appendEvents(0, f, "w", 0, List.of(started(1, "w"), sched(2), sched(3)));
    assertEquals(1, s.recordAttempt(0, f, "w", 2));
    assertEquals(2, s.recordAttempt(0, f, "w", 2));
    assertEquals(1, s.recordAttempt(0, f, "w", 3));

    s.appendEvents(0, f, "w", 3, List.of(Event.activityCompleted(4, T0,
        new Event.ActivityCompleted(2, new byte[] {1}))));
    assertEquals(0, s.attemptCount("w", 2), "completed activity retained its attempt count");
    assertEquals(1, s.attemptCount("w", 3), "another activity's count was removed");

    s.appendEvents(0, f, "w", 4, List.of(Event.activityFailed(5, T0, new Event.ActivityFailed(3, "failed"))));
    assertEquals(0, s.attemptCount("w", 3), "failed activity retained its attempt count");

    s.appendEvents(0, f, "w", 5, List.of(sched(6)));
    assertEquals(1, s.recordAttempt(0, f, "w", 6));
    s.appendEvents(0, f, "w", 6, List.of(completed(7)));
    assertEquals(0, s.attemptCount("w", 6), "terminal workflow retained its pending attempt count");
  }

  @Test void unresolvedActivityPagesAreBoundedOrderedAndRemoveResolvedWork() {
    long f = fresh(0);
    List<Event> events = new ArrayList<>();
    events.add(started(1, "w"));
    for (int i = 0; i < 600; i++) events.add(sched(i + 2));
    s.appendEvents(0, f, "w", 0, events);
    List<Store.ScheduledActivity> first = s.listUnresolvedActivities(0, null, 0, 256);
    assertEquals(256, first.size(), "the store must honor the page bound");
    assertEquals(2, first.get(0).event().eventId());
    assertEquals(257, first.get(255).event().eventId());
    List<Store.ScheduledActivity> second = s.listUnresolvedActivities(0, "w", 257, 256);
    assertEquals(256, second.size());
    assertEquals(258, second.get(0).event().eventId());
    s.appendEvents(0, f, "w", 601, List.of(Event.activityCompleted(602, T0,
        new Event.ActivityCompleted(2, new byte[] {1}))));
    assertEquals(3, s.listUnresolvedActivities(0, null, 0, 1).getFirst().event().eventId(),
        "resolved activities must disappear from the next indexed page");
    assertEquals(599, countUnresolvedPages(0));
  }

  private int countUnresolvedPages(int shard) {
    int count = 0;
    String afterWorkflow = null;
    long afterEvent = 0;
    while (true) {
      List<Store.ScheduledActivity> page = s.listUnresolvedActivities(shard, afterWorkflow, afterEvent, 73);
      count += page.size();
      if (page.size() < 73) return count;
      Store.ScheduledActivity last = page.get(page.size() - 1);
      afterWorkflow = last.workflowId();
      afterEvent = last.event().eventId();
    }
  }

  @Test void closedWorkflowCannotGainAnotherAttempt() {
    long f = fresh(0);
    s.appendEvents(0, f, "w", 0, List.of(started(1, "w"), completed(2)));
    assertThrows(StoreException.WorkflowClosed.class, () -> s.recordAttempt(0, f, "w", 3));
    assertEquals(0, s.attemptCount("w", 3));
  }

  @Test void attemptWritesStayOnTheirWorkflowShard() {
    s = newStore();
    long f0 = s.acquireFence(0, "owner"), f1 = s.acquireFence(1, "owner");
    s.appendEvents(0, f0, "w", 0, List.of(started(1, "w")));
    assertThrows(StoreException.ShardMismatch.class, () -> s.recordAttempt(1, f1, "w", 2));
    assertEquals(0, s.attemptCount("w", 2));
  }

  @Test void theFirstShardCountStands() {
    s = newStore();
    assertEquals(4, s.claimShardCount(4));
    assertEquals(4, s.claimShardCount(8));
  }

  /** Data written before the count was recorded all lives in shard 0. */
  @Test void aDatabaseAlreadyInUseHasOneShard() {
    s = newStore();
    s.acquireFence(0, "o");
    assertEquals(1, s.claimShardCount(4));
  }

  @Test void staleFenceRejectedAndLeavesNoTrace() {
    s = newStore();
    long old = s.acquireFence(0, "A");
    s.appendEvents(0, old, "w", 0, List.of(started(1, "w")));
    long cur = s.acquireFence(0, "B");
    assertThrows(StoreException.StaleFence.class, () -> s.appendEvents(0, old, "w", 1, List.of(sched(2))));
    assertEquals(1, s.getHistory("w").size(), "a stale write left a trace");
    s.appendEvents(0, cur, "w", 1, List.of(sched(2))); // the current owner must still be able to write
  }

  @Test void unfencedShardRejectsWrites() {
    s = newStore();
    assertThrows(StoreException.StaleFence.class, () -> s.appendEvents(0, 0, "w", 0, List.of(started(1, "w"))));
  }

  @Test void versionConflict() {
    long f = fresh(0);
    s.appendEvents(0, f, "w", 0, List.of(started(1, "w")));
    assertThrows(StoreException.VersionConflict.class, () -> s.appendEvents(0, f, "w", 0, List.of(started(1, "w"))));
    assertThrows(StoreException.VersionConflict.class, () -> s.appendEvents(0, f, "w", 5, List.of(sched(6))));
  }

  @Test void eventIdsMustBeContiguous() {
    long f = fresh(0);
    assertThrows(StoreException.InvalidEvents.class, () -> s.appendEvents(0, f, "w", 0, List.of(started(2, "w"))));
    s.appendEvents(0, f, "w", 0, List.of(started(1, "w")));
    assertThrows(StoreException.InvalidEvents.class, () -> s.appendEvents(0, f, "w", 1, List.of(sched(2), sched(4))));
    assertEquals(1, s.getHistory("w").size(), "an invalid batch must be rejected atomically");
  }

  @Test void firstEventMustBeWorkflowStarted() {
    long f = fresh(0);
    assertThrows(StoreException.InvalidEvents.class, () -> s.appendEvents(0, f, "w", 0, List.of(sched(1))));
    assertThrows(StoreException.NotFound.class, () -> s.getHistory("w"));
  }

  @Test void nothingAppendedAfterTerminalEvent() {
    long f = fresh(0);
    s.appendEvents(0, f, "w", 0, List.of(started(1, "w"), completed(2)));
    assertThrows(StoreException.WorkflowClosed.class, () -> s.appendEvents(0, f, "w", 2, List.of(completed(3))));
  }

  @Test void getHistoryNotFoundAndOrdering() {
    long f = fresh(0);
    assertThrows(StoreException.NotFound.class, () -> s.getHistory("nope"));
    s.appendEvents(0, f, "w", 0, List.of(started(1, "w")));
    s.appendEvents(0, f, "w", 1, List.of(sched(2), sched(3)));
    List<Event> h = s.getHistory("w");
    for (int i = 0; i < h.size(); i++) assertEquals(i + 1, h.get(i).eventId());
  }

  @Test void returnedHistoryIsACopy() {
    long f = fresh(0);
    s.appendEvents(0, f, "w", 0, List.of(started(1, "w")));
    List<Event> h = s.getHistory("w");
    try { h.clear(); } catch (UnsupportedOperationException ignored) { /* an immutable list is fine too */ }
    assertEquals(1, s.getHistory("w").size(), "mutating a returned list changed stored history");
  }

  @Test void inputListIsCopiedOnAppend() {
    long f = fresh(0);
    List<Event> in = new ArrayList<>(List.of(started(1, "w")));
    s.appendEvents(0, f, "w", 0, in);
    in.clear();
    assertEquals(1, s.getHistory("w").size(), "mutating the appended list changed stored history");
  }

  @Test void listOpenIsPerShardSortedAndExcludesClosed() {
    s = newStore();
    long f0 = s.acquireFence(0, "o"), f1 = s.acquireFence(1, "o");
    s.appendEvents(0, f0, "b", 0, List.of(started(1, "b")));
    s.appendEvents(0, f0, "a", 0, List.of(started(1, "a")));
    s.appendEvents(0, f0, "done", 0, List.of(started(1, "done"), completed(2)));
    s.appendEvents(1, f1, "other", 0, List.of(started(1, "other")));
    assertEquals(List.of("a", "b"), s.listOpenWorkflowIds(0));
    assertEquals(List.of("other"), s.listOpenWorkflowIds(1));
  }

  @Test void workflowCannotMoveShards() {
    s = newStore();
    long f0 = s.acquireFence(0, "o"), f1 = s.acquireFence(1, "o");
    s.appendEvents(0, f0, "w", 0, List.of(started(1, "w")));
    assertThrows(StoreException.ShardMismatch.class, () -> s.appendEvents(1, f1, "w", 1, List.of(sched(2))));
  }
}

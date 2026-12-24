package dev.lazarus.engine;

import dev.lazarus.history.Event;
import dev.lazarus.history.EventType;
import dev.lazarus.workflow.ActivityOptions;
import dev.lazarus.workflow.CommandSink;
import dev.lazarus.workflow.Dispatcher;
import dev.lazarus.workflow.Future;
import dev.lazarus.workflow.WorkflowFn;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * The replay core: one in-process, replay-capable run of a single workflow.
 * Running a workflow against an empty history (fresh start) and against a
 * history with a thousand events (resuming after a crash) are the same code
 * path. Nothing here touches a network or database: the Execution only
 * produces new history events and says what to do with them (persist, then
 * dispatch). Not safe for concurrent use.
 *
 * <p>Always {@link #close()} an Execution you abandon, or its parked
 * coroutine threads leak.
 */
public final class Execution implements CommandSink {
  private final String workflowId;
  private final byte[] input;
  private final WorkflowFn fn;

  /** The decisions the workflow itself originated, in order; {@code cursor} is how far replay has matched. */
  private final List<Event> decisionEvents = new ArrayList<>();
  private int cursor;

  /**
   * epochs[i] = how many completion events precede decisionEvents[i] in
   * history. A decision must be re-issued in the same "epoch": after exactly
   * that many completions were delivered, so replay observes the ORDER in
   * which the outside world answered (e.g. which of two racing futures won).
   */
  private final List<Integer> epochs = new ArrayList<>();
  private final ArrayDeque<Event> replayQueue = new ArrayDeque<>();
  private int delivered;

  private final Map<Long, Future> open = new HashMap<>();
  private final Map<Future, Long> timerOf = new IdentityHashMap<>();

  private long nextEventId;
  private final List<Event> pending = new ArrayList<>();
  private Instant taskTime;

  private Dispatcher dispatcher;
  private boolean done, nonDet;
  private byte[] result;
  private String failure;
  private Throwable terminalError;

  /** @param history non-empty; history[0] must be WorkflowStarted (see {@link #startedEvent}) */
  public Execution(WorkflowFn fn, List<Event> history) {
    if (history.isEmpty() || history.get(0).type() != EventType.WORKFLOW_STARTED) {
      throw new IllegalArgumentException("engine: history must start with WorkflowStarted");
    }
    this.fn = fn;
    Event.WorkflowStarted start = history.get(0).workflowStarted();
    this.workflowId = start.workflowId();
    this.input = start.input();
    this.nextEventId = history.get(history.size() - 1).eventId() + 1;

    int completionsSeen = 0;
    for (int i = 1; i < history.size(); i++) { // [0] is consumed by construction, never matched
      Event ev = history.get(i);
      if (isDecision(ev.type())) {
        decisionEvents.add(ev);
        epochs.add(completionsSeen);
      } else if (isCompletion(ev.type())) {
        replayQueue.add(ev);
        completionsSeen++;
      }
    }
  }

  /** The one way a workflow's history comes into existence: "decide to start" is distinct from "replay". */
  public static Event startedEvent(String workflowId, String workflowType, byte[] input, Instant now) {
    return Event.workflowStarted(1, now, new Event.WorkflowStarted(workflowId, workflowType, input));
  }

  private static boolean isDecision(EventType t) {
    return switch (t) {
      case WORKFLOW_STARTED, ACTIVITY_SCHEDULED, TIMER_STARTED, TIMER_CANCELLED, SIDE_EFFECT_RECORDED,
          WORKFLOW_COMPLETED, WORKFLOW_FAILED -> true;
      default -> false;
    };
  }

  private static boolean isCompletion(EventType t) {
    return t == EventType.ACTIVITY_COMPLETED || t == EventType.ACTIVITY_FAILED || t == EventType.TIMER_FIRED;
  }

  private static boolean sameBytes(byte[] a, byte[] b) {
    return Arrays.equals(a == null ? new byte[0] : a, b == null ? new byte[0] : b); // nil and empty are the same input
  }

  // ------------------------------------------------------------ driving

  /**
   * Runs the workflow as far forward as it can go, through replay and then
   * through genuinely new commands, given that the time is {@code now}.
   * {@link #pending()} then reports what was decided; nothing is persisted or
   * dispatched here.
   */
  public void step(Instant now) {
    if (done) throw new IllegalStateException("engine: execution already terminal");
    taskTime = now;
    if (dispatcher == null) dispatcher = new Dispatcher(this, ctx -> fn.run(ctx, input));

    while (true) {
      dispatcher.drain();
      if (dispatcher.isFinished() || replayQueue.isEmpty()) break;
      // Everything decided BEFORE the next recorded completion must have been
      // re-issued by now; an earlier decision replay never produced means the code diverged.
      if (cursor < decisionEvents.size() && epochs.get(cursor) <= delivered) {
        Event evt = decisionEvents.get(cursor);
        failNonDeterministic(new NonDeterminismError(workflowId, evt.eventId(),
            "history recorded " + evt.type() + " here but replay blocked without issuing it"));
        return;
      }
      Event ev = replayQueue.poll();
      NonDeterminismError nd = deliver(ev);
      if (nd != null) {
        failNonDeterministic(nd);
        return;
      }
      delivered++;
    }

    if (dispatcher.isFinished()) {
      Throwable err = dispatcher.error();
      if (err instanceof NonDeterminismError nd) {
        // A code/history mismatch is NOT a workflow outcome and must never be
        // persisted as WorkflowFailed (that would turn a bad deploy into
        // permanent data corruption). Surface it as a distinct state.
        failNonDeterministic(nd);
        return;
      }
      NonDeterminismError nd = recordTerminal(dispatcher.result(), err);
      if (nd != null) {
        failNonDeterministic(nd);
        return;
      }
    }
    if (done) dispatcher.close(); // release coroutines still parked
  }

  /**
   * Delivers a new external result (an activity completing or failing, a
   * timer firing) and resumes the workflow. {@code failure == null} means success.
   */
  public void applyCompletion(Instant now, long scheduledEventId, byte[] result, String failure) {
    if (done) throw new IllegalStateException("engine: execution already terminal");
    Future f = open.get(scheduledEventId);
    if (f == null) throw new IllegalStateException("engine: no open command for event " + scheduledEventId);
    open.remove(scheduledEventId);

    Event completed = null;
    for (Event d : decisionEvents) {
      if (d.eventId() == scheduledEventId) { completed = d; break; }
    }
    Event ev;
    if (completed != null && completed.type() == EventType.ACTIVITY_SCHEDULED) {
      ev = failure != null
          ? Event.activityFailed(nextEventId, now, new Event.ActivityFailed(scheduledEventId, failure))
          : Event.activityCompleted(nextEventId, now, new Event.ActivityCompleted(scheduledEventId, result));
    } else if (completed != null && completed.type() == EventType.TIMER_STARTED) {
      ev = Event.timerFired(nextEventId, now, new Event.TimerFired(scheduledEventId));
    } else {
      throw new IllegalStateException("engine: event " + scheduledEventId + " is not an activity or timer");
    }
    nextEventId++;
    pending.add(ev);
    f.resolve(failure != null ? null : result, failure);
    step(now);
  }

  /**
   * Returns and clears the new events decided since the last call. The caller
   * MUST durably persist them (with the shard's fencing token) BEFORE acting
   * on any of them, so a crash between "decided" and "acted on" can only cause
   * a harmless redelivery, never a lost decision.
   */
  public List<Event> pending() {
    List<Event> p = new ArrayList<>(pending);
    pending.clear();
    return p;
  }

  /** Releases the threads of an execution being abandoned mid-flight. Idempotent. */
  public void close() {
    if (dispatcher != null) dispatcher.close();
  }

  public boolean isDone() { return done; }

  /** True if replay diverged from history; {@link #nonDeterminism()} has the details. */
  public boolean isNonDeterministic() { return nonDet; }

  public NonDeterminismError nonDeterminism() { return nonDet ? (NonDeterminismError) terminalError : null; }

  /** The result of a workflow that completed, else null. */
  public byte[] result() { return result; }

  /** The failure message of a workflow that failed, else null. */
  public String failure() { return failure; }

  /** True while the activity/timer scheduled at {@code eventId} is still awaiting its outcome. */
  public boolean isOpen(long eventId) { return open.containsKey(eventId); }

  // -------------------------------------------------------- internals

  private void failNonDeterministic(NonDeterminismError nd) {
    done = true;
    nonDet = true;
    terminalError = nd;
    failure = nd.getMessage();
    dispatcher.close();
  }

  /** Reconciles the dispatcher's final outcome with history. Returns a mismatch, else null. */
  private NonDeterminismError recordTerminal(byte[] res, Throwable err) {
    Event evt;
    String msg = err == null ? null : (err.getMessage() != null ? err.getMessage() : err.toString());
    if (err != null) {
      evt = Event.workflowFailed(nextEventId, taskTime, new Event.WorkflowFailed(msg));
    } else {
      evt = Event.workflowCompleted(nextEventId, taskTime, new Event.WorkflowCompleted(res));
    }
    if (cursor < decisionEvents.size()) {
      // Replaying: history already recorded a terminal event here. Confirm and advance past it.
      Event existing = decisionEvents.get(cursor);
      if (existing.type() != evt.type()) {
        return new NonDeterminismError(workflowId, existing.eventId(),
            "replay produced terminal event " + evt.type() + " but history recorded " + existing.type());
      }
      cursor++;
    } else {
      nextEventId++;
      pending.add(evt);
    }
    done = true;
    result = err == null ? res : null;
    failure = msg;
    terminalError = err;
    return null;
  }

  /** Hands one recorded completion to the workflow by resolving the Future of the command it answers. */
  private NonDeterminismError deliver(Event ev) {
    long target;
    byte[] res = null;
    String err = null;
    switch (ev.type()) {
      case ACTIVITY_COMPLETED -> { target = ev.activityCompleted().scheduledEventId(); res = ev.activityCompleted().result(); }
      case ACTIVITY_FAILED -> { target = ev.activityFailed().scheduledEventId(); err = ev.activityFailed().error(); }
      case TIMER_FIRED -> target = ev.timerFired().startedEventId();
      default -> throw new IllegalStateException("not a completion: " + ev.type());
    }
    Future f = open.remove(target);
    if (f == null) {
      return new NonDeterminismError(workflowId, ev.eventId(),
          "history has a " + ev.type() + " for event " + target + ", but replay never issued (or already completed) that command");
    }
    f.resolve(res, err);
    return null;
  }

  /**
   * The next not-yet-matched decision from history, if replay is still inside
   * recorded history. Enforces the epoch rule: a decision recorded after N
   * completions may not be re-issued before the Nth was delivered, otherwise
   * replay would decide with information the original run did not yet have.
   */
  private Event nextRecorded() {
    if (cursor >= decisionEvents.size()) return null;
    Event evt = decisionEvents.get(cursor);
    if (epochs.get(cursor) > delivered) {
      throw new NonDeterminismError(workflowId, evt.eventId(),
          "replay issued a command before " + epochs.get(cursor) + " completion(s) were delivered, but history recorded "
              + evt.type() + " only after " + epochs.get(cursor));
    }
    return evt;
  }

  private void recordLive(Event evt) {
    decisionEvents.add(evt);
    epochs.add(delivered);
    cursor++;
    nextEventId++;
    pending.add(evt);
  }

  // ------------------------------------------------------ CommandSink

  @Override public Future scheduleActivity(String activityType, byte[] input, ActivityOptions opts) {
    Future f = Future.create();
    Event evt = nextRecorded();
    if (evt != null) {
      if (evt.type() != EventType.ACTIVITY_SCHEDULED) {
        throw new NonDeterminismError(workflowId, evt.eventId(),
            "replay called executeActivity(" + activityType + ") but history has " + evt.type());
      }
      Event.ActivityScheduled a = evt.activityScheduled();
      if (!a.activityType().equals(activityType) || !sameBytes(a.input(), input)) {
        throw new NonDeterminismError(workflowId, evt.eventId(),
            "replay scheduled activity \"" + activityType + "\" but history recorded \"" + a.activityType() + "\"");
      }
      cursor++;
      open.put(evt.eventId(), f); // resolved later, when its completion is delivered in history order
      return f;
    }
    Event live = Event.activityScheduled(nextEventId, taskTime,
        new Event.ActivityScheduled(Long.toString(nextEventId), activityType, input, opts.maxAttempts()));
    recordLive(live);
    open.put(live.eventId(), f);
    return f;
  }

  @Override public Future startTimer(Duration d) {
    Future f = Future.create();
    Event evt = nextRecorded();
    if (evt != null) {
      if (evt.type() != EventType.TIMER_STARTED) {
        throw new NonDeterminismError(workflowId, evt.eventId(), "replay called newTimer but history has " + evt.type());
      }
      cursor++;
      open.put(evt.eventId(), f);
      timerOf.put(f, evt.eventId());
      return f;
    }
    Event live = Event.timerStarted(nextEventId, taskTime,
        new Event.TimerStarted(Long.toString(nextEventId), taskTime.plus(d)));
    recordLive(live);
    open.put(live.eventId(), f);
    timerOf.put(f, live.eventId());
    return f;
  }

  @Override public void cancelTimer(Future timer) {
    Long id = timerOf.get(timer);
    if (id == null) return;            // not a timer created by this execution
    if (!open.containsKey(id)) return; // already fired or cancelled
    Event evt = nextRecorded();
    if (evt != null) {
      if (evt.type() != EventType.TIMER_CANCELLED || evt.timerCancelled().startedEventId() != id) {
        throw new NonDeterminismError(workflowId, evt.eventId(),
            "replay cancelled timer " + id + " but history has " + evt.type());
      }
      cursor++;
    } else {
      recordLive(Event.timerCancelled(nextEventId, taskTime, new Event.TimerCancelled(id)));
    }
    open.remove(id);
    timer.resolve(null, "timer cancelled");
  }

  @Override public byte[] sideEffect(Supplier<byte[]> fn) {
    Event evt = nextRecorded();
    if (evt != null) {
      if (evt.type() != EventType.SIDE_EFFECT_RECORDED) {
        throw new NonDeterminismError(workflowId, evt.eventId(), "replay called sideEffect but history has " + evt.type());
      }
      cursor++;
      return evt.sideEffect().value();
    }
    byte[] val = fn.get();
    recordLive(Event.sideEffect(nextEventId, taskTime, new Event.SideEffect(Long.toString(nextEventId), val)));
    return val;
  }

  /** Implemented via sideEffect so it is just as replay-safe: recorded once, replayed identically. */
  @Override public Instant now() {
    byte[] b = sideEffect(() -> taskTime.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
    return Instant.parse(new String(b, java.nio.charset.StandardCharsets.UTF_8));
  }
}

package dev.lazarus.sdk;

import com.google.protobuf.ByteString;
import dev.lazarus.api.PollRequest;
import dev.lazarus.api.RespondWorkflowTaskRequest;
import dev.lazarus.api.WorkflowTask;
import dev.lazarus.engine.Execution;
import dev.lazarus.history.Event;
import dev.lazarus.history.EventCodec;
import dev.lazarus.workflow.WorkflowFn;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Polls for workflow tasks and replays them. This is where deterministic
 * replay happens: the server hands over a workflow's complete history, the
 * worker rebuilds its state by replaying it through {@link Execution} (which
 * checks for non-determinism as it goes), and sends back only the NEW events
 * the workflow decided on. Workflow code therefore runs in the worker
 * process, never in the server.
 */
public final class WorkflowWorker {
  private final LazarusClient client;
  private final String id;
  private final Map<String, WorkflowFn> workflows;
  private final int concurrency;
  private final Consumer<String> log;
  private final AtomicBoolean running = new AtomicBoolean();
  private final AtomicBoolean reportedRejection = new AtomicBoolean();
  private final List<Thread> threads = new ArrayList<>();

  public WorkflowWorker(LazarusClient client, String id, Map<String, WorkflowFn> workflows, int concurrency, Consumer<String> log) {
    this.client = client;
    this.id = id;
    this.workflows = workflows;
    this.concurrency = Math.max(1, concurrency);
    this.log = log == null ? s -> {} : log;
  }

  public WorkflowWorker(LazarusClient client, String id, Map<String, WorkflowFn> workflows) { this(client, id, workflows, 1, null); }

  public synchronized WorkflowWorker start() {
    if (!running.compareAndSet(false, true)) return this;
    for (int i = 0; i < concurrency; i++) {
      Thread t = Thread.ofPlatform().daemon().name("wf-poller-" + id + "-" + i).start(this::loop);
      threads.add(t);
    }
    return this;
  }

  /** Stops polling; in-flight tasks finish, then the pollers exit. */
  public synchronized void stop() {
    running.set(false);
    for (Thread t : threads) {
      try {
        t.join(5000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    threads.clear();
  }

  private void loop() {
    while (running.get()) {
      try {
        WorkflowTask task = client.worker.pollWorkflowTask(PollRequest.newBuilder().setWorkerId(id).build());
        if (task.getHasTask()) handle(task);
      } catch (StatusRuntimeException e) {
        // Retrying cannot fix a wrong token, so say so once even if no log was supplied.
        if (e.getStatus().getCode() == Status.Code.UNAUTHENTICATED && reportedRejection.compareAndSet(false, true)) {
          String message = "workflow worker " + id + " is rejected by the server: " + e.getStatus().getDescription();
          log.accept(message);
          System.getLogger(WorkflowWorker.class.getName()).log(System.Logger.Level.WARNING, message);
        }
        sleep(50); // server down, zombie, or transient: back off and retry
      } catch (RuntimeException e) {
        log.accept("workflow worker " + id + ": " + e);
        sleep(50);
      }
    }
  }

  private void handle(WorkflowTask task) {
    WorkflowFn fn = workflows.get(task.getWorkflowType());
    if (fn == null) {
      log.accept("workflow " + task.getWorkflowId() + ": no implementation registered for type \"" + task.getWorkflowType() + "\"");
      return; // the lease lapses and another worker (with the code) gets it
    }
    List<Event> hist = new ArrayList<>(task.getHistoryCount());
    for (dev.lazarus.api.Event pe : task.getHistoryList()) hist.add(EventCodec.fromJson(pe.getJson().toByteArray()));

    Execution exec = new Execution(fn, hist);
    try {
      exec.step(Instant.now());
      if (exec.isNonDeterministic()) {
        // The code no longer matches this workflow's history. Never answer with decisions: leave the task
        // to lapse so the problem is visible (and fixable by redeploying) instead of corrupting history.
        log.accept("workflow " + task.getWorkflowId() + ": " + exec.nonDeterminism().getMessage());
        return;
      }
      RespondWorkflowTaskRequest.Builder req = RespondWorkflowTaskRequest.newBuilder()
          .setToken(task.getToken()).setWorkflowId(task.getWorkflowId()).setExpectedVersion(hist.size());
      for (Event ev : exec.pending()) {
        req.addNewEvents(dev.lazarus.api.Event.newBuilder().setEventId(ev.eventId()).setType(ev.type().name())
            .setJson(ByteString.copyFromUtf8(EventCodec.toJson(ev))));
      }
      try {
        client.worker.respondWorkflowTask(req.build());
      } catch (StatusRuntimeException e) {
        log.accept("workflow " + task.getWorkflowId() + ": server rejected the decision: " + e.getStatus());
      }
    } finally {
      exec.close();
    }
  }

  private static void sleep(long ms) {
    try {
      Thread.sleep(ms);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}

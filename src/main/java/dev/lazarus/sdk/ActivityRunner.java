package dev.lazarus.sdk;

import com.google.protobuf.ByteString;
import dev.lazarus.activity.ActivityContext;
import dev.lazarus.activity.ActivityRegistry;
import dev.lazarus.api.ActivityTask;
import dev.lazarus.api.HeartbeatRequest;
import dev.lazarus.api.PollRequest;
import dev.lazarus.api.RespondActivityCompletedRequest;
import dev.lazarus.api.RespondActivityFailedRequest;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** Polls for activity tasks, runs them (with heartbeats and failure capture), and reports the outcome. */
public final class ActivityRunner {
  private final LazarusClient client;
  private final String id;
  private final ActivityRegistry registry;
  private final int concurrency;
  private final Consumer<String> log;
  private final AtomicBoolean running = new AtomicBoolean();
  private final AtomicBoolean reportedRejection = new AtomicBoolean();
  private final List<Thread> threads = new ArrayList<>();

  public ActivityRunner(LazarusClient client, String id, ActivityRegistry registry, int concurrency, Consumer<String> log) {
    this.client = client;
    this.id = id;
    this.registry = registry;
    this.concurrency = Math.max(1, concurrency);
    this.log = log == null ? s -> {} : log;
  }

  public ActivityRunner(LazarusClient client, String id, ActivityRegistry registry) { this(client, id, registry, 1, null); }

  public synchronized ActivityRunner start() {
    if (!running.compareAndSet(false, true)) return this;
    for (int i = 0; i < concurrency; i++) threads.add(Thread.ofPlatform().daemon().name("act-poller-" + id + "-" + i).start(this::loop));
    return this;
  }

  /** Stops polling; in-flight activities finish, then the pollers exit. */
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
        ActivityTask task = client.worker.pollActivityTask(PollRequest.newBuilder().setWorkerId(id).build());
        if (task.getHasTask()) run(task);
      } catch (StatusRuntimeException e) {
        // Retrying cannot fix a wrong token, so say so once even if no log was supplied.
        if (e.getStatus().getCode() == Status.Code.UNAUTHENTICATED && reportedRejection.compareAndSet(false, true)) {
          String message = "activity runner " + id + " is rejected by the server: " + e.getStatus().getDescription();
          log.accept(message);
          System.getLogger(ActivityRunner.class.getName()).log(System.Logger.Level.WARNING, message);
        }
        sleep(50);
      } catch (RuntimeException e) {
        log.accept("activity runner " + id + ": " + e);
        sleep(50);
      }
    }
  }

  private void run(ActivityTask task) {
    var fn = registry.get(task.getActivityType());
    if (fn.isEmpty()) {
      fail(task, "no implementation registered for \"" + task.getActivityType() + "\"");
      return;
    }
    ActivityContext ctx = new ActivityContext(task.getWorkflowId(), task.getScheduledEventId(), task.getAttempt(), () -> {
      try {
        client.worker.recordActivityHeartbeat(HeartbeatRequest.newBuilder().setToken(task.getToken()).build());
      } catch (StatusRuntimeException ignored) {
        // the lease lapsed; another worker will take over
      }
    });
    byte[] out;
    try {
      out = fn.get().run(ctx, task.getInput().toByteArray());
    } catch (Throwable t) {
      fail(task, t.getMessage() != null ? t.getMessage() : t.toString());
      return;
    }
    try {
      client.worker.respondActivityCompleted(RespondActivityCompletedRequest.newBuilder()
          .setToken(task.getToken()).setWorkflowId(task.getWorkflowId()).setScheduledEventId(task.getScheduledEventId())
          .setResult(out == null ? ByteString.EMPTY : ByteString.copyFrom(out)).build());
    } catch (StatusRuntimeException e) {
      log.accept("activity " + task.getWorkflowId() + "/" + task.getScheduledEventId() + ": could not report completion: " + e.getStatus());
    }
  }

  private void fail(ActivityTask task, String message) {
    try {
      client.worker.respondActivityFailed(RespondActivityFailedRequest.newBuilder()
          .setToken(task.getToken()).setWorkflowId(task.getWorkflowId()).setScheduledEventId(task.getScheduledEventId()).setError(message).build());
    } catch (StatusRuntimeException e) {
      log.accept("activity " + task.getWorkflowId() + "/" + task.getScheduledEventId() + ": could not report failure: " + e.getStatus());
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

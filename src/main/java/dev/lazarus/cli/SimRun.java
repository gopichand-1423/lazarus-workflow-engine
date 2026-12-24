package dev.lazarus.cli;

import dev.lazarus.examples.paymentsaga.SimOptions;
import dev.lazarus.history.Event;
import dev.lazarus.sim.SimResult;
import dev.lazarus.sim.Simulator;
import java.time.Duration;
import java.util.List;
import java.util.TreeSet;

/**
 * Drives the deterministic simulator against the payment saga from the
 * command line: a SWEEP of many seeds (the CI mode, "did anything break") or
 * ONE seed replayed in detail (the debugging mode). Because the simulator is
 * seeded end to end, {@code --seed=N} after a failing sweep reproduces that
 * exact failure every time.
 */
public final class SimRun {
  private SimRun() {}

  public static void main(String[] args) {
    SimOptions o = SimOptions.standard(0);
    long seed = -1, start = 0;
    int seeds = 500;
    boolean verify = false;
    for (String a : args) {
      String[] kv = a.replaceFirst("^--?", "").split("=", 2);
      String k = kv[0], v = kv.length > 1 ? kv[1] : "true";
      switch (k) {
        case "seed" -> seed = Long.parseLong(v);
        case "seeds" -> seeds = Integer.parseInt(v);
        case "start" -> start = Long.parseLong(v);
        case "workflows" -> o.workflows = Integer.parseInt(v);
        case "activity-fail" -> o.activityFail = Double.parseDouble(v);
        case "storage-fail" -> o.storageFail = Double.parseDouble(v);
        case "storage-ambiguous" -> o.storageAmbiguous = Double.parseDouble(v);
        case "worker-crash" -> o.workerCrash = Double.parseDouble(v);
        case "net-drop" -> o.netDrop = Double.parseDouble(v);
        case "net-dup" -> o.netDup = Double.parseDouble(v);
        case "max-attempts" -> o.maxAttempts = Integer.parseInt(v);
        case "retry-backoff-seconds" -> o.retryBackoff = Duration.ofSeconds(Long.parseLong(v));
        case "failover" -> o.failover = Double.parseDouble(v);
        case "inject-bug" -> o.injectBug = Boolean.parseBoolean(v);
        case "break-fencing" -> o.breakFencing = Boolean.parseBoolean(v);
        case "verify-determinism" -> verify = Boolean.parseBoolean(v);
        default -> {
          System.err.println("unknown flag: " + a);
          System.exit(2);
        }
      }
    }
    if (verify) System.exit(verify(start, seeds, o));
    System.exit(seed >= 0 ? one(seed, o) : sweep(start, seeds, o));
  }

  private static String replay(long seed, SimOptions o) {
    return "java -cp ... dev.lazarus.cli.SimRun --seed=" + seed + " --workflows=" + o.workflows + " --activity-fail=" + o.activityFail
        + " --storage-fail=" + o.storageFail + " --net-drop=" + o.netDrop + " --net-dup=" + o.netDup + " --max-attempts=" + o.maxAttempts
        + " --failover=" + o.failover + " --storage-ambiguous=" + o.storageAmbiguous + " --worker-crash=" + o.workerCrash
        + " --retry-backoff-seconds=" + o.retryBackoff.toSeconds()
        + (o.injectBug ? " --inject-bug=true" : "") + (o.breakFencing ? " --break-fencing=true" : "");
  }

  private static int sweep(long start, int count, SimOptions o) {
    int completed = 0, failed = 0, failovers = 0, rejected = 0, ambiguous = 0, crashes = 0;
    SimResult firstFailure = null;
    for (int i = 0; i < count; i++) {
      SimResult r = Simulator.run(o.withSeed(start + i).toConfig());
      completed += r.completed(); failed += r.failed(); failovers += r.failovers(); rejected += r.zombieWritesRejected();
      ambiguous += r.ambiguousCommits(); crashes += r.workerCrashes();
      if ((!r.violations().isEmpty() || r.stillOpen() > 0) && firstFailure == null) firstFailure = r;
    }
    System.out.printf("ran seeds %d..%d (%d runs x %d workflows): %d completed, %d failed; %d failovers, %d zombie writes rejected by fencing, %d ambiguous commits, %d worker crashes%n",
        start, start + count - 1, count, o.workflows, completed, failed, failovers, rejected, ambiguous, crashes);
    if (firstFailure == null) {
      System.out.println("PASS: no invariant violations, no hung workflows");
      return 0;
    }
    System.out.println("\nFAIL at seed " + firstFailure.seed() + ":");
    firstFailure.violations().forEach(v -> System.out.println("  - " + v));
    System.out.println("\nreproduce with:\n  " + replay(firstFailure.seed(), o));
    return 1;
  }

  private static int one(long seed, SimOptions o) {
    SimResult r = Simulator.run(o.withSeed(seed).toConfig());
    System.out.printf("seed %d: %d ticks, %d completed, %d failed, %d still open, %d failovers, %d zombie writes rejected%n",
        r.seed(), r.ticks(), r.completed(), r.failed(), r.stillOpen(), r.failovers(), r.zombieWritesRejected());
    for (String id : new TreeSet<>(r.finalHistories().keySet())) {
      List<Event> h = r.finalHistories().get(id);
      System.out.printf("%n  %s (%d events):%n", id, h.size());
      for (Event e : h) System.out.printf("    [%d] %-22s %s%n", e.eventId(), e.type(), summarize(e));
    }
    if (r.violations().isEmpty()) {
      System.out.println("\nPASS: no invariant violations");
      return 0;
    }
    System.out.println("\nFAIL: " + r.violations().size() + " invariant violation(s):");
    r.violations().forEach(v -> System.out.println("  - " + v));
    return 1;
  }

  private static int verify(long start, int count, SimOptions o) {
    for (int i = 0; i < count; i++) {
      long seed = start + i;
      String err = Simulator.verifyDeterminism(() -> o.withSeed(seed).toConfig());
      if (err != null) {
        System.out.println("NON-DETERMINISM: " + err);
        return 1;
      }
    }
    System.out.println("PASS: " + count + " seeds each produced identical results on two independent runs");
    return 0;
  }

  private static String summarize(Event e) {
    return switch (e.type()) {
      case ACTIVITY_SCHEDULED -> "type=" + e.activityScheduled().activityType();
      case ACTIVITY_COMPLETED -> "scheduled@" + e.activityCompleted().scheduledEventId();
      case ACTIVITY_FAILED -> "scheduled@" + e.activityFailed().scheduledEventId() + " error=\"" + e.activityFailed().error() + "\"";
      case TIMER_STARTED -> "fires at " + e.timerStarted().fireTime();
      case TIMER_FIRED -> "started@" + e.timerFired().startedEventId() + " at " + e.timestamp();
      case WORKFLOW_FAILED -> "error=\"" + e.workflowFailed().error() + "\"";
      default -> "";
    };
  }
}

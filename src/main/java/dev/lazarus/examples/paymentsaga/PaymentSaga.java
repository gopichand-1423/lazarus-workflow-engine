package dev.lazarus.examples.paymentsaga;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.lazarus.activity.ActivityRegistry;
import dev.lazarus.history.Event;
import dev.lazarus.history.EventType;
import dev.lazarus.workflow.ActivityFailure;
import dev.lazarus.workflow.ActivityOptions;
import dev.lazarus.workflow.Future;
import dev.lazarus.workflow.WorkflowContext;
import java.io.IOException;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

/**
 * The demo workflow: charge the card, wait out a durable one-hour fraud-review
 * period, reserve inventory (raced against a 30-minute timeout whose timer is
 * cancelled if the activity wins), ship, and compensate with a refund if
 * anything after the charge fails. The interesting invariant is not "it
 * works" but "every path that charges a card and then fails also issues a
 * refund, however faults land".
 */
public final class PaymentSaga {
  private PaymentSaga() {}

  private static final ObjectMapper M = new ObjectMapper();

  /** Decides, per invocation, whether an activity simulates a failure. Seeded in simulation so runs reproduce. */
  public interface FlakeSource { boolean shouldFail(String activityType); }

  /** A FlakeSource with its own seeded RNG, independent of the simulator's fault RNG. */
  public static final class RandomFlake implements FlakeSource {
    private final Random rng;
    private final double rate;
    public RandomFlake(long seed, double failureRate) { this.rng = new Random(seed); this.rate = failureRate; }
    @Override public boolean shouldFail(String activityType) { return rate > 0 && rng.nextDouble() < rate; }
  }

  public static byte[] encodeOrder(String orderId, int amount) {
    ObjectNode n = M.createObjectNode();
    n.put("order_id", orderId);
    n.put("amount", amount);
    return n.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
  }

  /** Plain Java: nothing here knows it might be torn down after the charge and resumed tomorrow from history. */
  public static byte[] workflow(WorkflowContext ctx, byte[] input) {
    byte[] chargeOut;
    try {
      chargeOut = ctx.executeActivity("Charge", input, ActivityOptions.maxAttempts(5)).get(ctx);
    } catch (ActivityFailure e) {
      throw new IllegalStateException("charge failed: " + e.getMessage()); // nothing to compensate yet
    }

    // Fraud-review cooling-off period: a durable timer that lives in history, not in memory.
    try {
      ctx.newTimer(Duration.ofHours(1)).get(ctx);
    } catch (ActivityFailure e) {
      throw compensate(ctx, chargeOut, "review timer failed");
    }

    // Reserve inventory, but not forever: race the activity against a 30-minute timeout.
    Future reserveF = ctx.executeActivity("ReserveInventory", chargeOut, ActivityOptions.maxAttempts(3));
    Future timeoutF = ctx.newTimer(Duration.ofMinutes(30));
    boolean[] timedOut = {false};
    ctx.newSelector()
        .addFuture(reserveF, f -> {})
        .addFuture(timeoutF, f -> timedOut[0] = true)
        .select(ctx);
    if (timedOut[0]) throw compensate(ctx, chargeOut, "reserve timed out");
    ctx.cancelTimer(timeoutF);

    byte[] reserveOut;
    try {
      reserveOut = reserveF.get(ctx);
    } catch (ActivityFailure e) {
      throw compensate(ctx, chargeOut, "reserve failed: " + e.getMessage());
    }
    try {
      return ctx.executeActivity("Ship", reserveOut, ActivityOptions.maxAttempts(3)).get(ctx);
    } catch (ActivityFailure e) {
      throw compensate(ctx, chargeOut, "ship failed: " + e.getMessage());
    }
  }

  /** Issues the compensating refund and returns the exception that fails the workflow. */
  private static IllegalStateException compensate(WorkflowContext ctx, byte[] chargeOut, String reason) {
    try {
      ctx.executeActivity("Refund", chargeOut).get(ctx);
    } catch (ActivityFailure refundFailure) {
      return new IllegalStateException(reason + ", and refund ALSO failed: " + refundFailure.getMessage());
    }
    return new IllegalStateException(reason + ", refunded");
  }

  /**
   * Registers the four activities. Refund never flakes: a saga's compensating
   * action is the one thing expected to be made reliable, a deliberate
   * modeling choice, not an oversight.
   */
  public static void register(ActivityRegistry reg, FlakeSource flake) {
    reg.register("Charge", (a, in) -> {
      if (flake.shouldFail("Charge")) throw new IllegalStateException("payment gateway timeout (attempt " + a.attempt() + ")");
      JsonNode order = parse(in);
      ObjectNode out = M.createObjectNode();
      out.put("charge_id", "charge-" + a.idempotencyKey());
      out.put("order_id", order.get("order_id").asText());
      out.put("amount", order.get("amount").asInt());
      return bytes(out);
    });
    reg.register("ReserveInventory", (a, in) -> {
      if (flake.shouldFail("ReserveInventory")) throw new IllegalStateException("inventory service unavailable (attempt " + a.attempt() + ")");
      JsonNode charge = parse(in);
      ObjectNode out = M.createObjectNode();
      out.put("reservation_id", "reservation-" + a.idempotencyKey());
      out.put("charge_id", charge.get("charge_id").asText());
      return bytes(out);
    });
    reg.register("Ship", (a, in) -> {
      if (flake.shouldFail("Ship")) throw new IllegalStateException("carrier API error (attempt " + a.attempt() + ")");
      parse(in);
      ObjectNode out = M.createObjectNode();
      out.put("tracking_id", "tracking-" + a.idempotencyKey());
      return bytes(out);
    });
    reg.register("Refund", (a, in) -> {
      ObjectNode out = M.createObjectNode();
      out.put("refunded_charge_id", parse(in).get("charge_id").asText());
      return bytes(out);
    });
  }

  private static JsonNode parse(byte[] b) throws IOException { return M.readTree(b); }

  private static byte[] bytes(ObjectNode n) { return n.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8); }

  /**
   * Domain invariant: any workflow whose history shows a successful Charge but
   * which ultimately failed must also show a Refund having been scheduled.
   */
  public static List<String> refundIssuedOnFailure(String workflowId, List<Event> h) {
    long chargeId = -1;
    boolean refunded = false, failed = false;
    Set<Long> completed = new HashSet<>();
    for (Event e : h) {
      if (e.type() == EventType.ACTIVITY_SCHEDULED) {
        if (e.activityScheduled().activityType().equals("Charge")) chargeId = e.eventId();
        if (e.activityScheduled().activityType().equals("Refund")) refunded = true;
      } else if (e.type() == EventType.ACTIVITY_COMPLETED) {
        completed.add(e.activityCompleted().scheduledEventId());
      } else if (e.type() == EventType.WORKFLOW_FAILED) {
        failed = true;
      }
    }
    boolean charged = chargeId != -1 && completed.contains(chargeId);
    return charged && failed && !refunded
        ? List.of("workflow " + workflowId + ": charge succeeded but workflow failed WITHOUT ever scheduling a refund")
        : List.of();
  }
}

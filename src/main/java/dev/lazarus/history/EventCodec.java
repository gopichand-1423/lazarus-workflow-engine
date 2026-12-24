package dev.lazarus.history;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Instant;
import java.util.Base64;
import java.util.List;

/**
 * Canonical JSON for events: what the Postgres store persists and what
 * crosses the wire to workers. Written by hand over Jackson's tree model so
 * the output is explicit and stable (bytes are base64, timestamps ISO-8601
 * with full nanosecond precision, absent attributes omitted).
 */
public final class EventCodec {
  private static final ObjectMapper M = new ObjectMapper();
  private static final Base64.Encoder B64 = Base64.getEncoder();
  private static final Base64.Decoder UNB64 = Base64.getDecoder();

  private EventCodec() {}

  public static String toJson(Event e) {
    ObjectNode n = M.createObjectNode();
    n.put("eventId", e.eventId());
    n.put("type", e.type().name());
    n.put("timestamp", e.timestamp().toString());
    switch (e.type()) {
      case WORKFLOW_STARTED -> {
        var a = e.workflowStarted();
        ObjectNode o = n.putObject("workflowStarted");
        o.put("workflowId", a.workflowId());
        o.put("workflowType", a.workflowType());
        putBytes(o, "input", a.input());
      }
      case WORKFLOW_COMPLETED -> putBytes(n.putObject("workflowCompleted"), "result", e.workflowCompleted().result());
      case WORKFLOW_FAILED -> n.putObject("workflowFailed").put("error", e.workflowFailed().error());
      case ACTIVITY_SCHEDULED -> {
        var a = e.activityScheduled();
        ObjectNode o = n.putObject("activityScheduled");
        o.put("id", a.id());
        o.put("activityType", a.activityType());
        putBytes(o, "input", a.input());
        o.put("maxAttempts", a.maxAttempts());
      }
      case ACTIVITY_COMPLETED -> {
        ObjectNode o = n.putObject("activityCompleted");
        o.put("scheduledEventId", e.activityCompleted().scheduledEventId());
        putBytes(o, "result", e.activityCompleted().result());
      }
      case ACTIVITY_FAILED -> {
        ObjectNode o = n.putObject("activityFailed");
        o.put("scheduledEventId", e.activityFailed().scheduledEventId());
        o.put("error", e.activityFailed().error());
      }
      case TIMER_STARTED -> {
        ObjectNode o = n.putObject("timerStarted");
        o.put("id", e.timerStarted().id());
        o.put("fireTime", e.timerStarted().fireTime().toString());
      }
      case TIMER_FIRED -> n.putObject("timerFired").put("startedEventId", e.timerFired().startedEventId());
      case TIMER_CANCELLED -> n.putObject("timerCancelled").put("startedEventId", e.timerCancelled().startedEventId());
      case SIDE_EFFECT_RECORDED -> {
        ObjectNode o = n.putObject("sideEffect");
        o.put("id", e.sideEffect().id());
        putBytes(o, "value", e.sideEffect().value());
      }
    }
    return n.toString();
  }

  public static Event fromJson(String json) {
    try {
      return fromNode(M.readTree(json));
    } catch (IOException ex) {
      throw new IllegalArgumentException("undecodable event: " + ex.getMessage(), ex);
    }
  }

  public static Event fromJson(byte[] json) { return fromJson(new String(json, java.nio.charset.StandardCharsets.UTF_8)); }

  private static Event fromNode(JsonNode n) {
    long id = n.get("eventId").asLong();
    EventType t = EventType.valueOf(n.get("type").asText());
    Instant ts = Instant.parse(n.get("timestamp").asText());
    return switch (t) {
      case WORKFLOW_STARTED -> {
        JsonNode o = n.get("workflowStarted");
        yield Event.workflowStarted(id, ts, new Event.WorkflowStarted(o.get("workflowId").asText(), o.get("workflowType").asText(), bytes(o, "input")));
      }
      case WORKFLOW_COMPLETED -> Event.workflowCompleted(id, ts, new Event.WorkflowCompleted(bytes(n.get("workflowCompleted"), "result")));
      case WORKFLOW_FAILED -> Event.workflowFailed(id, ts, new Event.WorkflowFailed(n.get("workflowFailed").get("error").asText()));
      case ACTIVITY_SCHEDULED -> {
        JsonNode o = n.get("activityScheduled");
        yield Event.activityScheduled(id, ts, new Event.ActivityScheduled(o.get("id").asText(), o.get("activityType").asText(), bytes(o, "input"), o.get("maxAttempts").asInt()));
      }
      case ACTIVITY_COMPLETED -> {
        JsonNode o = n.get("activityCompleted");
        yield Event.activityCompleted(id, ts, new Event.ActivityCompleted(o.get("scheduledEventId").asLong(), bytes(o, "result")));
      }
      case ACTIVITY_FAILED -> {
        JsonNode o = n.get("activityFailed");
        yield Event.activityFailed(id, ts, new Event.ActivityFailed(o.get("scheduledEventId").asLong(), o.get("error").asText()));
      }
      case TIMER_STARTED -> {
        JsonNode o = n.get("timerStarted");
        yield Event.timerStarted(id, ts, new Event.TimerStarted(o.get("id").asText(), Instant.parse(o.get("fireTime").asText())));
      }
      case TIMER_FIRED -> Event.timerFired(id, ts, new Event.TimerFired(n.get("timerFired").get("startedEventId").asLong()));
      case TIMER_CANCELLED -> Event.timerCancelled(id, ts, new Event.TimerCancelled(n.get("timerCancelled").get("startedEventId").asLong()));
      case SIDE_EFFECT_RECORDED -> {
        JsonNode o = n.get("sideEffect");
        yield Event.sideEffect(id, ts, new Event.SideEffect(o.get("id").asText(), bytes(o, "value")));
      }
    };
  }

  private static void putBytes(ObjectNode o, String k, byte[] b) {
    if (b != null) o.put(k, B64.encodeToString(b));
  }

  private static byte[] bytes(JsonNode o, String k) {
    JsonNode v = o.get(k);
    return v == null || v.isNull() ? null : UNB64.decode(v.asText());
  }

  /** Canonical JSON of a whole history, for byte-for-byte comparisons. */
  public static String toJson(List<Event> events) {
    StringBuilder sb = new StringBuilder("[");
    for (int i = 0; i < events.size(); i++) {
      if (i > 0) sb.append(',');
      sb.append(toJson(events.get(i)));
    }
    return sb.append(']').toString();
  }
}

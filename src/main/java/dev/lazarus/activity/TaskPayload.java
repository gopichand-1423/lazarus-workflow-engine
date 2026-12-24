package dev.lazarus.activity;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.util.Base64;

/**
 * What the engine puts on a task queue when it turns an ActivityScheduled
 * event into real work. {@code scheduledEventId} is the deterministic
 * identity carried all the way through: it matches the completion back to its
 * Future and seeds the idempotency key.
 */
public record TaskPayload(String workflowId, long scheduledEventId, String activityType, byte[] input, int maxAttempts) {
  private static final ObjectMapper M = new ObjectMapper();

  public byte[] encode() {
    ObjectNode n = M.createObjectNode();
    n.put("workflowId", workflowId);
    n.put("scheduledEventId", scheduledEventId);
    n.put("activityType", activityType);
    if (input != null) n.put("input", Base64.getEncoder().encodeToString(input));
    n.put("maxAttempts", maxAttempts);
    return n.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
  }

  public static TaskPayload decode(byte[] b) {
    try {
      JsonNode n = M.readTree(b);
      JsonNode in = n.get("input");
      return new TaskPayload(n.get("workflowId").asText(), n.get("scheduledEventId").asLong(), n.get("activityType").asText(),
          in == null || in.isNull() ? null : Base64.getDecoder().decode(in.asText()), n.get("maxAttempts").asInt());
    } catch (IOException | RuntimeException e) {
      throw new IllegalArgumentException("bad task payload: " + e.getMessage(), e);
    }
  }
}

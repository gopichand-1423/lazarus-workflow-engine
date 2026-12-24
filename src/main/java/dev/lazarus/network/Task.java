package dev.lazarus.network;

/** One unit of work on a queue; {@code token} is the opaque lease handle. */
public record Task(String token, String workflowId, byte[] payload, int deliveryCount) {}

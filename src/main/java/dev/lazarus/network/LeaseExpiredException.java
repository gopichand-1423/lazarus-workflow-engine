package dev.lazarus.network;

/** The token is unknown, or its lease lapsed and the task was (or may be) redelivered. */
public final class LeaseExpiredException extends RuntimeException {
  public LeaseExpiredException() { super("network: lease expired or unknown token"); }
}

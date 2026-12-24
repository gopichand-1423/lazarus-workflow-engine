package dev.lazarus.history;

/** The kinds of fact recorded in a workflow's event-sourced history. */
public enum EventType {
  WORKFLOW_STARTED, WORKFLOW_COMPLETED, WORKFLOW_FAILED,
  ACTIVITY_SCHEDULED, ACTIVITY_COMPLETED, ACTIVITY_FAILED,
  TIMER_STARTED, TIMER_FIRED, TIMER_CANCELLED,
  SIDE_EFFECT_RECORDED;

  public boolean isTerminal() { return this == WORKFLOW_COMPLETED || this == WORKFLOW_FAILED; }
}

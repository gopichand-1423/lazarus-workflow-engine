package dev.lazarus.workflow;

/**
 * A workflow definition: plain code with ordinary control flow, loops and
 * (via {@link WorkflowContext#go}) concurrency. It never has to know it may
 * be torn down and replayed from history halfway through.
 *
 * <p>Workflow code must be deterministic: no wall clock, no randomness, no
 * threads of its own, no I/O. Everything external goes through the context.
 * Throwing an exception fails the workflow with that exception's message.
 */
@FunctionalInterface
public interface WorkflowFn {
  byte[] run(WorkflowContext ctx, byte[] input) throws Exception;
}

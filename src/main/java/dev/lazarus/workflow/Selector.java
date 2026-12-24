package dev.lazarus.workflow;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Waits for the first of several futures and fires only that case's
 * callback. Cases are checked in registration order, so if two futures
 * become ready in the same step the earlier-registered one always wins,
 * deterministically, on every replay.
 */
public final class Selector {
  private record Case(Future future, Consumer<Future> fire) {}

  private final List<Case> cases = new ArrayList<>();

  Selector() {}

  public Selector addFuture(Future f, Consumer<Future> fn) {
    cases.add(new Case(f, fn));
    return this;
  }

  public void select(WorkflowContext ctx) {
    Case[] chosen = new Case[1];
    BooleanSupplier pick = () -> {
      for (Case c : cases) {
        if (c.future.isReady()) {
          chosen[0] = c;
          return true;
        }
      }
      return false;
    };
    if (!pick.getAsBoolean()) ctx.coroutine().yieldUntil(pick);
    chosen[0].fire.accept(chosen[0].future);
  }
}

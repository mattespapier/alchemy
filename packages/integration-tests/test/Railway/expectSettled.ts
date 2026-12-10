import { expect } from "@alchemy.run/test";
import type { ScratchStack } from "@alchemy.run/test/Alchemy";
import { deepEqual } from "alchemy/Diff";
import * as Drift from "alchemy/Drift";
import * as Effect from "effect/Effect";

const changedKeys = (before: Record<string, unknown> = {}, after: Record<string, unknown> = {}) =>
  [...new Set([...Object.keys(before), ...Object.keys(after)])]
    .filter((key) => !deepEqual(before[key], after[key]))
    .sort();

/**
 * Right after a deploy of `program`, plans the same program and runs
 * `Drift.detect`: every resource and action must plan `noop`, nothing may be
 * scheduled for deletion, and every resource must read back `unchanged`.
 * A failure names the drifted attributes only, never their values.
 */
export const expectSettled = <A, E, R>(stack: ScratchStack, program: Effect.Effect<A, E, R>) =>
  Effect.gen(function* () {
    const plan = yield* stack.plan(program);
    const drift = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
    const ids = Object.keys(plan.resources).sort();
    const actionIds = Object.keys(plan.actions).sort();
    expect({
      plan: Object.fromEntries(ids.map((id) => [id, plan.resources[id]?.action])),
      actions: Object.fromEntries(actionIds.map((id) => [id, plan.actions[id]?.action])),
      deletions: Object.keys(plan.deletions).sort(),
      actionDeletions: Object.keys(plan.actionDeletions).sort(),
      drift: Object.fromEntries(
        ids.map((id) => {
          const result = drift.resources[id];
          return [
            id,
            result?.action === "drifted"
              ? {
                  action: result.action,
                  changed: changedKeys(plan.resources[id]?.state?.attr, result.attr),
                }
              : { action: result?.action, reason: result?.reason },
          ];
        }),
      ),
    }).toEqual({
      plan: Object.fromEntries(ids.map((id) => [id, "noop"])),
      actions: Object.fromEntries(actionIds.map((id) => [id, "noop"])),
      deletions: [],
      actionDeletions: [],
      drift: Object.fromEntries(ids.map((id) => [id, { action: "unchanged", reason: undefined }])),
    });
  });

import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import { adopt, OwnedBySomeoneElse } from "alchemy/AdoptPolicy";
import * as Provider from "alchemy/Provider";
import * as Effect from "effect/Effect";
import * as Result from "effect/Result";
import { testName } from "../names.ts";
import { makeRailwayPartitionTest } from "./railwayTest.ts";
import {
  checkpointPrograms,
  createSandboxCheckpoint,
  deleteSandboxCheckpoint,
  listLive,
  renameSandboxCheckpoint,
} from "./sandboxCheckpointQueries.ts";

const { partition: sharedPartition, inPartition } = makeRailwayPartitionTest(
  { providers: Railway.providers() },
  "SandboxCheckpoint",
);

const RESTORABLE_CHECKPOINT = testName("restorable-checkpoint");
const REPLACE_SOURCE_CHECKPOINT = testName("replace-source-checkpoint");
const BEFORE_RENAME = testName("before-rename");
const ATTEMPTED_RENAME = testName("attempted-rename");
const FOREIGN_CHECKPOINT = testName("foreign-checkpoint");
const OCCUPIED_CHECKPOINT = testName("occupied-checkpoint");

const { Base, Snapshot } = checkpointPrograms(sharedPartition);

inPartition(
  "capture, list, rename, restore, and delete a sandbox checkpoint",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const base = yield* stack.deploy(Base);
      const written = yield* Railway.execSandbox({
        sandboxId: base.box.sandboxId,
        environmentId: base.box.environmentId,
        command: "echo checkpoint-content > /tmp/alchemy-checkpoint.txt",
        timeoutSec: 30,
      });
      expect(written.exitCode).toBe(0);

      const created = yield* stack.deploy(Snapshot());
      const original = created.checkpoint;
      expect(original.sandboxId).toBe(base.box.sandboxId);
      expect(original.key).toBe(original.name);
      expect(original.name.length).toBeGreaterThan(0);
      const live = yield* listLive(base.box.environmentId);
      expect(live.find((item) => item.id === original.sandboxCheckpointId)).toEqual({
        id: original.sandboxCheckpointId,
        key: original.key,
        createdAt: original.createdAt,
        environmentId: original.environmentId,
      });
      const provider = yield* Provider.findProvider(Railway.SandboxCheckpoint);
      expect(
        (yield* provider.list()).some(
          (item) =>
            item.sandboxCheckpointId === original.sandboxCheckpointId &&
            item.environmentId === original.environmentId,
        ),
      ).toBe(true);

      const unchanged = yield* stack.deploy(Snapshot());
      expect(unchanged.checkpoint).toEqual(original);
      const renamed = yield* stack.deploy(Snapshot(RESTORABLE_CHECKPOINT, true));
      expect(renamed.checkpoint.name).toBe(RESTORABLE_CHECKPOINT);
      expect(renamed.checkpoint.createdAt).toBe(original.createdAt);
      const renamedLive = yield* listLive(base.box.environmentId);
      expect(renamedLive.some((item) => item.key === original.key)).toBe(false);
      expect(renamedLive.find((item) => item.key === renamed.checkpoint.key)?.id).toBe(
        renamed.checkpoint.sandboxCheckpointId,
      );
      expect(renamed.restored).toBeDefined();
      const restored = yield* Railway.execSandbox({
        sandboxId: renamed.restored!.sandboxId,
        environmentId: base.box.environmentId,
        command: "cat /tmp/alchemy-checkpoint.txt",
        timeoutSec: 30,
      });
      expect(restored.exitCode).toBe(0);
      expect(restored.stdout.trim()).toBe("checkpoint-content");

      const resetName = yield* stack.deploy(Snapshot());
      expect(resetName.checkpoint.key).toBe(original.key);
      expect(resetName.checkpoint.createdAt).toBe(original.createdAt);

      yield* stack.deploy(Base);
      expect(yield* listLive(base.box.environmentId)).toEqual([]);
      yield* stack.destroy();
    }),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:sandbox",
      "provider:railway:sandboxcheckpoint",
      "live",
    ],
    timeout: 240_000,
  },
);

inPartition(
  "replace a checkpoint when its source changes without removing either source",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const program = (second: boolean) =>
        Effect.gen(function* () {
          const { environment, box } = yield* Base;
          const other = yield* Railway.Sandbox("Other", { environment, idleTimeoutMinutes: 5 });
          const checkpoint = yield* Railway.SandboxCheckpoint("Snapshot", {
            sandbox: second ? other : box,
            name: REPLACE_SOURCE_CHECKPOINT,
          });
          return { box, other, checkpoint };
        });
      const before = yield* stack.deploy(program(false));
      const after = yield* stack.deploy(program(true));
      expect(after.box.sandboxId).toBe(before.box.sandboxId);
      expect(after.other.sandboxId).toBe(before.other.sandboxId);
      expect(after.checkpoint.sandboxId).toBe(after.other.sandboxId);
      expect(after.checkpoint.createdAt).not.toBe(before.checkpoint.createdAt);
      const live = yield* listLive(after.box.environmentId);
      expect(live).toHaveLength(1);
      expect(live[0]?.createdAt).toBe(after.checkpoint.createdAt);
      yield* stack.deploy(Base);
      expect(yield* listLive(after.box.environmentId)).toEqual([]);
      yield* stack.destroy();
    }),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:sandbox",
      "provider:railway:sandboxcheckpoint",
      "live",
    ],
    timeout: 240_000,
  },
);

// A rename can land in Railway before the deploy that sent it records the result.
inPartition(
  "recover interrupted renames without adopting or deleting a foreign capture",
  (stack) => {
    const strays = new Map<string, string>();
    let destroyed = false;
    return Effect.gen(function* () {
      yield* stack.destroy();
      for (const recapture of [false, true]) {
        const created = yield* stack.deploy(Snapshot(BEFORE_RENAME));
        const renamed = yield* renameSandboxCheckpoint({
          environmentId: created.box.environmentId,
          id: created.checkpoint.sandboxCheckpointId,
          name: ATTEMPTED_RENAME,
        });
        strays.set(renamed.id, created.box.environmentId);
        expect(renamed.createdAt).toBe(created.checkpoint.createdAt);
        let live = renamed;
        if (recapture) {
          yield* deleteSandboxCheckpoint({
            environmentId: created.box.environmentId,
            id: renamed.id,
          });
          strays.delete(renamed.id);
          live = yield* createSandboxCheckpoint({
            environmentId: created.box.environmentId,
            sandboxId: created.box.sandboxId,
            name: ATTEMPTED_RENAME,
          });
          strays.set(live.id, created.box.environmentId);
          expect(live.createdAt).not.toBe(created.checkpoint.createdAt);
        }

        const redeployed = yield* Effect.result(stack.deploy(Snapshot(ATTEMPTED_RENAME)));
        if (recapture) {
          expect(Result.isFailure(redeployed)).toBe(true);
          if (Result.isFailure(redeployed)) {
            expect(redeployed.failure).toBeInstanceOf(OwnedBySomeoneElse);
          }
        } else {
          expect(Result.isSuccess(redeployed)).toBe(true);
          if (Result.isSuccess(redeployed)) {
            expect(redeployed.success.checkpoint).toMatchObject({
              sandboxCheckpointId: renamed.id,
              key: ATTEMPTED_RENAME,
              createdAt: created.checkpoint.createdAt,
            });
          }
        }

        yield* stack.deploy(Base);
        const remaining = yield* listLive(created.box.environmentId);
        if (recapture) {
          expect(remaining).toHaveLength(1);
          expect(remaining[0]?.id).toBe(live.id);
          expect(remaining[0]?.createdAt).toBe(live.createdAt);
          yield* deleteSandboxCheckpoint({ environmentId: created.box.environmentId, id: live.id });
          strays.delete(live.id);
        } else {
          strays.delete(renamed.id);
          expect(remaining).toEqual([]);
        }
        expect(yield* listLive(created.box.environmentId)).toEqual([]);
      }
      yield* stack.destroy();
      destroyed = true;
    }).pipe(
      Effect.ensuring(
        Effect.suspend(() =>
          (destroyed ? Effect.void : stack.destroy().pipe(Effect.ignore)).pipe(
            Effect.andThen(
              Effect.forEach(
                Array.from(strays.entries()),
                ([id, environmentId]) =>
                  deleteSandboxCheckpoint({ environmentId, id }).pipe(Effect.ignore),
                { discard: true },
              ),
            ),
          ),
        ),
      ),
    );
  },
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:sandbox",
      "provider:railway:sandboxcheckpoint",
      "live",
    ],
    timeout: 240_000,
  },
);

inPartition(
  "require adoption and preserve a foreign recapture with the same checkpoint name",
  (stack) => {
    const strays = new Map<string, string>();
    let destroyed = false;
    return Effect.gen(function* () {
      yield* stack.destroy();
      const base = yield* stack.deploy(Base);
      const foreign = yield* createSandboxCheckpoint({
        environmentId: base.box.environmentId,
        sandboxId: base.box.sandboxId,
        name: FOREIGN_CHECKPOINT,
      });
      strays.set(foreign.id, base.box.environmentId);
      const program = (allowAdoption: boolean, name = FOREIGN_CHECKPOINT) =>
        Effect.gen(function* () {
          const { box } = yield* Base;
          return yield* Railway.SandboxCheckpoint("Snapshot", { sandbox: box, name }).pipe(
            adopt(allowAdoption),
          );
        });
      const denied = yield* Effect.result(stack.deploy(program(false)));
      expect(Result.isFailure(denied)).toBe(true);
      if (Result.isFailure(denied)) {
        expect(denied.failure).toBeInstanceOf(OwnedBySomeoneElse);
      }
      expect((yield* listLive(base.box.environmentId))[0]?.createdAt).toBe(foreign.createdAt);

      const adopted = yield* stack.deploy(program(true));
      expect(adopted.sandboxCheckpointId).toBe(foreign.id);
      expect(adopted.createdAt).toBe(foreign.createdAt);
      const occupied = yield* createSandboxCheckpoint({
        environmentId: base.box.environmentId,
        sandboxId: base.box.sandboxId,
        name: OCCUPIED_CHECKPOINT,
      });
      strays.set(occupied.id, base.box.environmentId);
      const collision = yield* Effect.result(stack.deploy(program(false, OCCUPIED_CHECKPOINT)));
      expect(Result.isFailure(collision)).toBe(true);
      if (Result.isFailure(collision)) {
        expect(collision.failure).toBeInstanceOf(OwnedBySomeoneElse);
      }
      const afterCollision = yield* listLive(base.box.environmentId);
      expect(afterCollision).toHaveLength(2);
      expect(afterCollision.find((item) => item.id === occupied.id)?.createdAt).toBe(
        occupied.createdAt,
      );
      expect(afterCollision.find((item) => item.id === foreign.id)?.createdAt).toBe(
        foreign.createdAt,
      );
      yield* deleteSandboxCheckpoint({ environmentId: base.box.environmentId, id: occupied.id });
      strays.delete(occupied.id);
      yield* stack.deploy(program(false));
      yield* deleteSandboxCheckpoint({ environmentId: base.box.environmentId, id: foreign.id });
      strays.delete(foreign.id);
      const replacement = yield* createSandboxCheckpoint({
        environmentId: base.box.environmentId,
        sandboxId: base.box.sandboxId,
        name: FOREIGN_CHECKPOINT,
      });
      strays.set(replacement.id, base.box.environmentId);
      expect(replacement.createdAt).not.toBe(adopted.createdAt);

      yield* stack.deploy(Base);
      const preserved = yield* listLive(base.box.environmentId);
      expect(preserved).toHaveLength(1);
      expect(preserved[0]?.id).toBe(replacement.id);
      expect(preserved[0]?.createdAt).toBe(replacement.createdAt);
      yield* deleteSandboxCheckpoint({ environmentId: base.box.environmentId, id: replacement.id });
      strays.delete(replacement.id);
      expect(yield* listLive(base.box.environmentId)).toEqual([]);
      yield* stack.destroy();
      destroyed = true;
    }).pipe(
      Effect.ensuring(
        Effect.suspend(() =>
          (destroyed ? Effect.void : stack.destroy().pipe(Effect.ignore)).pipe(
            Effect.andThen(
              Effect.forEach(
                Array.from(strays.entries()),
                ([id, environmentId]) =>
                  deleteSandboxCheckpoint({ environmentId, id }).pipe(Effect.ignore),
                { discard: true },
              ),
            ),
          ),
        ),
      ),
    );
  },
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:sandbox",
      "provider:railway:sandboxcheckpoint",
      "live",
    ],
    timeout: 240_000,
  },
);

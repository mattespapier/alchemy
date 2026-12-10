import { environmentVolumes } from "@alchemy.run/railway/GraphQL";
import { waitOutEnvironmentCreateRateLimit } from "@alchemy.run/railway/transient";
import * as Test from "@alchemy.run/test/Alchemy";
import { Query } from "@distilled.cloud/core/query";
import { Railway } from "@distilled.cloud/railway";
import * as Cause from "effect/Cause";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import { testName } from "../names.ts";
import { stageHash } from "../stageHash.ts";

const createEnvironment = Query.fn((projectId: string, name: string) => ({
  id: Railway.environmentCreate({ input: { projectId, name } }).id,
}));

const deleteEnvironment = Query.fn((id: string) => Railway.environmentDelete({ id }));

const deleteVolume = Query.fn((volumeId: string) => Railway.volumeDelete({ volumeId }));

const readEnvironmentDeletedAt = Query.fn((id: string) => ({
  deletedAt: Railway.environment({ id }).deletedAt,
}));

const waitUntilEnvironmentGone = (id: string) =>
  readEnvironmentDeletedAt(id).pipe(
    Effect.map((env) => (env.deletedAt != null ? ("gone" as const) : ("found" as const))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed("gone" as const)),
    Effect.repeat({
      schedule: Schedule.spaced("3 seconds"),
      until: (status) => status === "gone",
      times: 10,
    }),
  );

const environmentName = (label: string, stage: string): string => {
  const base = `ir-${label}`
    .toLowerCase()
    .replace(/[^a-z0-9-]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 15)
    .replace(/-+$/g, "");
  return stage === Test.defaultStage() ? testName(base) : `${base}-${stageHash(stage)}`;
};

/**
 * An environment made through the API in the shared suite project, for one
 * case to deploy into and delete when it ends, pass or fail. The stack never
 * declares it, so its destroy can't remove what an interrupted create left
 * by deleting the environment around it.
 */
export const fixtureEnvironment = (projectId: string, label: string, stage: string) =>
  Effect.acquireRelease(
    // Go through the provider's create gate: a create sent around it takes the window the provider waits for.
    waitOutEnvironmentCreateRateLimit(createEnvironment(projectId, environmentName(label, stage))),
    (environment) =>
      Effect.gen(function* () {
        // Railway keeps a deleted environment's last volume row, with no instances, for an hour or
        // two, so the fixture deletes the volumes its environment held.
        const volumeIds = yield* environmentVolumes(
          environment.id,
          projectId,
          (instance) => instance.volumeId,
        ).pipe(
          Effect.map((ids) => [...new Set(ids)]),
          Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as string[])),
        );
        yield* removeEnvironment(environment.id);
        yield* Effect.forEach(
          volumeIds,
          (volumeId) =>
            deleteVolume(volumeId).pipe(Effect.catchTag("RailwayNotFound", () => Effect.void)),
          { discard: true },
        );
        // A finalizer cannot fail, so a failed cleanup dies and fails the case.
      }).pipe(Effect.orDie),
  );

class FixtureEnvironmentStillListed extends Data.TaggedError("FixtureEnvironmentStillListed")<{
  readonly environmentId: string;
}> {
  override get message() {
    return `fixture environment ${this.environmentId} is still listed`;
  }
}

class InterruptPointMissed extends Data.TaggedError("InterruptPointMissed")<{
  readonly reason: "never-appeared" | "deploy-ended";
}> {
  override get message() {
    return this.reason === "never-appeared"
      ? "the first object never appeared"
      : "the deploy ended before the first object was seen";
  }
}

const removeEnvironment = (id: string) =>
  deleteEnvironment(id).pipe(
    Effect.retry({
      while: (error) => error._tag === "RailwayRateLimited",
      schedule: Schedule.spaced("10 seconds"),
      times: 6,
    }),
    Effect.catchTag("RailwayNotFound", () => Effect.void),
    Effect.andThen(waitUntilEnvironmentGone(id)),
    Effect.flatMap((status) =>
      status === "gone"
        ? Effect.void
        : Effect.fail(new FixtureEnvironmentStillListed({ environmentId: id })),
    ),
  );

/**
 * Runs `deploy` in a fiber, polls `probe` until it finds the object the
 * create makes first, then interrupts the deploy there. Returns what the
 * probe found. The deploy ending first, or the probe finding nothing in
 * time, fails the case.
 */
export const interruptOnceFound = <A, E, R, B, E2, R2>(
  deploy: Effect.Effect<A, E, R>,
  probe: Effect.Effect<B | undefined, E2, R2>,
): Effect.Effect<B, E | E2 | InterruptPointMissed, R | R2> =>
  Effect.scoped(
    Effect.gen(function* () {
      const ended = yield* Ref.make(false);
      const deploying = yield* deploy.pipe(
        Effect.ensuring(Ref.set(ended, true)),
        Effect.forkScoped,
      );
      const seen = yield* Effect.gen(function* () {
        if (yield* Ref.get(ended)) return { ended: true as const };
        const found = yield* probe;
        return found === undefined ? undefined : { ended: false as const, found };
      }).pipe(
        // High-frequency 400ms poll (up to 120s) catches the brief mid-create window before deploy completes so Fiber.interrupt lands on time.
        Effect.repeat({
          schedule: Schedule.spaced("400 millis"),
          until: (value) => value !== undefined,
          times: 300,
        }),
      );
      if (seen?.ended) {
        const exit = yield* Fiber.await(deploying);
        if (Exit.isFailure(exit)) return yield* Effect.failCause(exit.cause);
        return yield* new InterruptPointMissed({ reason: "deploy-ended" });
      }
      yield* Fiber.interrupt(deploying);
      const exit = yield* Fiber.await(deploying);
      if (Exit.isSuccess(exit)) {
        return yield* new InterruptPointMissed({ reason: "deploy-ended" });
      }
      if (!Cause.hasInterruptsOnly(exit.cause)) {
        return yield* Effect.failCause(exit.cause);
      }
      if (seen === undefined) return yield* new InterruptPointMissed({ reason: "never-appeared" });
      return seen.found;
    }),
  );

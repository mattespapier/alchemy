import {
  deleteResendingOnGatewayError,
  ResourceDeletionPending,
  waitUntilDeleted,
} from "@alchemy.run/railway/GraphQL";
import {
  makeSingleflight,
  RailwayClientStateLive,
  waitOutEnvironmentCreateRateLimit,
  waitOutProjectCreateRateLimit,
} from "@alchemy.run/railway/transient";
import { describe, expect, it } from "@alchemy.run/test";
import {
  CredentialsFromToken,
  GraphQLFailure,
  GraphQLTransportError,
  type GraphQLIssue,
} from "@distilled.cloud/railway";
import * as Clock from "effect/Clock";
import * as Data from "effect/Data";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import * as TestClock from "effect/testing/TestClock";
import { partitionLeftovers } from "./partitionLeftovers.ts";

describe("Railway deletion confirmation", { tags: ["unit", "provider:railway", "local"] }, () => {
  it.effect("fails with resource identity when bounded polls never confirm absence", () =>
    Effect.gen(function* () {
      let reads = 0;
      const absent = Effect.sync(() => {
        reads++;
        return false;
      });
      const fiber = yield* waitUntilDeleted("Railway.Project", "project-1", absent).pipe(
        Effect.flip,
        Effect.forkChild({ startImmediately: true }),
      );

      yield* TestClock.adjust("60 seconds");
      const error = yield* Fiber.join(fiber);
      expect(error).toBeInstanceOf(ResourceDeletionPending);
      expect(error._tag).toBe("Railway.ResourceDeletionPending");
      expect(error.resourceType).toBe("Railway.Project");
      expect(error.resourceId).toBe("project-1");
      expect(reads).toBe(9);
    }),
  );

  it.effect("succeeds immediately when the first read confirms absence", () =>
    Effect.gen(function* () {
      let reads = 0;
      const result = yield* waitUntilDeleted(
        "Railway.Service",
        "service-1",
        Effect.sync(() => {
          reads++;
          return true;
        }),
      );
      expect(result).toBeUndefined();
      expect(reads).toBe(1);
    }),
  );

  it.effect("stops polling once a later read confirms absence", () =>
    Effect.gen(function* () {
      let reads = 0;
      const fiber = yield* waitUntilDeleted(
        "Railway.Group",
        "group-1",
        Effect.sync(() => ++reads === 3),
        4,
      ).pipe(Effect.forkChild({ startImmediately: true }));

      yield* TestClock.adjust("3 seconds");
      expect(yield* Fiber.join(fiber)).toBeUndefined();
      yield* TestClock.adjust("10 seconds");
      expect(reads).toBe(3);
    }),
  );

  it.effect("preserves the query's typed aggregate failure during polling", () =>
    Effect.gen(function* () {
      const denied: GraphQLIssue = {
        _tag: "RailwayForbidden",
        message: "Not Authorized",
        path: ["project"],
      };
      const failure = new GraphQLFailure({
        errors: [denied],
        data: { project: null },
        status: 200,
      });
      let reads = 0;
      const absent = Effect.suspend(() =>
        ++reads === 1 ? Effect.succeed(false) : Effect.fail(failure),
      );
      const fiber = yield* waitUntilDeleted("Railway.Project", "project-1", absent).pipe(
        Effect.flip,
        Effect.forkChild({ startImmediately: true }),
      );

      yield* TestClock.adjust("1 second");
      const error = yield* Fiber.join(fiber);
      expect(error).toBe(failure);
      expect(
        error._tag === "GraphQLFailure" &&
          error.errors.every((issue) => issue._tag === "RailwayForbidden"),
      ).toBe(true);
      yield* TestClock.adjust("10 seconds");
      expect(reads).toBe(2);
    }),
  );
});

class DeleteRefused extends Data.TaggedError("DeleteRefused")<{ message: string }> {}

class RailwayRequestProcessingError extends Data.TaggedError("RailwayRequestProcessingError")<{
  message: string;
}> {}

/**
 * A resource whose delete Railway answers, send by send, with a 502 or
 * processing error before it ran (`before` / `processing-before`), after it ran
 * (`after` / `processing-after`), or success (`ok`, and every send past the
 * list). Reads see the delete `lag` reads after it ran.
 */
const resource = (input: {
  answers: ReadonlyArray<"before" | "after" | "ok" | "processing-before" | "processing-after">;
  lag?: number;
  resendOnProcessingError?: boolean;
}) => {
  let deleted = false;
  let sends = 0;
  let readsSinceDelete = 0;
  const gateway = () =>
    new GraphQLTransportError({ message: "upstream request failed", status: 502 });
  const processing = () =>
    new RailwayRequestProcessingError({ message: "Problem processing request" });
  const send = Effect.suspend(
    (): Effect.Effect<
      boolean,
      DeleteRefused | GraphQLTransportError | RailwayRequestProcessingError
    > => {
      const answer = input.answers[sends++] ?? "ok";
      if (answer === "before") return Effect.fail(gateway());
      if (answer === "processing-before") return Effect.fail(processing());
      if (deleted) return Effect.fail(new DeleteRefused({ message: "already deleted" }));
      deleted = true;
      if (answer === "after") return Effect.fail(gateway());
      if (answer === "processing-after") return Effect.fail(processing());
      return Effect.succeed(true);
    },
  );
  const absent = Effect.suspend((): Effect.Effect<boolean> => {
    if (!deleted) return Effect.succeed(false);
    return Effect.succeed(++readsSinceDelete > (input.lag ?? 0));
  });
  return {
    delete: deleteResendingOnGatewayError(
      send,
      absent,
      input.resendOnProcessingError ? { resendOnProcessingError: true } : undefined,
    ),
    deleted: () => deleted,
    sends: () => sends,
  };
};

const settle = <A, E>(effect: Effect.Effect<A, E>) =>
  Effect.gen(function* () {
    const fiber = yield* effect.pipe(Effect.forkChild({ startImmediately: true }));
    yield* TestClock.adjust("5 minutes");
    return yield* Fiber.join(fiber);
  });

describe("Railway delete after a 502", { tags: ["unit", "provider:railway", "local"] }, () => {
  it.effect("a delete answered with a 502 before it ran is sent again", () =>
    Effect.gen(function* () {
      const target = resource({ answers: ["before"] });
      yield* settle(target.delete);
      expect(target.deleted()).toBe(true);
    }),
  );

  it.effect("a refused resend succeeds once the resource is gone", () =>
    Effect.gen(function* () {
      const target = resource({ answers: ["after"], lag: 5 });
      yield* settle(target.delete);
      expect(target.deleted()).toBe(true);
    }),
  );

  it.effect("does not resend RailwayRequestProcessingError unless opted in", () =>
    Effect.gen(function* () {
      const target = resource({ answers: ["processing-before"] });
      const error = yield* settle(target.delete.pipe(Effect.flip));
      expect(error._tag).toBe("RailwayRequestProcessingError");
      expect(target.deleted()).toBe(false);
      expect(target.sends()).toBe(1);
    }),
  );

  it.effect(
    "succeeds without resending when a processing-error delete completes asynchronously",
    () =>
      Effect.gen(function* () {
        const target = resource({
          answers: ["processing-after"],
          lag: 2,
          resendOnProcessingError: true,
        });
        yield* settle(target.delete);
        expect(target.deleted()).toBe(true);
        expect(target.sends()).toBe(1);
      }),
  );

  it.effect("resends an aborted processing-error delete when opted in", () =>
    Effect.gen(function* () {
      const target = resource({
        answers: ["processing-before"],
        resendOnProcessingError: true,
      });
      yield* settle(target.delete);
      expect(target.deleted()).toBe(true);
      expect(target.sends()).toBe(2);
    }),
  );

  it.effect(
    "fails with RailwayRequestProcessingError after bounded resends when never deleted",
    () =>
      Effect.gen(function* () {
        const target = resource({
          answers: ["processing-before", "processing-before", "processing-before"],
          resendOnProcessingError: true,
        });
        const error = yield* settle(target.delete.pipe(Effect.flip));
        expect(error._tag).toBe("RailwayRequestProcessingError");
        expect(target.deleted()).toBe(false);
        expect(target.sends()).toBe(3);
      }),
  );
});

const tokenLayer = (raw: string) =>
  CredentialsFromToken({
    token: Redacted.make(raw),
    tokenKind: "account",
  });

describe("Railway singleflight coalescing", { tags: ["unit", "provider:railway", "local"] }, () => {
  it.effect(
    "shares an in-flight read under the same credentials and runs a fresh read once settled",
    () =>
      Effect.gen(function* () {
        let lookups = 0;
        const started = yield* Deferred.make<void>();
        const gate = yield* Deferred.make<void>();
        const read = yield* makeSingleflight({
          key: (id: string) => id,
          lookup: (id: string) =>
            Effect.gen(function* () {
              const run = ++lookups;
              if (run === 1) {
                yield* Deferred.succeed(started, undefined);
                yield* Deferred.await(gate);
              }
              return `${id}:${run}`;
            }),
        });

        const first = yield* read("env-1").pipe(
          Effect.provide(tokenLayer("token-alpha")),
          Effect.forkChild({ startImmediately: true }),
        );
        const second = yield* read("env-1").pipe(
          Effect.provide(tokenLayer("token-alpha")),
          Effect.forkChild({ startImmediately: true }),
        );

        yield* Deferred.await(started);
        for (let turn = 0; turn < 5; turn++) {
          yield* Effect.yieldNow;
        }
        expect(lookups).toBe(1);
        yield* Deferred.succeed(gate, undefined);
        const firstResult = yield* Fiber.join(first);
        const secondResult = yield* Fiber.join(second);
        expect(firstResult).toBe("env-1:1");
        expect(secondResult).toBe("env-1:1");

        const afterSettle = yield* read("env-1").pipe(Effect.provide(tokenLayer("token-alpha")));
        expect(afterSettle).toBe("env-1:2");
        expect(lookups).toBe(2);
      }),
  );

  it.effect("isolates concurrent in-flight reads across distinct credentials", () =>
    Effect.gen(function* () {
      let lookups = 0;
      const bothStarted = yield* Deferred.make<void>();
      const gate = yield* Deferred.make<void>();
      const read = yield* makeSingleflight({
        key: (id: string) => id,
        lookup: (id: string) =>
          Effect.gen(function* () {
            const run = ++lookups;
            if (run === 2) {
              yield* Deferred.succeed(bothStarted, undefined);
            }
            yield* Deferred.await(gate);
            return `${id}:${run}`;
          }),
      });

      const alpha = yield* read("env-1").pipe(
        Effect.provide(tokenLayer("token-alpha")),
        Effect.forkChild({ startImmediately: true }),
      );
      const beta = yield* read("env-1").pipe(
        Effect.provide(tokenLayer("token-beta")),
        Effect.forkChild({ startImmediately: true }),
      );

      yield* Deferred.await(bothStarted);
      expect(lookups).toBe(2);
      yield* Deferred.succeed(gate, undefined);
      const alphaResult = yield* Fiber.join(alpha);
      const betaResult = yield* Fiber.join(beta);
      expect(alphaResult).not.toEqual(betaResult);
    }),
  );

  it.effect("keeps an in-flight read alive for remaining waiters when one waiter interrupts", () =>
    Effect.gen(function* () {
      let lookups = 0;
      const started = yield* Deferred.make<void>();
      const gate = yield* Deferred.make<string>();
      const read = yield* makeSingleflight({
        key: (id: string) => id,
        lookup: (id: string) =>
          Effect.gen(function* () {
            lookups++;
            yield* Deferred.succeed(started, undefined);
            const suffix = yield* Deferred.await(gate);
            return `${id}:${suffix}`;
          }),
      });

      const interrupted = yield* read("env-1").pipe(
        Effect.provide(tokenLayer("token-alpha")),
        Effect.forkChild({ startImmediately: true }),
      );
      const survivor = yield* read("env-1").pipe(
        Effect.provide(tokenLayer("token-alpha")),
        Effect.forkChild({ startImmediately: true }),
      );

      yield* Deferred.await(started);
      for (let turn = 0; turn < 5; turn++) {
        yield* Effect.yieldNow;
      }
      expect(lookups).toBe(1);
      yield* Fiber.interrupt(interrupted);
      yield* Deferred.succeed(gate, "ready");
      const survivorResult = yield* Fiber.join(survivor);
      expect(survivorResult).toBe("env-1:ready");
      expect(lookups).toBe(1);
    }),
  );
});

const stackLayerWithToken =
  (raw: string) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(
      Effect.provide(Layer.fresh(RailwayClientStateLive)),
      Effect.provide(tokenLayer(raw)),
    );

describe("Railway create rate-limit gates", { tags: ["unit", "provider:railway", "local"] }, () => {
  it.effect(
    "serializes environment creates 31 seconds apart across independent Layer instances sharing Credentials",
    () =>
      Effect.gen(function* () {
        const ranAt: Array<{ readonly stack: string; readonly at: number }> = [];
        const recordCreate = (stack: string) =>
          Clock.currentTimeMillis.pipe(
            Effect.map((at) => {
              ranAt.push({ stack, at });
              return `${stack}:${at}`;
            }),
          );

        const stackA = yield* waitOutEnvironmentCreateRateLimit(recordCreate("stack-a")).pipe(
          stackLayerWithToken("token-create-shared"),
          Effect.forkChild({ startImmediately: true }),
        );
        const stackB = yield* waitOutEnvironmentCreateRateLimit(recordCreate("stack-b")).pipe(
          stackLayerWithToken("token-create-shared"),
          Effect.forkChild({ startImmediately: true }),
        );

        expect(yield* Fiber.join(stackA)).toBe("stack-a:0");
        yield* TestClock.adjust("30 seconds");
        expect(ranAt).toEqual([{ stack: "stack-a", at: 0 }]);

        yield* TestClock.adjust("1 second");
        expect(yield* Fiber.join(stackB)).toBe("stack-b:31000");
        expect(ranAt).toEqual([
          { stack: "stack-a", at: 0 },
          { stack: "stack-b", at: 31_000 },
        ]);
      }),
  );

  it.effect(
    "runs projectCreate and environmentCreate concurrently under the same Credentials while serializing each bucket",
    () =>
      Effect.gen(function* () {
        const ranAt: Array<{ readonly kind: string; readonly at: number }> = [];
        const recordKind = (kind: string) =>
          Clock.currentTimeMillis.pipe(
            Effect.map((at) => {
              ranAt.push({ kind, at });
              return `${kind}:${at}`;
            }),
          );

        const project1 = yield* waitOutProjectCreateRateLimit(recordKind("project-1")).pipe(
          stackLayerWithToken("token-independent-buckets"),
          Effect.forkChild({ startImmediately: true }),
        );
        const env1 = yield* waitOutEnvironmentCreateRateLimit(recordKind("env-1")).pipe(
          stackLayerWithToken("token-independent-buckets"),
          Effect.forkChild({ startImmediately: true }),
        );
        const project2 = yield* waitOutProjectCreateRateLimit(recordKind("project-2")).pipe(
          stackLayerWithToken("token-independent-buckets"),
          Effect.forkChild({ startImmediately: true }),
        );

        expect(yield* Fiber.join(project1)).toBe("project-1:0");
        expect(yield* Fiber.join(env1)).toBe("env-1:0");
        yield* TestClock.adjust("30 seconds");
        expect(ranAt).toEqual([
          { kind: "project-1", at: 0 },
          { kind: "env-1", at: 0 },
        ]);

        yield* TestClock.adjust("1 second");
        expect(yield* Fiber.join(project2)).toBe("project-2:31000");
      }),
  );

  it.effect(
    "runs creates under distinct Credentials tokens concurrently with zero cross-token wait",
    () =>
      Effect.gen(function* () {
        const bothEntered = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        let entered = 0;

        const concurrentCreate = (label: string) =>
          Effect.gen(function* () {
            const startedAt = yield* Clock.currentTimeMillis;
            if (++entered === 2) {
              yield* Deferred.succeed(bothEntered, undefined);
            }
            yield* Deferred.await(release);
            return { label, startedAt };
          });

        const alpha = yield* waitOutEnvironmentCreateRateLimit(concurrentCreate("alpha")).pipe(
          stackLayerWithToken("token-create-alpha"),
          Effect.forkChild({ startImmediately: true }),
        );
        const beta = yield* waitOutEnvironmentCreateRateLimit(concurrentCreate("beta")).pipe(
          stackLayerWithToken("token-create-beta"),
          Effect.forkChild({ startImmediately: true }),
        );

        yield* Deferred.await(bothEntered);
        yield* Deferred.succeed(release, undefined);

        expect(yield* Fiber.join(alpha)).toEqual({ label: "alpha", startedAt: 0 });
        expect(yield* Fiber.join(beta)).toEqual({ label: "beta", startedAt: 0 });
      }),
  );
});

describe("Railway partition leftovers", { tags: ["unit", "provider:railway", "local"] }, () => {
  it("skips deleted ghost service entries absent from liveServiceIds while reporting live ones", () => {
    const config = {
      services: {
        "svc-ghost": { source: { image: "postgres:16" } },
        "svc-live": { source: { image: "postgres:16" } },
        "svc-deleted": { isDeleted: true },
      },
      volumes: {
        "vol-live": { mountPath: "/data" },
      },
    };
    expect(
      partitionLeftovers({
        config,
        sandboxes: [],
        liveServiceIds: new Set(["svc-live"]),
      }),
    ).toEqual(["service svc-live", "volume vol-live"]);
  });

  it("keeps reporting all non-deleted services when liveServiceIds is omitted", () => {
    const config = {
      services: {
        "svc-a": { source: { image: "postgres:16" } },
        "svc-deleted": { isDeleted: true },
      },
    };
    expect(partitionLeftovers({ config, sandboxes: [] })).toEqual(["service svc-a"]);
  });
});

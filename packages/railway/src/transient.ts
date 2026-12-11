import { Credentials, type GraphQLTransportError } from "@distilled.cloud/railway";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import {
  type CreateGate,
  credentialDigestOf,
  makeSingleflight,
  RailwayClientState,
  RailwayClientStateLive,
  withEnvironmentCreateGate,
  withProjectCreateGate,
  withVolumeCreateGate,
} from "./internal/clientState.ts";

export { credentialDigestOf, makeSingleflight, RailwayClientStateLive };

/** Railway allows one project create and one environment create per 30 seconds per workspace. */
const CREATE_WINDOW_MS = 31_000;

const isCreateRefusal = (error: { readonly _tag: string; readonly retryAfter?: number }) =>
  error._tag === "RailwayRateLimited" && error.retryAfter === undefined;

/** The most a create waits on refusals in total, beyond this process's own spacing. */
const CREATE_REFUSAL_BUDGET_MS = 120_000;

/** At most 8 sends of one create. */
const CREATE_REFUSAL_RESENDS = 7;

const currentCredentialsDigest: Effect.Effect<string> = Effect.gen(function* () {
  const credentialsOption = yield* Effect.serviceOption(Credentials);
  if (Option.isNone(credentialsOption)) return "no-credentials";
  const resolved = yield* Effect.result(credentialsOption.value);
  if (Result.isFailure(resolved)) return "invalid-credentials";
  return yield* credentialDigestOf(resolved.success);
});

const makeCreateRateLimitWaiter =
  (gate: CreateGate) =>
  <A, E extends { readonly _tag: string }, R>(
    effect: Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E, R> =>
    Effect.gen(function* () {
      const digest = yield* currentCredentialsDigest;
      return yield* gate(digest, (readLastAcceptedAt, recordAcceptedAt) => {
        const send = Effect.gen(function* () {
          const previous = yield* readLastAcceptedAt;
          if (previous !== undefined) {
            const now = yield* Clock.currentTimeMillis;
            if (now >= previous) {
              const wait = previous + CREATE_WINDOW_MS - now;
              if (wait > 0) yield* Effect.sleep(Duration.millis(wait));
            }
          }
          const result = yield* effect;
          const acceptedAt = yield* Clock.currentTimeMillis;
          yield* recordAcceptedAt(acceptedAt);
          return result;
        });
        const attempt = (resends: number, waited: number): Effect.Effect<A, E, R> => {
          const wait = Math.min(2_000 * 2 ** resends, 30_000, CREATE_REFUSAL_BUDGET_MS - waited);
          return send.pipe(
            Effect.catchIf(
              (error) => isCreateRefusal(error) && resends < CREATE_REFUSAL_RESENDS && wait > 0,
              () =>
                Effect.sleep(Duration.millis(wait)).pipe(
                  Effect.flatMap(() => attempt(resends + 1, waited + wait)),
                ),
            ),
          );
        };
        return attempt(0, 0);
      });
    });

/**
 * Serializes `projectCreate` calls under the same Railway credentials 31 seconds
 * apart across Railway's workspace `projectCreate` 30-second window, resending
 * only unambiguous rate-limit refusals (`RailwayRateLimited` with no `retryAfter`).
 */
export const waitOutProjectCreateRateLimit = makeCreateRateLimitWaiter(withProjectCreateGate);

/**
 * Serializes `environmentCreate` calls under the same Railway credentials 31 seconds
 * apart across Railway's workspace `environmentCreate` 30-second window, independent
 * of `projectCreate`, resending only unambiguous rate-limit refusals.
 */
export const waitOutEnvironmentCreateRateLimit =
  makeCreateRateLimitWaiter(withEnvironmentCreateGate);

/**
 * Alias for `waitOutEnvironmentCreateRateLimit` preserved for subpath callers.
 */
export const waitOutCreateRateLimit = waitOutEnvironmentCreateRateLimit;

/**
 * Railway refuses a burst of volume creates (`You are creating volumes too
 * quickly`), and the refusal creates nothing, so only it is resent: up to 4
 * times, 2, 4, 8 and 16 seconds apart (30 seconds in all). The gate is held
 * while waiting, so other volume creates under the same credentials don't add
 * to the burst.
 */
export const retryVolumeCreateRateLimit = <A, E extends { readonly _tag: string }, R>(
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  Effect.gen(function* () {
    const digest = yield* currentCredentialsDigest;
    return yield* withVolumeCreateGate(
      digest,
      effect.pipe(
        Effect.retry({
          while: isCreateRefusal,
          schedule: Schedule.exponential("2 seconds"),
          times: 4,
        }),
      ),
    );
  });

/** The longest rate-limit reset a delete waits out. */
const DELETE_RESET_LIMIT_SECONDS = 30;

/** The most a delete waits on rate limits in total. */
const DELETE_WAIT_BUDGET_SECONDS = 55;

const DELETE_RATE_LIMIT_RESENDS = 8;

/**
 * Resends a delete refused with `RailwayRateLimited` whose reset is at most 30
 * seconds away, after waiting for that reset; at most 8 times and 55 seconds
 * in all. A delete is idempotent, so a short burst limit should not fail a
 * teardown. A refusal with a longer reset, or none, fails at once with the
 * typed error: a spent hourly quota fails clearly, and state keeps the row for
 * the next destroy.
 */
export const retryDeleteOnShortRateLimit =
  <
    Args extends Array<unknown>,
    A,
    E extends { readonly _tag: string; readonly retryAfter?: number },
    R,
  >(
    send: (...args: Args) => Effect.Effect<A, E, R>,
  ) =>
  (...args: Args): Effect.Effect<A, E, R> => {
    const attempt = (resends: number, waited: number): Effect.Effect<A, E, R> =>
      send(...args).pipe(
        Effect.catchIf(
          (error) =>
            error._tag === "RailwayRateLimited" &&
            error.retryAfter !== undefined &&
            error.retryAfter <= DELETE_RESET_LIMIT_SECONDS &&
            waited + error.retryAfter <= DELETE_WAIT_BUDGET_SECONDS &&
            resends < DELETE_RATE_LIMIT_RESENDS,
          (error) => {
            const wait = error.retryAfter ?? 0;
            return Effect.sleep(Duration.seconds(wait)).pipe(
              Effect.flatMap(() => attempt(resends + 1, waited + wait)),
            );
          },
        ),
      );
    return attempt(0, 0);
  };

export const waitOutVolumeCreateThrottle = retryVolumeCreateRateLimit;

/**
 * One in-flight environment-config mutation per environment. Railway's
 * own IaC apply is a single `environmentPatchCommit` of the whole desired
 * state. Alchemy splits that across Group / Bucket / ServiceDomain, and
 * `serviceDomainCreate` races those patches — the API answers
 * `Failed to create service domain, please try again`.
 */
export const withEnvironmentConfigLock = <A, E, R>(
  environmentId: string,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  Effect.serviceOption(RailwayClientState).pipe(
    Effect.flatMap((state) =>
      Option.isSome(state) ? state.value.withEnvironmentConfigLock(environmentId, effect) : effect,
    ),
  );

const isTransportError = <E extends { readonly _tag: string }>(
  error: E,
): error is E & GraphQLTransportError => error._tag === "GraphQLTransportError";

/**
 * Railway never answered the request (network drop).
 */
export const isNoResponse = <E extends { readonly _tag: string }>(
  error: E,
): error is E & GraphQLTransportError => isTransportError(error) && error.status === undefined;

/**
 * Railway's edge answered with a 5xx and no GraphQL body, or nothing answered:
 * a mutation may or may not have run. A 4xx with no GraphQL body means it did
 * not run.
 */
export const isOutcomeUnknown = <E extends { readonly _tag: string }>(
  error: E,
): error is E & GraphQLTransportError =>
  isTransportError(error) && (error.status === undefined || error.status >= 500);

/**
 * Retries `decideAndWrite` when Railway refuses a write as
 * `RailwayStaleEnvironmentBase` or drops the response (a 5xx or unanswered
 * `GraphQLTransportError`). Each attempt must re-read the environment.
 */
export const retryOnStaleBase = <A, E extends { readonly _tag: string }, R>(
  decideAndWrite: Effect.Effect<A, E, R>,
) =>
  decideAndWrite.pipe(
    Effect.retry({
      while: (error) => error._tag === "RailwayStaleEnvironmentBase" || isOutcomeUnknown(error),
      schedule: Schedule.exponential("200 millis"),
      times: 4,
    }),
  );

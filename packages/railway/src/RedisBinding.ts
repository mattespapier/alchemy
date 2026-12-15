import type { Url } from "@alchemy.run/redis";
import { UrlMissing as RedisUrlMissing } from "@alchemy.run/redis";
import * as Binding from "alchemy/Binding";
import * as Output from "alchemy/Output";
import { CurrentRuntimeContext, sanitizeKey } from "alchemy/RuntimeContext";
import type * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import { envUri } from "./internal/ConnectionUri.ts";
import { isRailwayHost } from "./MountVolume.ts";
import type { Redis } from "./Redis.ts";

export const REDIS_URL_ENV = "REDIS_URL";

/**
 * Shared scaffolding for Railway Redis bindings.
 *
 * Each `{Op}Http.ts` is a thin `Layer.effect` over {@link makeRedisBinding}.
 * Deploy-time writes {@link redisEnvKey} (plus the generic `REDIS_URL`,
 * which the last bound Redis wins) onto the host Service as a Railway
 * reference (`${{RedisName.REDIS_URL}}`). Runtime commands read the
 * per-resource key (falling back to `REDIS_URL`) from `CurrentRuntimeContext`
 * or the environment; callers never read `Config.Redacted`.
 *
 * The RESP client lives in `@alchemy.run/redis`. This file only wires the
 * Railway host binding.
 *
 * Railway does not issue runtime OIDC or workload identity tokens, so this
 * binding injects the Redis service's `REDIS_URL` reference onto the host as a
 * secret environment variable.
 *
 * NOT exported from `index.ts`.
 */

const asPlain = (value: unknown): string | undefined => {
  if (typeof value === "string" && value.length > 0) return value;
  if (Redacted.isRedacted(value)) return value.pipe(Redacted.value, asPlain);
  return undefined;
};

const readEnvKey = (key: string): Effect.Effect<string | undefined, Config.ConfigError> =>
  Effect.gen(function* () {
    const runtime = yield* CurrentRuntimeContext;
    if (runtime !== undefined) {
      const fromRuntime = asPlain(yield* runtime.get<unknown>(key));
      if (fromRuntime !== undefined) return fromRuntime;
    }
    const fromConfig = yield* envUri(key);
    return fromConfig.length > 0 ? fromConfig : undefined;
  });

/**
 * The host env key for one Redis resource's URL. Logical ids that differ only
 * in punctuation share a key.
 */
const redisEnvKey = (redis: Pick<Redis, "LogicalId">) =>
  `RAILWAY_REDIS_${sanitizeKey(redis.LogicalId).toUpperCase()}_URL`;

export const makeRedisBinding = <Client>(options: { makeClient: (url: Url) => Client }) =>
  Effect.succeed(
    Effect.fn(function* (redis: Redis) {
      const envKey = redisEnvKey(redis);
      if (!globalThis.__ALCHEMY_RUNTIME__) {
        const host = yield* Binding.Host;
        if (isRailwayHost(host)) {
          // Resolve the physical service name at apply, not at Service
          // init — LogicalId (`Cache`) is not a Railway variable
          // reference. Same Output-in-env pattern as ConnectPostgres.
          // HAProxy holds REDIS_URL once `highAvailability` is on.
          const reference = Output.map(
            Output.asOutput(redis.frontServiceName as Output.Output<string>),
            (name) => `\${{${name}.${REDIS_URL_ENV}}}`,
          );
          yield* host.bind`${redis}`({
            env: { [envKey]: reference, [REDIS_URL_ENV]: reference },
          });
        }
      }

      const missing = new RedisUrlMissing({
        resourceName: asPlain(redis.name) ?? redis.LogicalId,
      });
      const url: Url = Effect.gen(function* () {
        const byResource = yield* readEnvKey(envKey);
        if (byResource !== undefined) return byResource;
        const fallback = yield* readEnvKey(REDIS_URL_ENV);
        if (fallback !== undefined) return fallback;
        return yield* missing;
      }).pipe(Effect.catchTag("ConfigError", () => Effect.fail(missing)));
      return options.makeClient(url);
    }),
  );

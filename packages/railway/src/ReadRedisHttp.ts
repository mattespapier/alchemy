import * as Layer from "effect/Layer";
import { ReadRedis } from "./ReadRedis.ts";
import { makeRedisBinding } from "./RedisBinding.ts";
import { makeReadRedisClient } from "./RedisHttp.ts";

/**
 * Implementation of {@link ReadRedis} over the RESP protocol on TCP to the
 * Redis service's private address (no HTTP is involved).
 *
 * ### Provide the layer
 * **Example:** On a Function or Service
 * ```typescript
 * Effect.gen(function* () {
 *   const cache = yield* Railway.ReadRedis(Cache);
 *   const value = yield* cache.get("marker");
 *   return value;
 * }).pipe(Effect.provide(Railway.ReadRedisHttp))
 * ```
 *
 * @layer
 * @product Redis
 * @provides Railway.ReadRedis
 */
export const ReadRedisHttp = Layer.effect(
  ReadRedis,
  makeRedisBinding({
    makeClient: makeReadRedisClient,
  }),
);

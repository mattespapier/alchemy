import * as Layer from "effect/Layer";
import { ReadWriteRedis } from "./ReadWriteRedis.ts";
import { makeRedisBinding } from "./RedisBinding.ts";
import { makeReadWriteRedisClient } from "./RedisHttp.ts";

/**
 * Implementation of {@link ReadWriteRedis} over the RESP protocol on TCP to the
 * Redis service's private address (no HTTP is involved).
 *
 * ### Provide the layer
 * **Example:** On a Function or Service
 * ```typescript
 * Effect.gen(function* () {
 *   const cache = yield* Railway.ReadWriteRedis(Cache);
 *   yield* cache.set("marker", "hello");
 *   return yield* cache.get("marker");
 * }).pipe(Effect.provide(Railway.ReadWriteRedisHttp))
 * ```
 *
 * @layer
 * @product Redis
 * @provides Railway.ReadWriteRedis
 */
export const ReadWriteRedisHttp = Layer.effect(
  ReadWriteRedis,
  makeRedisBinding({
    makeClient: makeReadWriteRedisClient,
  }),
);

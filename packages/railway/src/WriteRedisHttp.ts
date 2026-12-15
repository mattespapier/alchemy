import * as Layer from "effect/Layer";
import { makeRedisBinding } from "./RedisBinding.ts";
import { makeWriteRedisClient } from "./RedisHttp.ts";
import { WriteRedis } from "./WriteRedis.ts";

/**
 * Implementation of {@link WriteRedis} over the RESP protocol on TCP to the
 * Redis service's private address (no HTTP is involved).
 *
 * ### Provide the layer
 * **Example:** On a Function or Service
 * ```typescript
 * Effect.gen(function* () {
 *   const cache = yield* Railway.WriteRedis(Cache);
 *   yield* cache.set("marker", "hello");
 * }).pipe(Effect.provide(Railway.WriteRedisHttp))
 * ```
 *
 * @layer
 * @product Redis
 * @provides Railway.WriteRedis
 */
export const WriteRedisHttp = Layer.effect(
  WriteRedis,
  makeRedisBinding({
    makeClient: makeWriteRedisClient,
  }),
);

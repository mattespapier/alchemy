import * as Binding from "alchemy/Binding";
import type * as Effect from "effect/Effect";
import type { ReadRedisClient } from "./ReadRedis.ts";
import type { Redis } from "./Redis.ts";
import type { WriteRedisClient } from "./WriteRedis.ts";

/**
 * Bind a {@link Redis} database with read + write access.
 *
 * `ReadWriteRedis` is the Context tag, the type, and the callable —
 * `yield* Railway.ReadWriteRedis(Cache)`. Provide {@link ReadWriteRedisHttp}.
 *
 * Railway does not issue runtime OIDC or workload identity tokens, so this
 * binding injects the Redis service's `REDIS_URL` reference onto the host as a
 * secret environment variable.
 *
 * The split narrows the client interface only. Every level binds the same
 * full-access Redis URL; it is not a server-enforced permission.
 *
 * It binds only onto a Railway {@link Service} or {@link Function}, whose
 * private network reaches the Redis. On any other host nothing is bound;
 * commands read `REDIS_URL` from the host's environment, and fail with
 * `RedisUrlMissing` only when it is unset.
 *
 * ### Read and write
 * **Example:** Round-trip a key
 * ```typescript
 * import * as Railway from "@alchemy.run/railway";
 * import * as Effect from "effect/Effect";
 * import * as HttpServerResponse from "effect/http/HttpServerResponse";
 * import { Cache, Site } from "./stack.ts";
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url },
 *   Effect.gen(function* () {
 *     const cache = yield* Railway.ReadWriteRedis(Cache);
 *     return {
 *       fetch: Effect.gen(function* () {
 *         yield* cache.set("marker", "hello");
 *         const value = yield* cache.get("marker");
 *         return yield* HttpServerResponse.json({ value });
 *       }),
 *     };
 *   }).pipe(Effect.provide(Railway.ReadWriteRedisHttp)),
 * ) {}
 * ```
 *
 * @binding
 * @product Redis
 */
export interface ReadWriteRedis extends Binding.Service<
  ReadWriteRedis,
  "Railway.ReadWriteRedis",
  (redis: Redis) => Effect.Effect<ReadWriteRedisClient>
> {}

export const ReadWriteRedis = Binding.Service<ReadWriteRedis>("Railway.ReadWriteRedis");

export interface ReadWriteRedisClient extends ReadRedisClient, WriteRedisClient {}

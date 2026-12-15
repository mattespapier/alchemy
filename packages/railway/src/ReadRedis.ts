import type { ReadClient } from "@alchemy.run/redis";
import * as Binding from "alchemy/Binding";
import type * as Effect from "effect/Effect";
import type { Redis } from "./Redis.ts";

/**
 * Bind a {@link Redis} database with read access (`get`, `ping`).
 *
 * `ReadRedis` is the Context tag, the type, and the callable —
 * `yield* Railway.ReadRedis(Cache)`. Provide {@link ReadRedisHttp}.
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
 * ### Read
 * **Example:** Get a key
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
 *     const cache = yield* Railway.ReadRedis(Cache);
 *     return {
 *       fetch: Effect.gen(function* () {
 *         const value = yield* cache.get("marker");
 *         return yield* HttpServerResponse.json({ value });
 *       }),
 *     };
 *   }).pipe(Effect.provide(Railway.ReadRedisHttp)),
 * ) {}
 * ```
 *
 * @binding
 * @product Redis
 */
export interface ReadRedis extends Binding.Service<
  ReadRedis,
  "Railway.ReadRedis",
  (redis: Redis) => Effect.Effect<ReadRedisClient>
> {}

export const ReadRedis = Binding.Service<ReadRedis>("Railway.ReadRedis");

export type ReadRedisClient = ReadClient;

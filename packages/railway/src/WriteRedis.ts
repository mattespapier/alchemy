import type { WriteClient } from "@alchemy.run/redis";
import * as Binding from "alchemy/Binding";
import type * as Effect from "effect/Effect";
import type { Redis } from "./Redis.ts";

/**
 * Bind a {@link Redis} database with write access (`set`, `del`).
 *
 * `WriteRedis` is the Context tag, the type, and the callable —
 * `yield* Railway.WriteRedis(Cache)`. Provide {@link WriteRedisHttp}.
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
 * ### Write
 * **Example:** Set a key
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
 *     const cache = yield* Railway.WriteRedis(Cache);
 *     return {
 *       fetch: Effect.gen(function* () {
 *         yield* cache.set("marker", "hello");
 *         return yield* HttpServerResponse.json({ ok: true });
 *       }),
 *     };
 *   }).pipe(Effect.provide(Railway.WriteRedisHttp)),
 * ) {}
 * ```
 *
 * @binding
 * @product Redis
 */
export interface WriteRedis extends Binding.Service<
  WriteRedis,
  "Railway.WriteRedis",
  (redis: Redis) => Effect.Effect<WriteRedisClient>
> {}

export const WriteRedis = Binding.Service<WriteRedis>("Railway.WriteRedis");

export type WriteRedisClient = WriteClient;

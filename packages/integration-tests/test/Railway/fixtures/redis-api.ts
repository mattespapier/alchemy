import * as Railway from "@alchemy.run/railway";
import { rpcEnvKeys } from "@alchemy.run/railway/rpc-token";
import {
  CurrentRuntimeContext,
  RuntimeContext,
  type BaseRuntimeContext,
} from "alchemy/RuntimeContext";
import * as Effect from "effect/Effect";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Redacted from "effect/Redacted";
import { Site } from "./bindings-shared.ts";
import { BucketApi } from "./bucket-api-tag.ts";
import { REDIS_KEY, REDIS_VALUE, SESSIONS_VALUE } from "./redis-shared.ts";

export const Cache = Railway.Redis("Cache", { project: Site });

export const Sessions = Railway.Redis("Sessions", { project: Site });

export { REDIS_KEY, REDIS_VALUE, SESSIONS_VALUE, Site };

export const REDIS_PORT = 3000;

/**
 * HTTP Service that PINGs Redis and round-trips a key via
 * {@link Railway.ReadWriteRedis} on `Cache`, and writes and reads the same
 * key on a second Redis, `Sessions`, through {@link Railway.WriteRedis} and
 * {@link Railway.ReadRedis}.
 */
export default class RedisApi extends Railway.Service<RedisApi>()(
  "RedisApi",
  {
    project: Site,
    main: import.meta.url,
    port: REDIS_PORT,
  },
  Effect.gen(function* () {
    const cache = yield* Railway.ReadWriteRedis(Cache);
    const sessionsWriter = yield* Railway.WriteRedis(Sessions);
    const sessionsReader = yield* Railway.ReadRedis(Sessions);
    const bucketRpc = yield* Railway.bindService(BucketApi);

    return {
      fetch: Effect.gen(function* () {
        const request = yield* HttpServerRequest;
        const path = new URL(request.url, "http://service").pathname;

        if (path === "/health" || path === "/") {
          const body = yield* cache.ping();
          return yield* HttpServerResponse.json({ pong: /pong/i.test(body) });
        }

        if (path === "/set") {
          yield* cache.set(REDIS_KEY, REDIS_VALUE);
          return yield* HttpServerResponse.json({ ok: true, key: REDIS_KEY });
        }

        if (path === "/get") {
          const value = yield* cache.get(REDIS_KEY);
          return yield* HttpServerResponse.json({
            ok: value === REDIS_VALUE,
            value,
          });
        }

        if (path === "/sessions/set") {
          yield* sessionsWriter.set(REDIS_KEY, SESSIONS_VALUE);
          return yield* HttpServerResponse.json({ ok: true, key: REDIS_KEY });
        }

        if (path === "/sessions/get") {
          const value = yield* sessionsReader.get(REDIS_KEY);
          return yield* HttpServerResponse.json({ value });
        }

        if (path === "/rpc-check") {
          const pong = yield* bucketRpc.ping();
          const rpcKeys = rpcEnvKeys("BucketApi");
          const currentRuntime = yield* CurrentRuntimeContext;
          const wrongTokenRuntime: BaseRuntimeContext = {
            Type: "Railway.Service",
            id: "RedisApi",
            env: {},
            get: <T>(key: string) =>
              key === rpcKeys.token
                ? Effect.succeed(Redacted.make("wrong-rpc-token") as T)
                : currentRuntime !== undefined
                  ? currentRuntime.get<T>(key)
                  : Effect.undefined,
            set: (key) => Effect.succeed(key),
          };
          const wrongStub = yield* Railway.bindService(BucketApi).pipe(
            Effect.provideService(RuntimeContext, wrongTokenRuntime),
          );
          const unauthorized: unknown = yield* Effect.flip(
            wrongStub.ping() as Effect.Effect<string, unknown>,
          );
          const missingMethod: unknown = Reflect.get(bucketRpc, "missing");
          // Probing an undeclared RPC method on the Proxy stub requires narrowing its Effect return type.
          const missingEffect =
            typeof missingMethod === "function"
              ? (missingMethod() as Effect.Effect<unknown, unknown>)
              : undefined;
          const unknownMethod: unknown =
            missingEffect !== undefined ? yield* Effect.flip(missingEffect) : undefined;
          return yield* HttpServerResponse.json({
            ok: true,
            pong,
            unauthorizedTag:
              unauthorized instanceof Error && unauthorized instanceof Railway.RpcUnauthorized
                ? unauthorized._tag
                : "unexpected",
            unauthorizedMethod:
              unauthorized instanceof Error && unauthorized instanceof Railway.RpcUnauthorized
                ? unauthorized.method
                : undefined,
            callErrorTag:
              unknownMethod instanceof Error && unknownMethod instanceof Railway.RpcCallError
                ? unknownMethod._tag
                : "unexpected",
            callErrorMessage: String(unknownMethod),
          });
        }

        return yield* HttpServerResponse.json({ ok: false }, { status: 404 });
      }).pipe(
        Effect.catch((error) =>
          HttpServerResponse.json(
            {
              ok: false,
              error: String(error),
              cause:
                error !== null && typeof error === "object" && "cause" in error
                  ? String((error as { cause: unknown }).cause)
                  : undefined,
            },
            { status: 500 },
          ),
        ),
      ),
    };
  }).pipe(
    Effect.provide(Railway.ReadWriteRedisHttp),
    Effect.provide(Railway.WriteRedisHttp),
    Effect.provide(Railway.ReadRedisHttp),
  ),
) {}

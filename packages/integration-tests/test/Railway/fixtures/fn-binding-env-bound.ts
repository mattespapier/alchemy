import { Function } from "@alchemy.run/railway/Function";
import { ReadWriteRedis } from "@alchemy.run/railway/ReadWriteRedis";
import { ReadWriteRedisHttp } from "@alchemy.run/railway/ReadWriteRedisHttp";
import * as Effect from "effect/Effect";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { Cache, Site } from "./redis-shared.ts";
import { ActivePartition } from "./suite-env.ts";

/** Function that binds {@link Cache}; its unbound twin is `fn-binding-env-unbound.ts`. */
export default class BindingEnvFn extends Function<BindingEnvFn>()(
  "BindingEnvFn",
  { project: Site, environment: ActivePartition, main: import.meta.url },
  Effect.gen(function* () {
    yield* ReadWriteRedis(Cache);
    return { fetch: Effect.succeed(HttpServerResponse.text("bound")) };
  }).pipe(Effect.provide(ReadWriteRedisHttp)),
) {}

import { Function } from "@alchemy.run/railway/Function";
import * as Effect from "effect/Effect";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { Site } from "./redis-shared.ts";
import { ActivePartition } from "./suite-env.ts";

/** `fn-binding-env-bound.ts` with the Redis binding removed. */
export default class BindingEnvFn extends Function<BindingEnvFn>()(
  "BindingEnvFn",
  { project: Site, environment: ActivePartition, main: import.meta.url },
  Effect.succeed({ fetch: Effect.succeed(HttpServerResponse.text("unbound")) }),
) {}

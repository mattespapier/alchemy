import { Function } from "@alchemy.run/railway/Function";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Option from "effect/Option";
import { Partition, Site } from "./suite-env.ts";

export { Site };

/**
 * The environment a case deploys Ping into. Without it, Ping deploys into
 * the case's own Partition.
 */
export class PingEnvironment extends Context.Service<
  PingEnvironment,
  { readonly environmentId: string }
>()("PingEnvironment") {}

/**
 * Effect-native Railway.Function: bundled into a single file and
 * deployed as a canvas Function. No Docker. No registry.
 */
export default class Ping extends Function<Ping>()(
  "Ping",
  Effect.map(Effect.serviceOption(PingEnvironment), (environment) => ({
    project: Site,
    environment: Option.isSome(environment) ? environment.value : Partition,
    main: import.meta.url,
  })),
  Effect.gen(function* () {
    return {
      fetch: Effect.succeed(HttpServerResponse.text("ok")),
    };
  }),
) {}

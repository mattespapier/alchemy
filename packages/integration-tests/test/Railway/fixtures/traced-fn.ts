import { Function } from "@alchemy.run/railway/Function";
import * as Effect from "effect/Effect";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { ActivePartition, Site } from "./suite-env.ts";

/**
 * Effect-native Railway.Function with Railway tracing on: each request
 * exports a server span and its `traced-handler` child to Railway's receiver.
 */
export default class TracedFn extends Function<TracedFn>()(
  "TracedFn",
  {
    project: Site,
    environment: ActivePartition,
    main: import.meta.url,
    tracing: true,
  },
  Effect.gen(function* () {
    return {
      fetch: Effect.succeed(HttpServerResponse.text("traced")).pipe(
        Effect.withSpan("traced-handler"),
      ),
    };
  }),
) {}

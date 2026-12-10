import { bindFunction } from "@alchemy.run/railway/Bind";
import { Function } from "@alchemy.run/railway/Function";
import { RPC_PATH_PREFIX, RPC_TOKEN_HEADER, rpcEnvKeys } from "@alchemy.run/railway/rpc-token";
import { CurrentRuntimeContext, unpackEnvValue } from "alchemy/RuntimeContext";
import * as Config from "effect/Config";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import Greeter from "./rpc-greeter.ts";
import { Partition, Site } from "./rpc-shared.ts";

const bound = (key: string) =>
  CurrentRuntimeContext.pipe(
    Effect.flatMap((context) =>
      context !== undefined
        ? context.get<unknown>(key)
        : Config.option(Config.String(key)).pipe(
            Effect.map((value) => unpackEnvValue<unknown>(Option.getOrUndefined(value))),
            Effect.provideService(ConfigProvider.ConfigProvider, ConfigProvider.fromEnv()),
            Effect.orDie,
          ),
    ),
    Effect.map((value) =>
      Redacted.isRedacted(value) ? String(Redacted.value(value)) : String(value),
    ),
  );

/**
 * Tagged Function that binds {@link Greeter} and calls `.greet` over the
 * private mesh. Public fetch is the only way a laptop can observe the
 * trusted call. `GET /malformed` sends Greeter two authenticated requests a
 * stub never sends (a method name that is not valid percent-encoding and an
 * argument object instead of a list) and returns their statuses.
 */
export default class Caller extends Function<Caller>()(
  "Caller",
  {
    project: Site,
    environment: Partition,
    main: import.meta.url,
  },
  Effect.gen(function* () {
    const greeter = yield* bindFunction(Greeter);
    const http = yield* HttpClient.HttpClient;
    return {
      fetch: Effect.gen(function* () {
        const request = yield* HttpServerRequest;
        if (!request.url.includes("/malformed")) {
          const greeting = yield* greeter.greet("sam");
          return HttpServerResponse.text(greeting);
        }
        const keys = rpcEnvKeys("Greeter");
        const host = yield* bound(keys.host);
        const port = yield* bound(keys.port);
        const token = yield* bound(keys.token);
        const base = `http://${host}:${port}${RPC_PATH_PREFIX}`;
        const post = (path: string, body: string) =>
          http
            .execute(
              HttpClientRequest.post(`${base}${path}`).pipe(
                HttpClientRequest.setHeader(RPC_TOKEN_HEADER, token),
                HttpClientRequest.bodyText(body, "application/json"),
              ),
            )
            .pipe(Effect.map((response) => response.status));
        const badName = yield* post("%E0%A4%A", "[]");
        const objectArgs = yield* post("greet", JSON.stringify({ name: "sam" }));
        return yield* HttpServerResponse.json({ badName, objectArgs });
      }).pipe(Effect.orDie),
    };
  }),
) {}

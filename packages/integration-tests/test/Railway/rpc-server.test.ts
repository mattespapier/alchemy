import { serveRailwayRpc } from "@alchemy.run/railway/rpc-server";
import { RPC_PATH_PREFIX, RPC_TOKEN_ENV, RPC_TOKEN_HEADER } from "@alchemy.run/railway/rpc-token";
import { describe, expect, it } from "@alchemy.run/test";
import { safeHttpEffect } from "alchemy/Http";
import { encodeRpcArgs } from "alchemy/RpcArgs";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as HttpEffect from "effect/http/HttpEffect";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

const TOKEN = "a".repeat(64);
const PRIVATE_URL = "http://greeter.railway.internal:3000";
const PUBLIC_URL = "https://greeter.up.railway.app";
const PRIVATE_HOST = "greeter.railway.internal:3000";

const shape = {
  greet: (name: string) => Effect.succeed(`hello ${name}`),
  // JSON has no `undefined`, so the result names which arguments arrived undefined.
  undefinedArgs: (...args: ReadonlyArray<unknown>) =>
    Effect.succeed(args.map((arg) => (arg === undefined ? "undefined" : arg))),
};

const fallback = Effect.succeed(HttpServerResponse.text("ok"));

// The host's token as `serveRailwayRpc` reads it, through `Config`. Effect's
// default provider snapshots `process.env` on first use, so setting the env var
// inside a test never reaches it.
const webHandler = HttpEffect.toWebHandler(
  safeHttpEffect(
    serveRailwayRpc(shape, fallback).pipe(
      Effect.provideService(
        ConfigProvider.ConfigProvider,
        ConfigProvider.fromEnv({ env: { [RPC_TOKEN_ENV]: TOKEN } }),
      ),
    ),
  ),
);

class WebHandlerFailed extends Data.TaggedError("WebHandlerFailed")<{
  readonly cause: unknown;
}> {}

const fromPromise = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => new WebHandlerFailed({ cause }) });

const rpcPost = (
  url: string,
  headers: Record<string, string> = {},
  body = JSON.stringify(["sam"]),
) =>
  fromPromise(() =>
    webHandler(
      new Request(url, {
        method: "POST",
        headers: { "content-type": "application/json", ...headers },
        body,
      }),
    ),
  );

describe("Railway private-mesh RPC", { tags: ["unit", "provider:railway", "local"] }, () => {
  it.effect("serves value methods on the private mesh with the token", () =>
    Effect.gen(function* () {
      const response = yield* rpcPost(`${PRIVATE_URL}${RPC_PATH_PREFIX}greet`, {
        host: PRIVATE_HOST,
        [RPC_TOKEN_HEADER]: TOKEN,
      });
      expect(response.status).toBe(200);
      expect(yield* fromPromise(() => response.text())).toBe(JSON.stringify("hello sam"));
    }),
  );

  it.effect("keeps undefined RPC arguments undefined in any position", () =>
    Effect.gen(function* () {
      const response = yield* rpcPost(
        `${PRIVATE_URL}${RPC_PATH_PREFIX}undefinedArgs`,
        {
          host: PRIVATE_HOST,
          [RPC_TOKEN_HEADER]: TOKEN,
        },
        encodeRpcArgs([undefined, "a", undefined, null, undefined]),
      );
      expect(response.status).toBe(200);
      expect(yield* fromPromise(() => response.json())).toEqual([
        "undefined",
        "a",
        "undefined",
        null,
      ]);
    }),
  );

  it.effect("401s public Host even with the token", () =>
    Effect.gen(function* () {
      const response = yield* rpcPost(`${PUBLIC_URL}${RPC_PATH_PREFIX}greet`, {
        host: "greeter.up.railway.app",
        [RPC_TOKEN_HEADER]: TOKEN,
      });
      expect(response.status).toBe(401);
    }),
  );

  it.effect("401s the private mesh without a token", () =>
    Effect.gen(function* () {
      const response = yield* rpcPost(`${PRIVATE_URL}${RPC_PATH_PREFIX}greet`, {
        host: PRIVATE_HOST,
      });
      expect(response.status).toBe(401);
    }),
  );

  it.effect("401s a wrong token", () =>
    Effect.gen(function* () {
      const response = yield* rpcPost(`${PRIVATE_URL}${RPC_PATH_PREFIX}greet`, {
        host: PRIVATE_HOST,
        [RPC_TOKEN_HEADER]: "b".repeat(64),
      });
      expect(response.status).toBe(401);
    }),
  );

  it.effect("401s when X-Forwarded-Host is a public domain", () =>
    Effect.gen(function* () {
      const response = yield* rpcPost(`${PRIVATE_URL}${RPC_PATH_PREFIX}greet`, {
        host: PRIVATE_HOST,
        "x-forwarded-host": "greeter.up.railway.app",
        [RPC_TOKEN_HEADER]: TOKEN,
      });
      expect(response.status).toBe(401);
    }),
  );

  it.effect("400s a malformed percent-encoded RPC method path", () =>
    Effect.gen(function* () {
      const response = yield* rpcPost(`${PRIVATE_URL}${RPC_PATH_PREFIX}%E0%A4%A`, {
        host: PRIVATE_HOST,
        [RPC_TOKEN_HEADER]: TOKEN,
      });
      expect(response.status).toBe(400);
    }),
  );

  it.effect("falls through to fetch outside /__rpc__/", () =>
    Effect.gen(function* () {
      const response = yield* fromPromise(() => webHandler(new Request(`${PUBLIC_URL}/`)));
      expect(response.status).toBe(200);
      expect(yield* fromPromise(() => response.text())).toBe("ok");
    }),
  );
});

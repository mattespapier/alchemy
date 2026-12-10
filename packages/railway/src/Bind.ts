import * as Binding from "alchemy/Binding";
import type { Rpc } from "alchemy/Rpc";
import { encodeRpcArgs } from "alchemy/RpcArgs";
import { CurrentRuntimeContext, unwrapRedactedMarker } from "alchemy/RuntimeContext";
import { isYieldableEffectLike } from "alchemy/Util/effect";
import * as Config from "effect/Config";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Redacted from "effect/Redacted";
import { isRailwayHost } from "./MountVolume.ts";
import {
  DEFAULT_RPC_PORT,
  RPC_ERROR_TAG,
  RPC_PATH_PREFIX,
  RPC_TOKEN_HEADER,
  rpcEnvKeys,
} from "./rpc-token.ts";

export class RpcCallError extends Data.TaggedError("Railway.RpcCallError")<{
  readonly method: string;
  readonly cause: unknown;
}> {
  override get message(): string {
    return `Railway RPC call "${this.method}" failed: ${String(this.cause)}`;
  }
}

export class RpcUnauthorized extends Data.TaggedError("Railway.RpcUnauthorized")<{
  readonly method: string;
}> {
  override get message(): string {
    return `Railway RPC call "${this.method}" was rejected as unauthorized (HTTP 401).`;
  }
}

const asEnvString = (value: unknown): string => {
  if (typeof value === "string") return value;
  if (typeof value === "number") return String(value);
  if (Redacted.isRedacted(value)) {
    const inner = Redacted.value(value);
    return typeof inner === "string" ? inner : "";
  }
  return "";
};

const asEnvRedacted = (value: unknown): Redacted.Redacted<string> | undefined => {
  if (Redacted.isRedacted(value)) {
    const inner = Redacted.value(value);
    return typeof inner === "string" && inner.length > 0
      ? (value as Redacted.Redacted<string>)
      : undefined;
  }
  const plain = asEnvString(value);
  return plain.length > 0 ? Redacted.make(plain) : undefined;
};

const readRuntimeEnv = (key: string): Effect.Effect<unknown, Config.ConfigError> =>
  Effect.gen(function* () {
    const context = yield* CurrentRuntimeContext;
    if (context !== undefined) {
      const bound = yield* context.get<unknown>(key);
      if (bound !== undefined) return bound;
    }
    return yield* Config.String(key).pipe(Config.map(unwrapRedactedMarker), Config.withDefault(""));
  });

const fromEnv = (key: string): Effect.Effect<string, Config.ConfigError> =>
  readRuntimeEnv(key).pipe(Effect.map(asEnvString));

const fromEnvRedacted = (
  key: string,
): Effect.Effect<Redacted.Redacted<string> | undefined, Config.ConfigError> =>
  readRuntimeEnv(key).pipe(Effect.map(asEnvRedacted));

type RpcTarget = {
  readonly Type: string;
  readonly LogicalId: string;
  readonly dnsName?: unknown;
  readonly port?: unknown;
  readonly rpcToken?: unknown;
};

type RpcTargetRef<Shape, Req = never> =
  | (RpcTarget & Rpc<Shape>)
  | ({ readonly LogicalId: string } & Effect.Effect<RpcTarget & Rpc<Shape>, never, Req>);

const resolveTarget = <Shape, Req>(
  targetEff: RpcTargetRef<Shape, Req>,
): Effect.Effect<RpcTarget & Rpc<Shape>, never, Req> =>
  isYieldableEffectLike(targetEff)
    ? (targetEff as Effect.Effect<RpcTarget & Rpc<Shape>, never, Req>)
    : Effect.succeed(targetEff as RpcTarget & Rpc<Shape>);

/** Logical id without yielding the Resource (runtime has no engine). */
const logicalIdOf = (target: unknown): string => {
  const id =
    target !== null && (typeof target === "object" || typeof target === "function")
      ? (target as { LogicalId?: unknown }).LogicalId
      : undefined;
  if (typeof id === "string" && id.length > 0) return id;
  if (typeof target === "function") {
    const named = (target as { name?: unknown }).name;
    if (typeof named === "string" && named.length > 0) return named;
  }
  return "";
};

const makeStub = <Shape>(options: {
  readonly baseUrl: string;
  readonly token: Redacted.Redacted<string> | undefined;
}): Shape => {
  const { baseUrl, token } = options;
  return new Proxy(
    {},
    {
      get: (_obj, prop) => {
        if (typeof prop !== "string") return undefined;
        return (...args: unknown[]) =>
          Effect.gen(function* () {
            if (!baseUrl || token === undefined) {
              return yield* new RpcCallError({
                method: prop,
                cause: !baseUrl ? "missing host" : "missing token",
              });
            }
            // Global fetch, not HttpClient: a canvas Function's bundle must fit Railway's
            // 96KB start-command cap.
            const response = yield* Effect.tryPromise({
              try: () =>
                // oxlint-disable-next-line effecttsgo/global-fetch-in-effect -- untyped Proxy RPC stub; an HttpClient requirement would be invisible to callers' Shape and unsatisfied at runtime
                fetch(`${baseUrl}${RPC_PATH_PREFIX}${encodeURIComponent(prop)}`, {
                  method: "POST",
                  headers: {
                    "content-type": "application/json",
                    [RPC_TOKEN_HEADER]: Redacted.value(token),
                  },
                  body: encodeRpcArgs(args),
                  signal: AbortSignal.timeout(25_000),
                }),
              catch: (cause) => new RpcCallError({ method: prop, cause }),
            });
            if (response.status === 401) {
              return yield* new RpcUnauthorized({ method: prop });
            }
            if (!response.ok) {
              const body = yield* Effect.tryPromise({
                try: () => response.text(),
                catch: () => "",
              }).pipe(Effect.option, Effect.map(Option.getOrElse(() => "")));
              return yield* new RpcCallError({
                method: prop,
                cause:
                  body.length > 0 ? `HTTP ${response.status}: ${body}` : `HTTP ${response.status}`,
              });
            }
            const value = yield* Effect.tryPromise({
              try: () => response.json() as Promise<unknown>,
              catch: (cause) => new RpcCallError({ method: prop, cause }),
            });
            if (Predicate.isTagged(value, RPC_ERROR_TAG) && Predicate.hasProperty(value, "error")) {
              // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- forwards the remote service's error as it arrived over RPC
              return yield* Effect.fail(value.error);
            }
            return value;
          });
      },
    },
  ) as Shape;
};

const bindRpc = <Shape, Req = never>(
  targetEff: RpcTargetRef<Shape, Req>,
): Effect.Effect<Shape, Config.ConfigError, Req> =>
  Effect.gen(function* () {
    if (!globalThis.__ALCHEMY_RUNTIME__) {
      const target = yield* resolveTarget(targetEff);
      const keys = rpcEnvKeys(target.LogicalId);
      const host = yield* Binding.Host;
      // The target answers only on `.railway.internal`, so a host outside Railway gets
      // no binding.
      if (isRailwayHost(host)) {
        yield* host.bind`${target}`({
          env: {
            [keys.host]: target.dnsName,
            [keys.port]: target.port ?? DEFAULT_RPC_PORT,
            [keys.token]: target.rpcToken,
          },
        });
      }
    }

    const keys = rpcEnvKeys(logicalIdOf(targetEff));
    const hostName = yield* fromEnv(keys.host);
    const port = yield* fromEnv(keys.port);
    const token = yield* fromEnvRedacted(keys.token);
    const baseUrl =
      hostName.length > 0
        ? `http://${hostName}:${port.length > 0 ? port : String(DEFAULT_RPC_PORT)}`
        : "";

    return makeStub<Shape>({ baseUrl, token });
  });

/**
 * Bind a {@link Function} and return a typed schemaless RPC stub.
 * Calls go to `{dnsName}:{port}/__rpc__/{method}` on the private mesh
 * with a shared token, not the public `*.up.railway.app` URL.
 *
 * Railway does not sign runtime-to-runtime requests or issue OIDC/workload
 * identity tokens, so RPC calls authenticate with a per-target `Redacted`
 * shared token over `.railway.internal` instead of a federated identity.
 *
 * ### Call a Function from a Service
 * The Function serves its methods once it runs `yield* enableRailwayRpc()`.
 *
 * **Example:** The Function (`query.ts`)
 * ```typescript
 * import * as Railway from "@alchemy.run/railway";
 * import * as Effect from "effect/Effect";
 *
 * export const Site = Railway.Project("Site");
 *
 * export default class Query extends Railway.Function<Query>()(
 *   "Query",
 *   { project: Site, main: import.meta.url },
 *   Effect.gen(function* () {
 *     yield* Railway.enableRailwayRpc();
 *     return {
 *       greet: (name: string) => Effect.succeed(`hello ${name}`),
 *     };
 *   }),
 * ) {}
 * ```
 *
 * **Example:** The caller (`api.ts`)
 * ```typescript
 * import * as Railway from "@alchemy.run/railway";
 * import * as Effect from "effect/Effect";
 * import * as HttpServerResponse from "effect/http/HttpServerResponse";
 * import Query, { Site } from "./query.ts";
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url },
 *   Effect.gen(function* () {
 *     const query = yield* Railway.bindFunction(Query);
 *     return {
 *       fetch: Effect.gen(function* () {
 *         const greeting = yield* query.greet("sam");
 *         return HttpServerResponse.text(greeting);
 *       }),
 *     };
 *   }),
 * ) {}
 * ```
 *
 * ### Call a Service from a Function
 * {@link bindService} binds a tagged {@link Service} the same way, without
 * importing its implementation.
 *
 * **Example:** The Service tag (`api-tag.ts`)
 * ```typescript
 * import * as Railway from "@alchemy.run/railway";
 * import type * as Effect from "effect/Effect";
 *
 * export const Site = Railway.Project("Site");
 *
 * export class Api extends Railway.Service<Api>()("Api") {
 *   ping!: () => Effect.Effect<string>;
 * }
 * ```
 *
 * **Example:** The Service (`api.ts`)
 * ```typescript
 * import * as Effect from "effect/Effect";
 * import * as HttpServerResponse from "effect/http/HttpServerResponse";
 * import { Api, Site } from "./api-tag.ts";
 *
 * export default Api.make(
 *   { project: Site, main: import.meta.url, port: 3000 },
 *   Effect.gen(function* () {
 *     return {
 *       ping: () => Effect.succeed("pong"),
 *       fetch: Effect.succeed(HttpServerResponse.text("api")),
 *     };
 *   }),
 * );
 * ```
 *
 * **Example:** The caller (`query.ts`)
 * ```typescript
 * import * as Railway from "@alchemy.run/railway";
 * import * as Effect from "effect/Effect";
 * import * as HttpServerResponse from "effect/http/HttpServerResponse";
 * import { Api, Site } from "./api-tag.ts";
 *
 * export default class Query extends Railway.Function<Query>()(
 *   "Query",
 *   { project: Site, main: import.meta.url },
 *   Effect.gen(function* () {
 *     const api = yield* Railway.bindService(Api);
 *     return {
 *       fetch: Effect.gen(function* () {
 *         const pong = yield* api.ping();
 *         return HttpServerResponse.text(pong);
 *       }),
 *     };
 *   }),
 * ) {}
 * ```
 *
 * @binding
 * @product Function
 */
export const bindFunction = bindRpc;

/**
 * Bind a {@link Service} and return a typed schemaless RPC stub, authenticating
 * with a per-target `Redacted` shared token over `.railway.internal` because
 * Railway does not sign runtime-to-runtime requests or issue OIDC/workload
 * identity tokens. See {@link bindFunction} for examples.
 */
export const bindService = bindRpc;

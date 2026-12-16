import * as Gateway from "alchemy/Gateway";
import type { InputProps } from "alchemy/Input";
import * as Namespace from "alchemy/Namespace";
import * as Output from "alchemy/Output";
import { Random } from "alchemy/Random";
import { packEnvValueKeepRedacted } from "alchemy/RuntimeContext";
import { Self } from "alchemy/Self";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as Redacted from "effect/Redacted";
import { Service, type ServiceProps, type ServicePublicDomain } from "./Service.ts";

const entry = new URL(
  import.meta.url.endsWith(".ts") ? "./SandboxGatewayEntry.ts" : "./SandboxGatewayEntry.js",
  import.meta.url,
).pathname;

/** Where and how the gateway's Railway Service runs. Its program is the gateway. */
export type SandboxGatewayProps = InputProps<
  Omit<
    ServiceProps,
    | "main"
    | "handler"
    | "build"
    | "rpcToken"
    | "context"
    | "repo"
    | "branch"
    | "waitForChecks"
    | "rootDirectory"
    | "buildCommand"
    | "registryCredentials"
    | "imageUpdates"
    | "dockerfilePath"
    | "builder"
    | "watchPatterns"
    | "healthcheck"
    | "healthcheckPath"
    | "publicDomain"
  > & {
    /**
     * Keep the gateway's generated `*.up.railway.app` domain enabled (or adopt
     * an existing one). Passing `false` is disallowed because the sandbox
     * reaches the gateway over its public HTTPS URL.
     *
     * @default true
     */
    publicDomain?: Exclude<ServicePublicDomain, false>;
  }
>;

/**
 * Runs a sandbox's gateway as a Railway Service. Provide it to the sandbox's
 * binding Layers: it deploys one Service for that sandbox, which runs the same
 * program's Construction to build the bindings with their credentials kept as
 * Railway Service variables. The sandbox gets only the Service's HTTPS URL and
 * a gateway token, and its bindings call the ones the Service holds.
 *
 * Defaults `healthcheckPath` to `"/"`, which `alchemy/Gateway` answers with
 * `200 ok` without requiring a gateway token.
 *
 * ### Provide the layer
 * **Example:** Gateway Service in a Railway Project
 * ```typescript
 * Effect.provide(
 *   Railway.ConnectSandboxHttp.pipe(
 *     Layer.provide(Railway.SandboxGateway({ project: Site })),
 *   ),
 * )
 * ```
 *
 * @layer
 * @product Service
 * @provides Alchemy.Gateway
 */
export const SandboxGateway = <R = never>(
  props: SandboxGatewayProps | Effect.Effect<SandboxGatewayProps, never, R>,
) =>
  Layer.effect(
    Gateway.Gateway,
    // Yielding the resource class erases its `Providers` requirement; the
    // stack satisfies it at plan time.
    Effect.flatMap(Random, (makeRandom) =>
      Gateway.make(
        Effect.gen(function* () {
          const sandbox = yield* Self;
          const secret = yield* Namespace.push(sandbox.LogicalId, makeRandom("GatewayToken"));
          const resolved = Effect.isEffect(props) ? yield* props : props;
          const service = (yield* Namespace.push(
            sandbox.LogicalId,
            // The Service's own program is the gateway's entry, so there is
            // nothing to construct here.
            Service(
              Gateway.gatewayId(sandbox.LogicalId),
              {
                healthcheckPath: "/",
                ...resolved,
                main: entry,
                env: {
                  ...(resolved.env as Record<string, unknown> | undefined),
                  // Packed like every bound value while preserving the outer
                  // Redacted wrapper for plan diffs and variable upserts.
                  [Gateway.TOKEN_KEY]: secret.text.pipe(Output.map(packEnvValueKeepRedacted)),
                },
                build: { input: { plugins: [Gateway.programPlugin(sandbox)] } },
              } as InputProps<ServiceProps>,
              Effect.succeed({}),
            ),
          )) as Service;
          return {
            self: service,
            // `Service.url` is `string | undefined`, always populated when `publicDomain` is enabled.
            url: service.url as unknown as Output.Output<string, never>,
            // `Random.text` is typed as `Output<Redacted<string>>`.
            token: secret.text as unknown as Output.Output<Redacted.Redacted<string>, never>,
            set: (key, output) =>
              service.bind(`Gateway(${key})`, {
                env: { [key]: output.pipe(Output.map(packEnvValueKeepRedacted)) },
              }),
          } satisfies Gateway.Deployed;
        }),
        { type: Service.Type },
      ),
    ),
  );

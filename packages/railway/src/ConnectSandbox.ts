import * as Binding from "alchemy/Binding";
import type * as Effect from "effect/Effect";
import type { Sandbox, SandboxIdentity } from "./Sandbox.ts";
import type { ConnectedSandbox, SandboxBindingOptions } from "./SandboxClient.ts";

/**
 * Connect to a {@link Sandbox} declared in the stack from any host (a Railway
 * Service, Function, Cloudflare Worker, or Lambda). Provide
 * {@link ConnectSandboxHttp}.
 *
 * The handle implements `alchemy/Sandbox` (`exec`, streaming `start`, binary
 * `files`, `getTcpPort`) plus Railway's native `describe`, `heartbeat`,
 * `checkpoint`, `fork`, `attach`, and `destroy` over pure HTTPS. Its
 * `sandboxId` and `environmentId` are Effects resolved at runtime.
 *
 * Railway issues no runtime OIDC or workload identity tokens, and Alchemy never
 * copies the deployer's workspace `RAILWAY_API_TOKEN` into application
 * containers automatically. Pass an explicit scoped token via `{ token }`
 * (bound under a per-binding secret key) or configure `RAILWAY_TOKEN` on the
 * host.
 *
 * Pass a `Railway.Sandbox` resource directly when available rather than
 * unwrapping `{ sandboxId: box.sandboxId, environmentId: box.environmentId }`
 * so deploy, redeploy, and runtime derive the same stable environment-variable
 * key.
 *
 * ### Running commands and reading files in a declared Sandbox
 * **Example:** Connect from a Railway Service
 * ```typescript
 * const Site = Railway.Project("Site");
 * const Box = Railway.Sandbox("Box", { environment: Site, image: "alpine:3.21" });
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url },
 *   Effect.gen(function* () {
 *     const box = yield* Railway.ConnectSandbox(Box, {
 *       token: Config.Redacted("RAILWAY_SANDBOX_TOKEN"),
 *     });
 *     return {
 *       fetch: Effect.gen(function* () {
 *         yield* box.files.write("/tmp/greeting.txt", "hello");
 *         const result = yield* box.exec(["cat", "/tmp/greeting.txt"]);
 *         return yield* HttpServerResponse.json(result);
 *       }).pipe(Effect.orDie),
 *     };
 *   }).pipe(Effect.provide(Railway.ConnectSandboxHttp)),
 * ) {}
 * ```
 *
 * ### Streaming a process
 * **Example:** Follow NDJSON output frames and wait for exit
 * ```typescript
 * const proc = yield* box.start("echo one && echo two >&2");
 * const chunks = yield* proc.output.pipe(Stream.runCollect);
 * const { exitCode } = yield* proc.wait;
 * ```
 *
 * @binding
 * @product Sandbox
 */
export interface ConnectSandbox extends Binding.Service<
  ConnectSandbox,
  "Railway.ConnectSandbox",
  (
    sandbox: Sandbox | SandboxIdentity,
    options?: SandboxBindingOptions,
  ) => Effect.Effect<ConnectedSandbox>
> {}

export const ConnectSandbox = Binding.Service<ConnectSandbox>("Railway.ConnectSandbox");

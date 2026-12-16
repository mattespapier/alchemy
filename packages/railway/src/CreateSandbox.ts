import * as Binding from "alchemy/Binding";
import type { RuntimeContext } from "alchemy/RuntimeContext";
import type * as Effect from "effect/Effect";
import type { SandboxEnvironment } from "./Sandbox.ts";
import type {
  CreateSandboxInput,
  RailwaySandbox,
  RailwaySandboxError,
  SandboxBindingOptions,
  SandboxInfo,
} from "./SandboxClient.ts";

/** Runtime client returned by {@link CreateSandbox}. */
export interface CreateSandboxClient {
  /** Create a sandbox in the bound environment, wait until `RUNNING`, and return its handle. */
  create(
    input?: CreateSandboxInput,
  ): Effect.Effect<RailwaySandbox, RailwaySandboxError, RuntimeContext>;
  /** Look up an active (non-destroyed) sandbox by ID in the bound environment, or `undefined`. */
  get(
    sandboxId: string,
  ): Effect.Effect<RailwaySandbox | undefined, RailwaySandboxError, RuntimeContext>;
  /** List active sandboxes in the bound environment. */
  list(): Effect.Effect<ReadonlyArray<SandboxInfo>, RailwaySandboxError, RuntimeContext>;
  /** Destroy a sandbox by ID in the bound environment. Succeeds when already gone. */
  destroy(sandboxId: string): Effect.Effect<void, RailwaySandboxError, RuntimeContext>;
}

/**
 * Create, list, connect to, and destroy Railway sandboxes at runtime from any
 * host (a Railway Service, Function, Cloudflare Worker, or Lambda). Provide
 * {@link CreateSandboxHttp}.
 *
 * Sandboxes created at runtime are not deleted when the stack is destroyed:
 * destroy ephemeral sandboxes when finished (for example via
 * `Effect.acquireRelease`) or rely on `idleTimeoutMinutes`.
 *
 * Railway issues no runtime OIDC or workload identity tokens, and Alchemy never
 * copies the deployer's workspace `RAILWAY_API_TOKEN` into application
 * containers automatically. Pass an explicit scoped token via `{ token }`
 * (bound under a per-binding secret key) or configure `RAILWAY_TOKEN` on the
 * host.
 *
 * Pass a `Railway.Project` or `Railway.Environment` resource directly when
 * available rather than unwrapping `{ environmentId: env.environmentId }` so
 * deploy, redeploy, and runtime derive the same stable environment-variable key.
 *
 * Each handle implements `alchemy/Sandbox` (`exec`, streaming `start`, binary
 * `files`, `getTcpPort`) plus Railway's native `fork`, `checkpoint`,
 * `heartbeat`, and `destroy` over pure HTTPS, so it runs on Node, Bun, and
 * Cloudflare Workers and plugs into `AI.Sandboxes`.
 *
 * ### Ephemeral sandbox per request
 * **Example:** Create, run a command, and destroy
 * ```typescript
 * const Site = Railway.Project("Site");
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url },
 *   Effect.gen(function* () {
 *     const sandboxes = yield* Railway.CreateSandbox(Site, {
 *       token: Config.Redacted("RAILWAY_SANDBOX_TOKEN"),
 *     });
 *     return {
 *       fetch: Effect.gen(function* () {
 *         const box = yield* Effect.acquireRelease(
 *           sandboxes.create({ image: "alpine:3.21", idleTimeoutMinutes: 5 }),
 *           (s) => Effect.ignore(s.destroy()),
 *         );
 *         const res = yield* box.exec("uname -a");
 *         return yield* HttpServerResponse.json(res);
 *       }).pipe(Effect.orDie),
 *     };
 *   }).pipe(Effect.provide(Railway.CreateSandboxHttp)),
 * ) {}
 * ```
 *
 * @binding
 * @product Sandbox
 */
export interface CreateSandbox extends Binding.Service<
  CreateSandbox,
  "Railway.CreateSandbox",
  (
    environment: SandboxEnvironment,
    options?: SandboxBindingOptions,
  ) => Effect.Effect<CreateSandboxClient>
> {}

export const CreateSandbox = Binding.Service<CreateSandbox>("Railway.CreateSandbox");

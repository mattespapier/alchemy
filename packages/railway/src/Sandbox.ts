import type {
  SandboxFailureReason,
  SandboxNetworkIsolation,
  SandboxStatus,
} from "@distilled.cloud/railway";
import * as Binding from "alchemy/Binding";
import { isResolved } from "alchemy/Diff";
import type { Input } from "alchemy/Input";
import * as Output from "alchemy/Output";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import type { RuntimeContext } from "alchemy/RuntimeContext";
import type * as Config from "effect/Config";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import {
  environmentIdOf,
  idPending,
  projectIdOf,
  sandboxCheckpointCreate,
  sandboxCheckpointDelete,
  sandboxCheckpointRename,
  sandboxCheckpoints,
  type CloudCheckpoint,
} from "./GraphQL.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import {
  evictSandboxSession,
  makeRuntimeRailwayResolver,
  readRuntimePlain,
  runHttpExec,
  type BindingTokenEnvKeys,
  type SandboxSessionCache,
} from "./internal/SandboxHttp.ts";
import {
  bindSandboxHostEnv,
  createAndWaitSandbox,
  environmentSandboxes,
  getSandboxById,
  isSandboxGone,
  sandboxDestroyQuery,
  SandboxExecTimeoutInvalid,
  SandboxFailed,
  sandboxEnvKeys,
  sandboxHeartbeatQuery,
  SandboxIdleTimeoutInvalid,
  SandboxNotCreated,
  SandboxTemplateBuildFailed,
  unwrapVariables,
  validateIdleTimeoutMinutes,
  validateTimeoutSec,
  waitUntilGone,
  waitUntilSandboxRunning,
  type CloudSandbox,
} from "./internal/sandboxLifecycle.ts";
import type { RegistryCredentials } from "./internal/serviceRegistryCredentials.ts";
import { listInOwnedProjects } from "./Project.ts";
import type { Providers } from "./Providers.ts";

export {
  SandboxExecTimeoutInvalid,
  SandboxFailed,
  SandboxIdleTimeoutInvalid,
  SandboxNotCreated,
  SandboxTemplateBuildFailed,
};

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Project(...)` and `Project(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

/**
 * Environment identity a Sandbox is created in. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`,
 * or an `{ environmentId }` stub.
 */
export type SandboxEnvironment = { readonly environmentId: string; readonly projectId?: string };

/**
 * Sandbox identity for {@link execSandbox} and the other helpers. Accepts a
 * `Railway.Sandbox` or a `{ sandboxId, environmentId }` stub.
 */
export type SandboxIdentity = { readonly sandboxId: string; readonly environmentId: string };

/**
 * Create-time template for a sandbox. Mutually exclusive `instructions`
 * (build a recipe) and `name` (boot from a named checkpoint).
 */
export interface SandboxTemplate {
  /** Region in which to build the template. Checkpoints retain their captured region. */
  region?: string;
  /**
   * Build a template by running these shell instructions on the base
   * image. Mutually exclusive with `name`.
   */
  instructions?: readonly string[];
  /**
   * Boot from a saved checkpoint with this name. Mutually exclusive
   * with `instructions`.
   */
  name?: string;
  /**
   * Environment variables available to the template's build instructions.
   * Values may be plain strings, `Redacted.Redacted<string>` secrets, or
   * Railway variable references.
   */
  variables?: Record<string, string | Redacted.Redacted<string>>;
}

export interface SandboxDomain {
  /** Port of the HTTP server listening on `0.0.0.0`, from 1 to 65535. */
  port: number;
  /** Unique domain prefix. Railway generates one when omitted. */
  prefix?: string;
}

export interface SandboxResources {
  /** Maximum vCPU allocation. Fractional values are supported. */
  cpu?: number;
  /** Maximum memory allocation in GB. Subject to the workspace plan limit. */
  memoryGB?: number;
}

export interface SandboxProps {
  /**
   * Environment to create the sandbox in. Accepts a `Railway.Project`
   * (primary environment), a `Railway.Environment`, or
   * `{ environmentId }`. Changing it replaces the Sandbox.
   */
  environment: Ref<SandboxEnvironment>;
  /**
   * Container image to boot the sandbox from (for example `"alpine:3.21"` or
   * `"node:22-slim"`). Mutually exclusive with `template` and
   * `sourceSandboxId`. Changing it replaces the Sandbox.
   */
  image?: string;
  /**
   * Credentials for pulling a private {@link image} (username and `Redacted`
   * password or access token). Only valid when {@link image} is set. Changing
   * or removing credentials replaces the Sandbox.
   */
  registryCredentials?: RegistryCredentials;
  /**
   * Region to place the sandbox in (`us-west2`, `us-east4-eqdc4a`, …).
   * Changing it replaces the Sandbox.
   *
   * @default Railway's default region
   */
  region?: string;
  /**
   * Minutes of idle time before Railway auto-destroys the sandbox (`0`
   * disables idle teardown; `1` to `120` sets the idle timeout, subject to
   * workspace plan limits). Changing it replaces the Sandbox — there is no
   * update API.
   */
  idleTimeoutMinutes?: number;
  /**
   * Network access. `ISOLATED` has outbound internet only. `PRIVATE`
   * also joins the environment's private network. Changing it replaces
   * the Sandbox.
   *
   * @default "ISOLATED"
   */
  networkIsolation?: SandboxNetworkIsolation;
  /**
   * Public HTTPS routes, up to ten unique ports. Requires `networkIsolation:
   * "PRIVATE"`. Changing or removing routes replaces the sandbox.
   */
  publicDomains?: ReadonlyArray<SandboxDomain>;
  /**
   * VM allocation, bounded by the workspace plan. Omit for the plan default.
   * Changing or removing it replaces the sandbox.
   */
  resources?: SandboxResources;
  /**
   * Running sandbox whose disk to fork. The source must be in this environment;
   * the fork inherits its region, but not variables, routes or idle timeout.
   * Mutually exclusive with `template` and `image`. Changing it replaces the
   * sandbox.
   */
  sourceSandboxId?: string;
  /**
   * Template to boot from: build instructions, or a named checkpoint.
   * Mutually exclusive with `image` and `sourceSandboxId`. Changing it
   * replaces the Sandbox.
   */
  template?: SandboxTemplate;
  /**
   * Environment variables baked into the sandbox, available to every
   * command. Values may be plain strings, `Redacted.Redacted<string>` secrets,
   * or Railway variable references resolved at create time. Changing them
   * replaces the Sandbox.
   */
  variables?: Record<string, string | Redacted.Redacted<string>>;
}

export type Sandbox = Resource<
  "Railway.Sandbox",
  SandboxProps,
  {
    /** Railway sandbox id. */
    sandboxId: string;
    /** Environment the sandbox lives in. */
    environmentId: string;
    /** Parent Railway project id, if known. */
    projectId: string | undefined;
    /** Region the sandbox was placed in. */
    region: string;
    /** Observed status (`CREATING`, `RUNNING`, `FAILED`, …). */
    status: SandboxStatus;
    /** Container image the sandbox booted from, or `undefined` for the default image. */
    image: string | undefined;
    /** Why the sandbox failed, when `status` is `"FAILED"`. */
    failureReason: SandboxFailureReason | undefined;
    /** Idle timeout in minutes (`0` means idle teardown is disabled), or `undefined` when omitted. */
    idleTimeoutMinutes: number | undefined;
    /** Network isolation mode. */
    networkIsolation: SandboxNetworkIsolation;
    /** RFC3339 creation timestamp. */
    createdAt: string;
    /** Published HTTPS routes. Empty when no public domains were requested. */
    domains: {
      /** Domain prefix assigned by Railway. */
      prefix: string;
      /** HTTP server port. */
      port: number;
      /** Hostname served over HTTPS. */
      domain: string;
    }[];
  },
  never,
  Providers
>;

const resolveSandboxProps = (
  props: SandboxProps | Effect.Effect<SandboxProps, never, Providers>,
): Effect.Effect<SandboxProps, never, Providers> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const environment = Effect.isEffect(resolved.environment)
      ? yield* resolved.environment as Effect.Effect<SandboxEnvironment, never, Providers>
      : resolved.environment;
    return { ...resolved, environment };
  });

const SandboxResource = Resource<Sandbox>("Railway.Sandbox");

/**
 * A Railway.Sandbox is an ephemeral Linux VM in an environment. Create
 * it, {@link execSandbox} commands, snapshot with checkpoints, and
 * destroy it when the task is done. Sandboxes are available on every plan.
 *
 * Railway has no labels and sandboxes have no names. Identity is the
 * Railway sandbox id. There is no in-place update — changing
 * `environment`, `image`, `registryCredentials`, `region`,
 * `idleTimeoutMinutes`, `networkIsolation`, `template`, `variables`,
 * `publicDomains`, `resources`, or `sourceSandboxId` replaces the Sandbox.
 * Removing a previously configured option also replaces it.
 *
 * @see https://docs.railway.com/sandboxes
 * @see https://docs.railway.com/guides/code-execution-sandboxes
 *
 * ### Create a Sandbox
 * Pass a Project (or Environment). Alchemy waits until the sandbox is
 * `RUNNING` and ready to exec.
 *
 * **Example:** From a Project
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const box = yield* Railway.Sandbox("Box", {
 *   environment: site,
 * });
 * ```
 *
 * :::caution[Changing `environment`, `image`, or `region` replaces the Sandbox]
 * A new VM is created. The old sandbox is destroyed.
 * :::
 *
 * ### Custom container image
 * Boot directly from a public or private OCI image instead of Railway's
 * default sandbox image. Mutually exclusive with `template` and
 * `sourceSandboxId`.
 *
 * **Example:** Boot from a public image
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const box = yield* Railway.Sandbox("Alpine", {
 *   environment: site,
 *   image: "alpine:3.21",
 * });
 * ```
 *
 * **Example:** Boot from a private registry image
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const token = yield* Config.Redacted("GHCR_TOKEN");
 * const box = yield* Railway.Sandbox("PrivateApp", {
 *   environment: site,
 *   image: "ghcr.io/acme/sandbox:latest",
 *   registryCredentials: { username: "acme-bot", password: token },
 * });
 * ```
 *
 * ### Idle timeout
 * Railway auto-destroys a sandbox after it sits idle. Active exec sessions
 * and SSH foreground work defer teardown; background processes alone do not.
 * Hobby/Pro default is 30 minutes (max 120), with `0` disabling idle teardown.
 * Trial/Free default and max is 5 minutes. A sandbox with idle teardown disabled
 * remains billable until explicitly destroyed.
 *
 * **Example:** Short idle timeout
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const box = yield* Railway.Sandbox("Box", {
 *   environment: site,
 *   idleTimeoutMinutes: 5,
 * });
 * ```
 *
 * :::caution[Changing `idleTimeoutMinutes` replaces the Sandbox]
 * There is no sandbox update API.
 * :::
 *
 * ### Variables
 * Baked into the sandbox at create time. Available to every command.
 *
 * **Example:** Create-time env
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const box = yield* Railway.Sandbox("Box", {
 *   environment: site,
 *   variables: { NODE_ENV: "production" },
 * });
 * ```
 *
 * ### Template
 * Boot from a named checkpoint, or from build instructions.
 *
 * **Example:** Checkpoint
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const box = yield* Railway.Sandbox("Box", {
 *   environment: site,
 *   template: { name: "after-deps" },
 * });
 * ```
 *
 * **Example:** Build instructions
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const box = yield* Railway.Sandbox("Box", {
 *   environment: site,
 *   template: { instructions: ["apt-get update", "apt-get install -y ffmpeg"] },
 * });
 * ```
 * Alchemy builds the recipe first and waits up to 90 seconds. Railway caches
 * the build, so the next sandbox from the same instructions skips it. The
 * cache outlives the Sandbox and Railway offers no way to delete it.
 *
 * ### Publish HTTP ports
 * **Example:** Private-network sandbox with an HTTPS route
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const preview = yield* Railway.Sandbox("Preview", {
 *   environment: site,
 *   networkIsolation: "PRIVATE",
 *   publicDomains: [{ port: 3000 }],
 *   resources: { cpu: 1, memoryGB: 1 },
 * });
 * ```
 * Start the HTTP server on `0.0.0.0:3000`. Published hostnames are available
 * in `preview.domains`; creating a route does not start the server.
 *
 * ### Fork a sandbox
 * **Example:** Independent copy of a running sandbox's disk
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const box = yield* Railway.Sandbox("Box", { environment: site });
 * const fork = yield* Railway.Sandbox("Attempt", {
 *   environment: site,
 *   sourceSandboxId: box.sandboxId,
 *   idleTimeoutMinutes: 5,
 * });
 * ```
 * Files are copied, but running processes and memory are not. Keep the source
 * declared while replacing a fork. For a reusable named disk snapshot, use
 * `Railway.SandboxCheckpoint` and pass its `name` as `template.name`.
 *
 * ### Exec and runtime handles
 * Run a command after deploy with {@link execSandbox}, or connect from inside a
 * Service, Function, or Worker with {@link ConnectSandbox}, {@link CreateSandbox},
 * or {@link Exec}. All exec, streaming, stdin, and file operations run over
 * Railway's HTTPS Sandbox Gateway.
 *
 * **Example:** Echo
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const box = yield* Railway.Sandbox("Box", { environment: site });
 * const result = yield* Railway.execSandbox({
 *   sandboxId: box.sandboxId,
 *   environmentId: box.environmentId,
 *   command: "echo hello",
 * });
 * ```
 *
 * ### Railway Infrastructure as Code ownership <!-- api-prose -->
 * Alchemy claims the sandbox at `sandbox.<sandboxId>` under this stage's
 * named partial, `alchemy-<stack>-<stage>-<hash>`, as soon as Railway returns
 * its id. A sandbox has no name, so the claim is what marks it as Alchemy's
 * for `alchemy nuke`. Destroy releases the claim.
 *
 * ### Module-scope declarations
 * Resource-valued props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope Sandbox
 * ```typescript
 * // src/box.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Box = Railway.Sandbox("Box", {
 *   environment: Site,
 *   idleTimeoutMinutes: 10,
 * });
 * ```
 *
 * @resource
 * @product Sandbox
 */
export const Sandbox: typeof SandboxResource = Object.assign(
  (id: string, props: SandboxProps | Effect.Effect<SandboxProps, never, Providers>) =>
    SandboxResource(id, resolveSandboxProps(props)),
  SandboxResource,
);

export class SandboxEnvironmentRequired extends Data.TaggedError(
  "Railway.SandboxEnvironmentRequired",
)<{ message: string }> {}

export class SandboxCheckpointNotFound extends Data.TaggedError(
  "Railway.SandboxCheckpointNotFound",
)<{ environmentId: string; checkpointName: string }> {
  override get message(): string {
    return `Railway has no sandbox checkpoint named "${this.checkpointName}" in environment ${this.environmentId}.`;
  }
}

const toAttrs = (
  sandbox: CloudSandbox,
  fallback?: { projectId?: string },
): Sandbox["Attributes"] => ({
  sandboxId: sandbox.id,
  environmentId: sandbox.environmentId,
  projectId: fallback?.projectId,
  region: sandbox.region,
  status: sandbox.status,
  image: sandbox.image ?? undefined,
  failureReason: sandbox.failureReason ?? undefined,
  idleTimeoutMinutes: sandbox.idleTimeoutMinutes ?? undefined,
  networkIsolation: sandbox.networkIsolation,
  createdAt: sandbox.createdAt,
  domains: [...sandbox.domains],
});

const varsKey = (vars: Record<string, string | Redacted.Redacted<string>> | undefined) => {
  if (vars === undefined) return undefined;
  const entries = Object.entries(unwrapVariables(vars)).sort(([a], [b]) => a.localeCompare(b));
  return JSON.stringify(Object.fromEntries(entries));
};

const registryCredentialsKey = (credentials: RegistryCredentials | undefined) => {
  if (credentials === undefined) return undefined;
  return JSON.stringify({
    username: credentials.username,
    password: Redacted.value(credentials.password),
  });
};

const templateKey = (template: SandboxTemplate | undefined) => {
  if (template === undefined) return undefined;
  return JSON.stringify({
    region: template.region ?? null,
    instructions: template.instructions ?? null,
    name: template.name ?? null,
    variables: varsKey(template.variables) ?? null,
  });
};

const domainsKey = (domains: ReadonlyArray<SandboxDomain> | undefined) =>
  JSON.stringify(
    (domains ?? [])
      .map(({ port, prefix }) => ({ port, prefix: prefix ?? null }))
      .sort((a, b) => a.port - b.port),
  );

/**
 * Execute a command inside a running sandbox over Railway's HTTPS Sandbox
 * Gateway (`POST /api/v1/shell-sessions` + `/http/exec`). Does not fail on a
 * non-zero exit code — inspect `exitCode`.
 *
 * Accepts a shell command string or an argument vector (`readonly [string, ...string[]]`),
 * optional `cwd`, `env`, `stdin`, `maxOutputBytes`, `sessionName` (idempotency),
 * and `timeoutSec` (0 to 604800 seconds, where 0 disables the timeout). Commands
 * running longer than 60 seconds, or passing `stdin`, `background: true`, or
 * `timeoutSec > 55`, use Railway's native async `/http/exec` + `?wait=true`
 * long-poll loop and `/logs` endpoints, avoiding HTTP proxy cutoffs and the
 * 16 KB output cap.
 */
export const execSandbox = Effect.fn(function* (input: {
  sandboxId: string;
  environmentId: string;
  command: string | readonly [string, ...string[]];
  cwd?: string;
  env?: Readonly<Record<string, string>>;
  stdin?: string | Uint8Array;
  timeoutSec?: number;
  maxOutputBytes?: number;
  sessionName?: string;
  /**
   * Force async `/http/exec` (`wait: false`) + `?wait=true` loop + `/logs`
   * collection even for short commands.
   *
   * @default false
   */
  background?: boolean;
}) {
  yield* validateTimeoutSec(input.timeoutSec);
  return yield* runHttpExec(
    { sandboxId: input.sandboxId, environmentId: input.environmentId },
    {
      command: input.command,
      cwd: input.cwd,
      env: input.env,
      stdin: input.stdin,
      timeoutSec: input.timeoutSec,
      maxOutputBytes: input.maxOutputBytes,
      sessionName: input.sessionName,
      background: input.background,
    },
  );
});

/**
 * Extend a sandbox's idle timeout from the last interaction.
 */
export const heartbeatSandbox = Effect.fn(function* (input: {
  sandboxId: string;
  environmentId: string;
}) {
  return yield* sandboxHeartbeatQuery(input.environmentId, input.sandboxId);
});

/**
 * Capture a running sandbox's disk as a named checkpoint. Synchronous:
 * the checkpoint is ready when this returns. Reusing a name replaces
 * the previous checkpoint.
 */
export const createSandboxCheckpoint = Effect.fn(function* (input: {
  sandboxId: string;
  environmentId: string;
  name: string;
}) {
  return yield* sandboxCheckpointCreate({
    environmentId: input.environmentId,
    name: input.name,
    sandboxId: input.sandboxId,
  });
});

/**
 * List named sandbox checkpoints in an environment (newest first).
 */
export const listSandboxCheckpoints = Effect.fn(function* (input: { environmentId: string }) {
  return yield* sandboxCheckpoints(input.environmentId);
});

const findCheckpoint = (items: readonly CloudCheckpoint[], name: string) =>
  items.find((item) => item.key === name);

/**
 * Rename a sandbox checkpoint by its current name (`key`).
 */
export const renameSandboxCheckpoint = Effect.fn(function* (input: {
  environmentId: string;
  name: string;
  newName: string;
}) {
  const items = yield* sandboxCheckpoints(input.environmentId);
  const found = findCheckpoint(items, input.name);
  if (found === undefined) {
    return yield* new SandboxCheckpointNotFound({
      environmentId: input.environmentId,
      checkpointName: input.name,
    });
  }
  return yield* sandboxCheckpointRename({
    environmentId: input.environmentId,
    id: found.id,
    name: input.newName,
  });
});

/**
 * Delete a sandbox checkpoint by name (`key`). Idempotent if missing:
 * Railway answers a missing checkpoint with `false`, not an error.
 */
export const deleteSandboxCheckpoint = Effect.fn(function* (input: {
  environmentId: string;
  name: string;
}) {
  const items = yield* sandboxCheckpoints(input.environmentId);
  const found = findCheckpoint(items, input.name);
  if (found === undefined) return;
  yield* sandboxCheckpointDelete({ environmentId: input.environmentId, id: found.id });
});

export type ExecRequest = {
  command: string | readonly [string, ...string[]];
  cwd?: string;
  env?: Readonly<Record<string, string>>;
  stdin?: string | Uint8Array;
  timeoutSec?: number;
  maxOutputBytes?: number;
  sessionName?: string;
  background?: boolean;
};

export type ExecResult = Effect.Success<ReturnType<typeof execSandbox>>;

export interface ExecOptions {
  /**
   * Optional scoped Railway token bound into the host's environment under a
   * per-binding secret key so multiple sandbox bindings in different
   * environments never clobber each other or get shadowed by an ambient
   * `RAILWAY_TOKEN`.
   *
   * Alchemy never copies the deployer's workspace `RAILWAY_API_TOKEN` into
   * application containers automatically. Supply an explicit scoped token here,
   * or omit it to fall back to `RAILWAY_TOKEN` (or `RAILWAY_API_TOKEN`) on the
   * host Service.
   */
  readonly token?: Input<Redacted.Redacted<string>>;
  /**
   * Kind of {@link token}.
   * @default "project"
   */
  readonly tokenKind?: "project" | "workspace" | "account";
}

/**
 * A sandbox binding ran in a host whose environment lacks the Sandbox's ids,
 * as when the host was not deployed with the binding.
 */
export class ExecSandboxNotBound extends Data.TaggedError("Railway.ExecSandboxNotBound")<{
  sandbox: string;
  variables: ReadonlyArray<string>;
  binding?: string;
}> {
  override get message(): string {
    const binding = this.binding ?? "Railway.Exec";
    return `${binding} for sandbox "${this.sandbox}" found no ${this.variables.join(" or ")} in the host's environment. Deploy the host with the ${binding} binding.`;
  }
}

/**
 * A sandbox binding ran without a Railway token in its runtime environment.
 * Supply a scoped token via `RAILWAY_TOKEN` on the host or pass `{ token }` to
 * the binding.
 */
export class ExecTokenMissing extends Data.TaggedError("Railway.ExecTokenMissing")<{
  sandbox: string;
  binding?: string;
  cause?: unknown;
}> {
  override get message(): string {
    const binding = this.binding ?? "Railway.Exec";
    const base = `${binding} for "${this.sandbox}" found no Railway API token in the runtime environment. Set RAILWAY_TOKEN (recommended: a scoped project token) on the host, or pass { token } to ${binding}.`;
    const detail =
      typeof this.cause === "string"
        ? this.cause
        : this.cause instanceof Error
          ? this.cause.message
          : undefined;
    return detail !== undefined && detail.length > 0 ? `${base} ${detail}` : base;
  }
}

const runExec = (
  sandbox: string,
  keys: ReturnType<typeof sandboxEnvKeys>,
  resolveRailway: (
    onMissing: (cause?: string) => ExecTokenMissing,
    tokenKeys?: BindingTokenEnvKeys,
  ) => Effect.Effect<
    Effect.Success<ReturnType<Effect.Success<typeof makeRuntimeRailwayResolver>["resolve"]>>,
    ExecTokenMissing | Config.ConfigError
  >,
  sessionCache: SandboxSessionCache,
  request: ExecRequest,
) =>
  Effect.gen(function* () {
    const sandboxId = yield* readRuntimePlain(keys.sandboxId);
    const environmentId = yield* readRuntimePlain(keys.environmentId);
    if (sandboxId === undefined || environmentId === undefined) {
      return yield* new ExecSandboxNotBound({
        sandbox,
        variables: [keys.sandboxId, keys.environmentId],
      });
    }
    yield* validateTimeoutSec(request.timeoutSec);
    const services = yield* resolveRailway((cause) => new ExecTokenMissing({ sandbox, cause }), {
      token: keys.token,
      tokenKind: keys.tokenKind,
    });
    return yield* runHttpExec(
      { sandboxId, environmentId },
      {
        command: request.command,
        cwd: request.cwd,
        env: request.env,
        stdin: request.stdin,
        timeoutSec: request.timeoutSec,
        maxOutputBytes: request.maxOutputBytes,
        sessionName: request.sessionName,
        background: request.background,
      },
      sessionCache,
    ).pipe(Effect.provideContext(services));
  });

/**
 * Run commands in a {@link Sandbox} from inside a Railway Service, Function, or
 * foreign runtime host. Provide {@link ExecHttp}.
 *
 * The binding writes the Sandbox's ids onto the host. Railway issues no runtime
 * OIDC or workload identity tokens, so this binding requires an explicit scoped
 * token (kept `Redacted` as a secret) rather than federated identity. Alchemy
 * never copies the deployer's workspace `RAILWAY_API_TOKEN` into application
 * containers automatically; pass an explicit scoped token via `{ token }`
 * (bound under a per-binding secret key) or configure `RAILWAY_TOKEN` on the
 * host Service.
 *
 * ### Exec from a Service
 * **Example:** Run a command per request
 * ```typescript
 * const Site = Railway.Project("Site");
 * const Box = Railway.Sandbox("Box", { environment: Site });
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url },
 *   Effect.gen(function* () {
 *     const run = yield* Railway.Exec(Box, {
 *       token: Config.Redacted("RAILWAY_SANDBOX_TOKEN"),
 *     });
 *     return {
 *       fetch: Effect.gen(function* () {
 *         const result = yield* run({ command: "echo hello" });
 *         return yield* HttpServerResponse.json({ stdout: result.stdout });
 *       }).pipe(Effect.orDie),
 *     };
 *   }).pipe(Effect.provide(Railway.ExecHttp)),
 * ) {}
 * ```
 *
 * @binding
 * @product Sandbox
 */
export interface Exec extends Binding.Service<
  Exec,
  "Railway.Sandbox.Exec",
  (sandbox: Sandbox, options?: ExecOptions) => Effect.Effect<ExecClient>
> {}

export const Exec = Binding.Service<Exec>("Railway.Sandbox.Exec");

export interface ExecClient {
  (
    request: ExecRequest,
  ): Effect.Effect<ExecResult, Effect.Error<ReturnType<typeof runExec>>, RuntimeContext>;
}

/**
 * HTTP Sandbox Gateway implementation of {@link Exec}.
 *
 * @layer
 * @product Sandbox
 * @provides Railway.Sandbox.Exec
 */
export const ExecHttp = Layer.effect(
  Exec,
  Effect.gen(function* () {
    const runtime = yield* makeRuntimeRailwayResolver;

    return Effect.fn(function* (sandbox: Sandbox, options?: ExecOptions) {
      const keys = sandboxEnvKeys(sandbox);
      if (!globalThis.__ALCHEMY_RUNTIME__) {
        yield* bindSandboxHostEnv(
          {
            [keys.sandboxId]: sandbox.sandboxId,
            [keys.environmentId]: sandbox.environmentId,
          },
          { token: keys.token, tokenKind: keys.tokenKind },
          options,
        );
      }
      const client: ExecClient = (request) =>
        runExec(sandbox.LogicalId, keys, runtime.resolve, runtime.sessionCache, request);
      return client;
    });
  }),
);

export const SandboxProvider = () =>
  Provider.succeed(Sandbox, {
    stables: ["sandboxId", "environmentId", "createdAt", "region"],
    nuke: { dependsOn: ["Railway.Project", "Railway.Environment"] },

    diff: Effect.fn(function* ({ news, olds, output }) {
      if (news === undefined || output === undefined) return undefined;
      if (Output.isExpr(news) || !("environment" in news)) {
        return { action: "replace" as const };
      }
      const { environment, ...rest } = news;
      if (idPending(environment, "environmentId")) {
        return { action: "replace" as const };
      }
      const nextEnv = environmentIdOf(environment);
      const environmentChanged = nextEnv !== undefined && nextEnv !== output.environmentId;
      if (environmentChanged || !isResolved<Omit<SandboxProps, "environment">>(rest)) {
        return { action: "replace" as const };
      }
      const imageChanged =
        olds !== undefined
          ? rest.image !== olds.image
          : rest.image !== undefined && rest.image !== output.image;
      const registryCredentialsChanged =
        registryCredentialsKey(rest.registryCredentials) !==
        registryCredentialsKey(olds?.registryCredentials);
      const regionChanged =
        olds !== undefined
          ? rest.region !== olds.region
          : rest.region !== undefined && rest.region !== output.region;
      const idleChanged =
        olds !== undefined
          ? rest.idleTimeoutMinutes !== olds.idleTimeoutMinutes
          : rest.idleTimeoutMinutes !== undefined &&
            rest.idleTimeoutMinutes !== output.idleTimeoutMinutes;
      const isolationChanged =
        olds !== undefined
          ? rest.networkIsolation !== olds.networkIsolation
          : rest.networkIsolation !== undefined &&
            rest.networkIsolation !== output.networkIsolation;
      const templateChanged = templateKey(rest.template) !== templateKey(olds?.template);
      const variablesChanged = varsKey(rest.variables) !== varsKey(olds?.variables);
      const domainsChanged = domainsKey(rest.publicDomains) !== domainsKey(olds?.publicDomains);
      const resourcesChanged =
        rest.resources?.cpu !== olds?.resources?.cpu ||
        rest.resources?.memoryGB !== olds?.resources?.memoryGB;
      const sourceChanged = rest.sourceSandboxId !== olds?.sourceSandboxId;
      if (
        imageChanged ||
        registryCredentialsChanged ||
        regionChanged ||
        idleChanged ||
        isolationChanged ||
        templateChanged ||
        variablesChanged ||
        domainsChanged ||
        resourcesChanged ||
        sourceChanged
      ) {
        return { action: "replace" as const };
      }
      return { action: "noop" as const };
    }),

    read: Effect.fn(function* ({ olds, output }) {
      const environmentId =
        output?.environmentId ??
        (olds !== undefined ? environmentIdOf(olds.environment) : undefined);
      const sandboxId = output?.sandboxId;
      if (environmentId === undefined || sandboxId === undefined) {
        return undefined;
      }
      const found = yield* getSandboxById(environmentId, sandboxId);
      if (found === undefined) return undefined;
      return toAttrs(found, {
        projectId:
          output?.projectId ?? (olds !== undefined ? projectIdOf(olds.environment) : undefined),
      });
    }),

    list: () =>
      listInOwnedProjects(
        "sandbox",
        ({ project, environmentIds, owns }) =>
          Effect.forEach(environmentIds, (environmentId) =>
            environmentSandboxes(environmentId).pipe(
              Effect.map((sandboxes) =>
                sandboxes
                  .filter(
                    (sandbox) =>
                      !isSandboxGone(sandbox) &&
                      sandbox.status !== "DESTROYING" &&
                      owns("sandbox", { id: sandbox.id, name: "" }, environmentId),
                  )
                  .map((sandbox) => toAttrs(sandbox, { projectId: project.projectId })),
              ),
            ),
          ).pipe(Effect.map((nested) => nested.flat())),
        (row) => row.sandboxId,
      ),

    reconcile: Effect.fn(function* ({ fqn, news, olds, output }) {
      const props = news;
      const environmentId = environmentIdOf(props.environment) ?? output?.environmentId;
      if (environmentId === undefined) {
        return yield* new SandboxEnvironmentRequired({
          message:
            "Sandbox requires a Railway environment (pass a Project, Environment, or { environmentId })",
        });
      }
      yield* validateIdleTimeoutMinutes(props.idleTimeoutMinutes);
      const projectId = projectIdOf(props.environment) ?? output?.projectId;
      const owned = { kind: "sandbox", environmentId, name: "", creator: { fqn } } as const;
      const reconcile = { output, olds };

      let current: CloudSandbox | undefined =
        output?.sandboxId !== undefined && output.sandboxId.length > 0
          ? yield* getSandboxById(environmentId, output.sandboxId)
          : undefined;

      if (current === undefined) {
        // Nothing records the new id yet, so destroy a sandbox that is never claimed or ready,
        // and release `sandbox.<id>` only after destroy succeeds or confirms it is gone.
        current = yield* createAndWaitSandbox(environmentId, props, {
          onCreated: (created) => ownership.beforeCreate({ ...owned, id: created.id }, reconcile),
          onRollback: (created) => ownership.afterDelete({ ...owned, id: created.id }),
        });
        if (output?.sandboxId && output.sandboxId !== current.id) {
          yield* evictSandboxSession({ sandboxId: output.sandboxId, environmentId });
          yield* ownership.afterDelete({ ...owned, id: output.sandboxId });
        }
      } else {
        yield* ownership.beforeCreate({ ...owned, id: current.id }, reconcile);
        if (
          current.status !== "RUNNING" &&
          current.status !== "FAILED" &&
          current.status !== "DESTROYING"
        ) {
          current = yield* waitUntilSandboxRunning(environmentId, current.id);
        }
        if (current.status === "FAILED" || current.status === "DESTROYING") {
          return yield* new SandboxFailed({
            sandboxId: current.id,
            status: current.status,
            ...(current.failureReason != null ? { failureReason: current.failureReason } : {}),
          });
        }
      }

      return toAttrs(current, { projectId });
    }),

    delete: Effect.fn(function* ({ output, force }) {
      const sandboxId = output.sandboxId;
      const environmentId = output.environmentId;
      if (sandboxId.length === 0 || environmentId.length === 0) return;
      const owned = { kind: "sandbox", environmentId, name: "", id: sandboxId } as const;
      yield* ownership.beforeDelete(owned, { force });
      // A missing sandbox is answered with `null`, not an error.
      yield* sandboxDestroyQuery(environmentId, sandboxId);
      yield* evictSandboxSession({ sandboxId, environmentId });
      yield* waitUntilGone(environmentId, sandboxId);
      yield* ownership.afterDelete(owned, { force });
    }),
  });

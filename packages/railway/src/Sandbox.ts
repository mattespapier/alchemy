import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  Credentials,
  DEFAULT_API_BASE_URL,
  GraphQLLive,
  Railway,
  type Config as CredentialsConfig,
  type Sandbox as RailwaySandbox,
  type SandboxNetworkIsolation,
  type SandboxStatus,
  type SandboxCreateInput,
  type SandboxTemplateInput,
} from "@distilled.cloud/railway";
import * as Binding from "alchemy/Binding";
import { isResolved } from "alchemy/Diff";
import type { Input } from "alchemy/Input";
import * as Output from "alchemy/Output";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import {
  CurrentRuntimeContext,
  type RuntimeContext,
  sanitizeKey,
  unwrapRedactedMarker,
} from "alchemy/RuntimeContext";
import * as Cache from "effect/Cache";
import * as Config from "effect/Config";
import type * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Data from "effect/Data";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Exit from "effect/Exit";
import * as Hash from "effect/Hash";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import {
  BATCH_PAGE,
  collect,
  environmentIdOf,
  idPending,
  isOutcomeUnknown,
  projectIdOf,
  sandboxCheckpointCreate,
  sandboxCheckpointDelete,
  sandboxCheckpointRename,
  sandboxCheckpoints,
  waitUntilDeleted,
  type CloudCheckpoint,
} from "./GraphQL.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { isRailwayHost } from "./MountVolume.ts";
import { listInOwnedProjects } from "./Project.ts";
import type { Providers } from "./Providers.ts";
import { credentialDigestOf } from "./transient.ts";

const sandboxFields = <E>(sandbox: Query<RailwaySandbox, E>) => ({
  id: sandbox.id,
  environmentId: sandbox.environmentId,
  region: sandbox.region,
  status: sandbox.status,
  idleTimeoutMinutes: sandbox.idleTimeoutMinutes,
  networkIsolation: sandbox.networkIsolation,
  createdAt: sandbox.createdAt,
  domains: sandbox.domains.pipe(
    Query.map((domain) => ({ prefix: domain.prefix, port: domain.port, domain: domain.domain })),
  ),
});
type CloudSandbox = UnwrapPlan<ReturnType<typeof sandboxFields>>;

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
   * Region to place the sandbox in (`us-west2`, `us-east4-eqdc4a`, …).
   * Changing it replaces the Sandbox.
   *
   * @default Railway's default region
   */
  region?: string;
  /**
   * Minutes of idle time before Railway auto-destroys the sandbox.
   * Plan-dependent default and maximum. Changing it replaces the
   * Sandbox — there is no update API.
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
  publicDomains?: SandboxDomain[];
  /**
   * VM allocation, bounded by the workspace plan. Omit for the plan default.
   * Changing or removing it replaces the sandbox.
   */
  resources?: SandboxResources;
  /**
   * Running sandbox whose disk to fork. The source must be in this environment;
   * the fork inherits its region, but not variables, routes or idle timeout.
   * Mutually exclusive with `template`. Changing it replaces the sandbox.
   */
  sourceSandboxId?: string;
  /**
   * Template to boot from: build instructions, or a named checkpoint.
   * Changing it replaces the Sandbox.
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
    /** Idle timeout in minutes, or `undefined` when Railway omitted it. */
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
 * `environment`, `region`, `idleTimeoutMinutes`, `networkIsolation`,
 * `template`, `variables`, `publicDomains`, `resources`, or `sourceSandboxId`
 * replaces the Sandbox. Removing a previously configured option also replaces it.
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
 * :::caution[Changing `environment` or `region` replaces the Sandbox]
 * A new VM is created. The old sandbox is destroyed.
 * :::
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
 * ### Exec
 * Run a command after deploy with {@link execSandbox}, or from inside a
 * Service with the {@link Exec} binding.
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

export class SandboxNotCreated extends Data.TaggedError("Railway.SandboxNotCreated")<{
  environmentId: string;
}> {
  override get message(): string {
    return `Railway did not return a sandbox in environment ${this.environmentId} after creating it.`;
  }
}

export class SandboxEnvironmentRequired extends Data.TaggedError(
  "Railway.SandboxEnvironmentRequired",
)<{ message: string }> {}

export class SandboxFailed extends Data.TaggedError("Railway.SandboxFailed")<{
  sandboxId: string;
  status: string;
}> {
  override get message(): string {
    return `Railway sandbox ${this.sandboxId} failed with status ${this.status}.`;
  }
}

/**
 * Railway ended an {@link execSandbox} request before the command reported back.
 * Railway's proxy answers an exec still running after about 120 seconds (HTTP
 * 504, or earlier with 502/503), and the command keeps running, so its result
 * is lost. Use `execSandbox({ background: true })` for a longer command.
 */
export class SandboxExecOutcomeUnknown extends Data.TaggedError(
  "Railway.SandboxExecOutcomeUnknown",
)<{
  sandboxId: string;
  environmentId: string;
  /** The HTTP status Railway answered with, or undefined when no answer came. */
  status: number | undefined;
}> {
  override get message(): string {
    return `Railway ended the exec request on sandbox ${this.sandboxId} before the command finished (${this.status === undefined ? "no answer" : `HTTP ${this.status}`}). Railway cuts a sandbox exec request after about 120 seconds (HTTP 504, or earlier with 502/503); the command may still be running in the sandbox, and its exit code and output are lost. Pass background: true to run a longer command.`;
  }
}

export class SandboxCheckpointNotFound extends Data.TaggedError(
  "Railway.SandboxCheckpointNotFound",
)<{ environmentId: string; checkpointName: string }> {
  override get message(): string {
    return `Railway has no sandbox checkpoint named "${this.checkpointName}" in environment ${this.environmentId}.`;
  }
}

export class SandboxTemplateBuildFailed extends Data.TaggedError(
  "Railway.SandboxTemplateBuildFailed",
)<{ environmentId: string; templateId: string }> {
  override get message(): string {
    return `Railway failed to build sandbox template ${this.templateId} in environment ${this.environmentId}.`;
  }
}

const isGone = (sandbox: CloudSandbox | undefined) =>
  sandbox === undefined || sandbox.status === "DESTROYED";

const toAttrs = (
  sandbox: CloudSandbox,
  fallback?: { projectId?: string },
): Sandbox["Attributes"] => ({
  sandboxId: sandbox.id,
  environmentId: sandbox.environmentId,
  projectId: fallback?.projectId,
  region: sandbox.region,
  status: sandbox.status,
  idleTimeoutMinutes: sandbox.idleTimeoutMinutes ?? undefined,
  networkIsolation: sandbox.networkIsolation,
  createdAt: sandbox.createdAt,
  domains: [...sandbox.domains],
});

const unwrapVariables = (
  vars: Record<string, string | Redacted.Redacted<string>>,
): Record<string, string> =>
  Object.fromEntries(
    Object.entries(vars).map(([key, value]) => [
      key,
      Redacted.isRedacted(value) ? Redacted.value(value) : value,
    ]),
  );

const toTemplateInput = (template: SandboxTemplate): SandboxTemplateInput => ({
  ...(template.region !== undefined ? { region: template.region } : {}),
  ...(template.instructions !== undefined ? { instructions: [...template.instructions] } : {}),
  ...(template.name !== undefined ? { name: template.name } : {}),
  ...(template.variables !== undefined
    ? { variables: Redacted.make(unwrapVariables(template.variables)) }
    : {}),
});

const varsKey = (vars: Record<string, string | Redacted.Redacted<string>> | undefined) => {
  if (vars === undefined) return undefined;
  const entries = Object.entries(unwrapVariables(vars)).sort(([a], [b]) => a.localeCompare(b));
  return JSON.stringify(Object.fromEntries(entries));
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

const domainsKey = (domains: SandboxDomain[] | undefined) =>
  JSON.stringify(
    (domains ?? [])
      .map(({ port, prefix }) => ({ port, prefix: prefix ?? null }))
      .sort((a, b) => a.port - b.port),
  );

const environmentSandboxes = (environmentId: string) =>
  collect(Railway.sandboxes({ environmentId, first: BATCH_PAGE }).pipe(Query.map(sandboxFields)));

const readSandbox = Query.fn((environmentId: string, id: string) =>
  Railway.sandbox({ environmentId, id }).pipe(Query.map(sandboxFields)),
);

/** Railway answers a missing sandbox with `null`, not an error. */
const getById = (environmentId: string, sandboxId: string) =>
  readSandbox(environmentId, sandboxId).pipe(
    Effect.map((sandbox) => (sandbox == null || isGone(sandbox) ? undefined : sandbox)),
  );

const waitUntilRunning = (environmentId: string, sandboxId: string) =>
  getById(environmentId, sandboxId).pipe(
    Effect.repeat({
      until: (sandbox) =>
        sandbox !== undefined && (sandbox.status === "RUNNING" || sandbox.status === "FAILED"),
      times: 10,
      schedule: Schedule.spaced("6 seconds"),
    }),
    Effect.flatMap((sandbox) => {
      if (sandbox === undefined) {
        return Effect.fail(new SandboxFailed({ sandboxId, status: "missing" }));
      }
      if (sandbox.status !== "RUNNING") {
        return Effect.fail(new SandboxFailed({ sandboxId, status: sandbox.status }));
      }
      return Effect.succeed(sandbox);
    }),
  );

const waitUntilGone = (environmentId: string, sandboxId: string) =>
  waitUntilDeleted(
    "Sandbox",
    sandboxId,
    getById(environmentId, sandboxId).pipe(Effect.map((sandbox) => sandbox === undefined)),
    10,
  );

const sandboxExec = Query.fn(
  (input: { command: string; environmentId: string; id: string; timeoutSec?: number }) => {
    const result = Railway.sandboxExec(input);
    return {
      exitCode: result.exitCode,
      stderr: result.stderr,
      stdout: result.stdout,
      timedOut: result.timedOut,
      truncated: result.truncated,
    };
  },
);

const sandboxTemplateBuild = Query.fn((environmentId: string, input: SandboxTemplateInput) => {
  const build = Railway.sandboxTemplateBuildMutation({ environmentId, input });
  return { id: build.id, status: build.status };
});

const sandboxTemplateBuildStatus = Query.fn((environmentId: string, id: string) => {
  const build = Railway.sandboxTemplateBuild({ environmentId, id });
  return { id: build.id, status: build.status };
});

/**
 * Railway keys a recipe build by its content, so a recipe already built is READY
 * at once.
 */
const buildTemplate = (environmentId: string, input: SandboxTemplateInput) =>
  Effect.gen(function* () {
    const started = yield* sandboxTemplateBuild(environmentId, input);
    if (started.status === "READY") return started.id;
    if (started.status === "FAILED") {
      return yield* new SandboxTemplateBuildFailed({ environmentId, templateId: started.id });
    }
    yield* sandboxTemplateBuildStatus(environmentId, started.id).pipe(
      Effect.repeat({
        until: (build) => build.status === "READY" || build.status === "FAILED",
        times: 30,
        schedule: Schedule.spaced("3 seconds"),
      }),
      Effect.filterOrFail(
        (build) => build.status === "READY",
        () => new SandboxTemplateBuildFailed({ environmentId, templateId: started.id }),
      ),
    );
    return started.id;
  });

const sandboxHeartbeat = Query.fn((environmentId: string, id: string) =>
  Railway.sandboxHeartbeat({ environmentId, id }).pipe(Query.map(sandboxFields)),
);

const sandboxCreate = Query.fn((input: SandboxCreateInput) =>
  sandboxFields(Railway.sandboxCreate({ input })),
);

const sandboxDestroy = Query.fn((environmentId: string, id: string) =>
  Railway.sandboxDestroy({ environmentId, id }).pipe(Query.map(sandboxFields)),
);

const EXEC_STREAM_LIMIT = 16_000;

const EXEC_DEFAULT_TIMEOUT_SEC = 120;

const EXEC_MAX_TIMEOUT_SEC = 600;

const EXEC_POLL_INTERVAL_SEC = 2;

const shellQuote = (value: string) => `'${value.replaceAll("'", `'\\''`)}'`;

const execRequest = (input: {
  sandboxId: string;
  environmentId: string;
  command: string;
  timeoutSec?: number;
}) =>
  sandboxExec({
    command: input.command,
    environmentId: input.environmentId,
    id: input.sandboxId,
    ...(input.timeoutSec !== undefined ? { timeoutSec: input.timeoutSec } : {}),
  }).pipe(
    Effect.retry({
      while: (error) => error._tag === "RailwayRequestProcessingError",
      schedule: Schedule.spaced("2 seconds"),
      times: 2,
    }),
    Effect.catchIf(isOutcomeUnknown, (error) =>
      Effect.fail(
        new SandboxExecOutcomeUnknown({
          sandboxId: input.sandboxId,
          environmentId: input.environmentId,
          status: error.status,
        }),
      ),
    ),
  );

/**
 * Railway can cut a short exec while the background command keeps the sandbox
 * busy, so it is sent again a few times.
 */
const shortExec = (ids: { sandboxId: string; environmentId: string }, command: string) =>
  execRequest({ ...ids, command, timeoutSec: 20 }).pipe(
    Effect.retry({
      while: (error) => error._tag === "Railway.SandboxExecOutcomeUnknown",
      schedule: Schedule.spaced("3 seconds"),
      times: 5,
    }),
  );

const execInBackground = Effect.fn(function* (input: {
  sandboxId: string;
  environmentId: string;
  command: string;
  timeoutSec: number;
}) {
  const ids = { sandboxId: input.sandboxId, environmentId: input.environmentId };
  const random = yield* SecureRandom.SecureRandom;
  const token = yield* random.uuidV4();
  const dir = shellQuote(`/tmp/alchemy-exec-${token}`);
  // The runner writes the exit code last, through a rename, so a code file means
  // the output files are complete.
  const runner = [
    'if command -v bash >/dev/null 2>&1; then bash "$1/cmd"; else sh "$1/cmd"; fi',
    '>"$1/out" 2>"$1/err" </dev/null',
    '; echo $? >"$1/code.tmp"; mv "$1/code.tmp" "$1/code"',
  ].join(" ");
  const started = yield* execRequest({
    ...ids,
    timeoutSec: 20,
    command: [
      `d=${dir}`,
      'mkdir -p "$d"',
      `printf '%s' ${shellQuote(input.command)} >"$d/cmd"`,
      `printf '%s\\n' ${shellQuote(runner)} >"$d/run"`,
      'if command -v setsid >/dev/null 2>&1; then setsid sh "$d/run" "$d" >/dev/null 2>&1 </dev/null & else nohup sh "$d/run" "$d" >/dev/null 2>&1 </dev/null & fi',
      'echo $! >"$d/pid"',
    ].join("; "),
  });
  if (started.exitCode !== 0) return started;

  const poll = shortExec(
    ids,
    `d=${dir}; if [ -f "$d/code" ]; then printf 'done %s %s %s' "$(cat "$d/code")" "$(wc -c <"$d/out")" "$(wc -c <"$d/err")"; else printf running; fi`,
  ).pipe(Effect.map((result) => result.stdout.trim().split(/\s+/)));
  const state = yield* poll.pipe(
    Effect.repeat({
      schedule: Schedule.spaced(`${EXEC_POLL_INTERVAL_SEC} seconds`),
      until: (words) => words[0] === "done",
      times: Math.ceil(input.timeoutSec / EXEC_POLL_INTERVAL_SEC),
    }),
  );
  const done = state[0] === "done";
  if (!done) {
    yield* shortExec(
      ids,
      `d=${dir}; p=$(cat "$d/pid"); kill -TERM -"$p" 2>/dev/null || kill -TERM "$p" 2>/dev/null; true`,
    );
  }
  const sizes = done
    ? [Number(state[2]), Number(state[3])]
    : yield* shortExec(
        ids,
        `d=${dir}; printf '%s %s' "$(wc -c <"$d/out")" "$(wc -c <"$d/err")"`,
      ).pipe(Effect.map((result) => result.stdout.trim().split(/\s+/).map(Number)));
  const stdout = yield* shortExec(ids, `head -c ${EXEC_STREAM_LIMIT} ${dir}/out`);
  const stderr = yield* shortExec(ids, `head -c ${EXEC_STREAM_LIMIT} ${dir}/err`);
  yield* shortExec(ids, `rm -rf ${dir}`);
  return {
    exitCode: done ? Number(state[1]) : -1,
    stdout: stdout.stdout,
    stderr: stderr.stdout,
    timedOut: !done,
    truncated: sizes.some((size) => size > EXEC_STREAM_LIMIT),
  };
});

/** `background: true` with a `timeoutSec` above Railway's 600-second limit. */
export class SandboxExecTimeoutInvalid extends Data.TaggedError(
  "Railway.SandboxExecTimeoutInvalid",
)<{ timeoutSec: number }> {
  override get message(): string {
    return `execSandbox timeoutSec must be a whole number from 1 to ${EXEC_MAX_TIMEOUT_SEC}, got ${this.timeoutSec}.`;
  }
}

/**
 * Execute a command inside a running sandbox. Does not fail on a
 * non-zero exit code — inspect `exitCode`.
 *
 * Railway cuts stdout and stderr at 16,000 bytes each (`truncated`) and enforces
 * `timeoutSec`: 2 minutes by default, 10 at most. A timed-out command reports
 * `timedOut: true` and `exitCode: -1`.
 *
 * Railway's proxy can end the request after about 120 seconds (HTTP 504, or
 * earlier with 502/503), whatever `timeoutSec` says. A command still running
 * then fails with {@link SandboxExecOutcomeUnknown} and keeps running in the
 * sandbox.
 *
 * For a longer command pass `background: true`. The command then runs detached
 * and is polled every 2 seconds, with the same result shape and limits. Each
 * poll counts as activity for the idle timeout.
 */
export const execSandbox = Effect.fn(function* (input: {
  sandboxId: string;
  environmentId: string;
  command: string;
  timeoutSec?: number;
  /**
   * Run the command detached and poll for its result, past the HTTP proxy
   * cutoff of about 120 seconds (HTTP 504, or earlier with 502/503) on one
   * exec request.
   *
   * @default false
   */
  background?: boolean;
}) {
  if (input.background !== true) return yield* execRequest(input);
  const timeoutSec = input.timeoutSec ?? EXEC_DEFAULT_TIMEOUT_SEC;
  if (!Number.isInteger(timeoutSec) || timeoutSec < 1 || timeoutSec > EXEC_MAX_TIMEOUT_SEC) {
    return yield* new SandboxExecTimeoutInvalid({ timeoutSec });
  }
  return yield* execInBackground({
    sandboxId: input.sandboxId,
    environmentId: input.environmentId,
    command: input.command,
    timeoutSec,
  });
});

/**
 * Extend a sandbox's idle timeout from the last interaction.
 */
export const heartbeatSandbox = Effect.fn(function* (input: {
  sandboxId: string;
  environmentId: string;
}) {
  return yield* sandboxHeartbeat(input.environmentId, input.sandboxId);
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

export type ExecRequest = { command: string; timeoutSec?: number; background?: boolean };

export type ExecResult = Effect.Success<ReturnType<typeof execSandbox>>;

export interface ExecOptions {
  /**
   * Optional scoped Railway token bound into the host's environment as
   * `RAILWAY_TOKEN` (when `tokenKind` is `"project"`, the default) or
   * `RAILWAY_API_TOKEN` (when `tokenKind` is `"workspace"` or `"account"`).
   *
   * Alchemy never copies the deployer's workspace `RAILWAY_API_TOKEN` into
   * application containers automatically. Supply an explicit scoped token here,
   * or configure `RAILWAY_TOKEN` on the host Service via `env` or
   * {@link Variable}.
   */
  readonly token?: Input<Redacted.Redacted<string>>;
  /**
   * Kind of {@link token}.
   * @default "project"
   */
  readonly tokenKind?: "project" | "workspace" | "account";
}

/**
 * The host env keys that carry one Sandbox's id and environment id, one pair per
 * bound Sandbox.
 */
const sandboxEnvKeys = (sandbox: Pick<Sandbox, "LogicalId">) => {
  const key = sanitizeKey(sandbox.LogicalId).toUpperCase();
  return {
    sandboxId: `RAILWAY_SANDBOX_${key}_ID`,
    environmentId: `RAILWAY_SANDBOX_${key}_ENVIRONMENT_ID`,
  };
};

/**
 * An {@link Exec} client ran in a Service whose variables lack the Sandbox's ids,
 * as when the Service was not deployed with the binding.
 */
export class ExecSandboxNotBound extends Data.TaggedError("Railway.ExecSandboxNotBound")<{
  sandbox: string;
  variables: ReadonlyArray<string>;
}> {
  override get message(): string {
    return `Railway.Exec for sandbox "${this.sandbox}" found no ${this.variables.join(" or ")} in the service's variables. Deploy the Service with the Exec binding.`;
  }
}

/**
 * An {@link Exec} client ran without a Railway token in its runtime environment.
 * Supply a scoped token via `RAILWAY_TOKEN` on the host Service or pass
 * `{ token }` to `Railway.Exec(sandbox, { token })`.
 */
export class ExecTokenMissing extends Data.TaggedError("Railway.ExecTokenMissing")<{
  sandbox: string;
  cause?: unknown;
}> {
  override get message(): string {
    const base = `Railway.Exec for sandbox "${this.sandbox}" found no Railway API token in the runtime environment. Set RAILWAY_TOKEN (recommended: a scoped project token) on the host Service, or pass { token } to Railway.Exec(sandbox, { token }).`;
    const detail =
      typeof this.cause === "string"
        ? this.cause
        : this.cause instanceof Error
          ? this.cause.message
          : undefined;
    return detail !== undefined && detail.length > 0 ? `${base} ${detail}` : base;
  }
}

const asPlainEnv = (value: unknown): string | undefined => {
  if (typeof value === "string" && value.length > 0) return value;
  if (Redacted.isRedacted(value)) return value.pipe(Redacted.value, asPlainEnv);
  return undefined;
};

const asSecretEnv = (value: unknown): Redacted.Redacted<string> | undefined => {
  if (Redacted.isRedacted(value)) {
    const inner = Redacted.value(value);
    if (typeof inner !== "string") return undefined;
    const trimmed = inner.trim();
    return trimmed.length > 0
      ? trimmed === inner
        ? (value as Redacted.Redacted<string>)
        : Redacted.make(trimmed)
      : undefined;
  }
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? Redacted.make(trimmed) : undefined;
};

const readRuntimePlain = (key: string): Effect.Effect<string | undefined, Config.ConfigError> =>
  Effect.gen(function* () {
    const runtime = yield* CurrentRuntimeContext;
    if (runtime !== undefined) {
      const rawRuntime = yield* runtime.get<unknown>(key);
      const fromRuntime = asPlainEnv(rawRuntime);
      if (fromRuntime !== undefined) return fromRuntime;
    }
    return asPlainEnv(
      yield* Config.String(key).pipe(Config.map(unwrapRedactedMarker), Config.withDefault("")),
    );
  });

const readRuntimeSecret = (
  key: string,
): Effect.Effect<Redacted.Redacted<string> | undefined, Config.ConfigError> =>
  Effect.gen(function* () {
    const runtime = yield* CurrentRuntimeContext;
    if (runtime !== undefined) {
      const rawRuntime = yield* runtime.get<unknown>(key);
      const fromRuntime = asSecretEnv(rawRuntime);
      if (fromRuntime !== undefined) return fromRuntime;
    }
    return asSecretEnv(
      yield* Config.String(key).pipe(Config.map(unwrapRedactedMarker), Config.withDefault("")),
    );
  });

const resolveExecCredentials = (
  sandbox: string,
): Effect.Effect<CredentialsConfig, ExecTokenMissing | Config.ConfigError> =>
  Effect.gen(function* () {
    const apiBaseUrl = (yield* readRuntimePlain("RAILWAY_API_URL")) ?? DEFAULT_API_BASE_URL;
    const projectToken = yield* readRuntimeSecret("RAILWAY_TOKEN");
    if (projectToken !== undefined) {
      return { token: projectToken, tokenKind: "project", apiBaseUrl } satisfies CredentialsConfig;
    }
    const movedProjectToken = yield* readRuntimeSecret("RAILWAY_PROJECT_TOKEN");
    if (movedProjectToken !== undefined) {
      return yield* new ExecTokenMissing({
        sandbox,
        cause: "RAILWAY_PROJECT_TOKEN is no longer read; put the project token in RAILWAY_TOKEN.",
      });
    }
    const apiToken = yield* readRuntimeSecret("RAILWAY_API_TOKEN");
    if (apiToken !== undefined) {
      return { token: apiToken, tokenKind: "account", apiBaseUrl } satisfies CredentialsConfig;
    }
    return yield* new ExecTokenMissing({ sandbox });
  });

const makeServiceRailwayLayer = (resolved: CredentialsConfig) =>
  Layer.mergeAll(GraphQLLive, FetchHttpClient.layer, SecureRandom.layerWebCrypto).pipe(
    Layer.provideMerge(Layer.succeed(Credentials, Effect.succeed(resolved))),
  );

type ServiceRailwayContext = Context.Context<
  Layer.Success<ReturnType<typeof makeServiceRailwayLayer>>
>;

type ServiceRailwayResolver = (
  sandbox: string,
) => Effect.Effect<ServiceRailwayContext, ExecTokenMissing | Config.ConfigError>;

const runExec = (
  sandbox: string,
  keys: ReturnType<typeof sandboxEnvKeys>,
  resolveRailway: ServiceRailwayResolver,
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
    const services = yield* resolveRailway(sandbox);
    return yield* execSandbox({
      sandboxId,
      environmentId,
      command: request.command,
      ...(request.timeoutSec !== undefined ? { timeoutSec: request.timeoutSec } : {}),
      ...(request.background !== undefined ? { background: request.background } : {}),
    }).pipe(Effect.provideContext(services));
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
 * (written as `RAILWAY_TOKEN` by default) or configure `RAILWAY_TOKEN` on the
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
 *       }),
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

class ExecCredentialsKey implements Equal.Equal {
  constructor(
    readonly digest: string,
    readonly resolved: CredentialsConfig,
  ) {}

  [Equal.symbol](that: Equal.Equal): boolean {
    return that instanceof ExecCredentialsKey && this.digest === that.digest;
  }

  [Hash.symbol](): number {
    return Hash.string(this.digest);
  }
}

/**
 * HTTP / GraphQL implementation of {@link Exec}.
 *
 * @layer
 * @product Sandbox
 * @provides Railway.Sandbox.Exec
 */
export const ExecHttp = Layer.effect(
  Exec,
  Effect.gen(function* () {
    const scope = yield* Effect.scope;
    const contextCache = yield* Cache.makeWith(
      (entry: ExecCredentialsKey) =>
        Layer.buildWithScope(makeServiceRailwayLayer(entry.resolved), scope),
      {
        capacity: 8,
        timeToLive: (exit) => (Exit.isSuccess(exit) ? Duration.infinity : Duration.zero),
      },
    );
    const resolveRailway: ServiceRailwayResolver = Effect.fn(function* (sandbox: string) {
      const resolved = yield* resolveExecCredentials(sandbox);
      const digest = yield* credentialDigestOf(resolved);
      return yield* Cache.get(contextCache, new ExecCredentialsKey(digest, resolved));
    });

    return Effect.fn(function* (sandbox: Sandbox, options?: ExecOptions) {
      const keys = sandboxEnvKeys(sandbox);
      if (!globalThis.__ALCHEMY_RUNTIME__) {
        const tokenEnvKey =
          options?.tokenKind === "account" || options?.tokenKind === "workspace"
            ? "RAILWAY_API_TOKEN"
            : "RAILWAY_TOKEN";
        const host = yield* Binding.Host;
        const boundToken: unknown = options?.token;
        if (isRailwayHost(host)) {
          const isBareEffect = (value: unknown): boolean =>
            !Output.isExpr(value) && !Config.isConfig(value) && Effect.isEffect(value);
          yield* host.bind`${sandbox}`({
            env: {
              [keys.sandboxId]: sandbox.sandboxId,
              [keys.environmentId]: sandbox.environmentId,
              ...(boundToken !== undefined
                ? {
                    [tokenEnvKey]: isBareEffect(boundToken)
                      ? Output.asOutput(boundToken)
                      : boundToken,
                  }
                : {}),
            },
          });
        } else {
          const runtime = yield* CurrentRuntimeContext;
          if (runtime !== undefined) {
            const setField = (key: string, value: unknown) =>
              value !== undefined ? runtime.set(key, Output.asOutput(value)) : Effect.void;
            yield* setField(keys.sandboxId, sandbox.sandboxId);
            yield* setField(keys.environmentId, sandbox.environmentId);
            if (boundToken !== undefined) {
              yield* setField(tokenEnvKey, boundToken);
            }
          }
        }
      }
      const client: ExecClient = (request) =>
        runExec(sandbox.LogicalId, keys, resolveRailway, request);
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
      const found = yield* getById(environmentId, sandboxId);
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
                      !isGone(sandbox) &&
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
      const projectId = projectIdOf(props.environment) ?? output?.projectId;
      const owned = { kind: "sandbox", environmentId, name: "", creator: { fqn } } as const;
      const reconcile = { output, olds };

      let current: CloudSandbox | undefined =
        output?.sandboxId !== undefined && output.sandboxId.length > 0
          ? yield* getById(environmentId, output.sandboxId)
          : undefined;

      if (current === undefined) {
        if (props.template?.instructions !== undefined && props.template.instructions.length > 0) {
          const template = toTemplateInput(props.template);
          const region = props.template.region ?? props.region;
          yield* buildTemplate(environmentId, {
            ...template,
            ...(region !== undefined ? { region } : {}),
          });
        }
        const created = yield* sandboxCreate({
          environmentId,
          ...(props.idleTimeoutMinutes !== undefined
            ? { idleTimeoutMinutes: props.idleTimeoutMinutes }
            : {}),
          ...(props.networkIsolation !== undefined
            ? { networkIsolation: props.networkIsolation }
            : {}),
          ...(props.region !== undefined ? { region: props.region } : {}),
          ...(props.publicDomains !== undefined ? { publicDomains: props.publicDomains } : {}),
          ...(props.resources !== undefined ? { resources: props.resources } : {}),
          ...(props.sourceSandboxId !== undefined
            ? { sourceSandboxId: props.sourceSandboxId }
            : {}),
          ...(props.template !== undefined ? { template: toTemplateInput(props.template) } : {}),
          ...(props.variables !== undefined
            ? { variables: Redacted.make(unwrapVariables(props.variables)) }
            : {}),
        });
        if (isGone(created)) {
          return yield* new SandboxNotCreated({ environmentId });
        }
        const made = { ...owned, id: created.id };
        // Nothing records the new id yet, so destroy a sandbox that is never claimed or ready,
        // and release `sandbox.<id>` only after destroy succeeds or confirms it is gone.
        current = yield* Effect.gen(function* () {
          yield* ownership.beforeCreate(made, reconcile);
          return created.status === "RUNNING"
            ? created
            : yield* waitUntilRunning(environmentId, created.id);
        }).pipe(
          Effect.onExit((exit) =>
            Exit.isSuccess(exit)
              ? Effect.void
              : Effect.uninterruptible(
                  sandboxDestroy(environmentId, created.id).pipe(
                    Effect.andThen(ownership.afterDelete(made)),
                    Effect.catchCause((cause) =>
                      Effect.logWarning(
                        `Failed to roll back orphan Railway sandbox ${created.id}`,
                        cause,
                      ),
                    ),
                  ),
                ),
          ),
        );
        if (output?.sandboxId && output.sandboxId !== current.id) {
          yield* ownership.afterDelete({ ...owned, id: output.sandboxId });
        }
      } else {
        yield* ownership.beforeCreate({ ...owned, id: current.id }, reconcile);
        if (current.status !== "RUNNING" && current.status !== "FAILED") {
          current = yield* waitUntilRunning(environmentId, current.id);
        }
        if (current.status === "FAILED") {
          return yield* new SandboxFailed({ sandboxId: current.id, status: current.status });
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
      yield* sandboxDestroy(environmentId, sandboxId);
      yield* waitUntilGone(environmentId, sandboxId);
      yield* ownership.afterDelete(owned, { force });
    }),
  });

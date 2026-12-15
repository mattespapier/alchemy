import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  Railway,
  type EnvironmentConfig,
  type ServiceInstance as RailwayServiceInstance,
  type ServiceInstanceUpdateInput,
} from "@distilled.cloud/railway";
import { Unowned, Unresolved } from "alchemy/AdoptPolicy";
import { AlchemyContext } from "alchemy/AlchemyContext";
import * as Bundle from "alchemy/Bundle/Bundle";
import {
  cleanupBundleTempDir,
  createTempBundleDir,
  resolveMainPath,
} from "alchemy/Bundle/TempRoot";
import { isResolved, stripEffects } from "alchemy/Diff";
import type { InputProps } from "alchemy/Input";
import { Platform, type Main, type MainRpc, type PlatformProps } from "alchemy/Platform";
import * as Provider from "alchemy/Provider";
import type { Resource } from "alchemy/Resource";
import type { ServerHost } from "alchemy/Runtime/ServerHost";
import { Stack } from "alchemy/Stack";
import { bytesToBase64 } from "alchemy/Util/base64";
import { initialCwd } from "alchemy/Util/Node";
import { sha256 } from "alchemy/Util/sha256";
import { tarGzipDirectory } from "alchemy/Util/tarGzip";
import * as Data from "effect/Data";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Redacted from "effect/Redacted";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import type * as Types from "effect/Types";
import {
  deleteServiceInEnvironment,
  fetchDeployLogs,
  isNoResponse,
  isOutcomeUnknown,
  placementChanged,
  keepRecordedDeployment,
  environmentIdOf,
  projectIdOf,
  serviceInstancesIn,
} from "./GraphQL.ts";
import {
  collectBindingState,
  createRailwayFunctionSupport,
  createRailwayFunctionRuntimeContext,
  DEFAULT_PORT,
  FUNCTION_UPLOAD_MODULE_PATH,
  plainEnvValue,
  toEnvRecord,
  toEnvVariables,
  type HostedProgramProps,
  type RailwayBuildOptions,
  type RailwayHostRuntimeContext,
} from "./hosted.ts";
import { watchDeployment } from "./internal/deploymentWait.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { resolveRacedCreate } from "./internal/racedCreate.ts";
import {
  addServiceInstance,
  deployAwaitingApproval,
  deployFailed,
  deployReady,
  resolveName,
  sameImage,
  syncEnv,
  syncMounts,
  managedTracingEnv,
  tracingSwitches,
} from "./internal/serviceInstance.ts";
import {
  type CloudService,
  getById,
  isGoneService,
  listLiveProjectServices,
  serviceCreate,
  serviceInstanceDeploy,
  serviceInstanceGone,
  serviceUpdate,
} from "./internal/serviceQueries.ts";
import { matchesAlchemyPhysicalName } from "./Metadata.ts";
import { assertHostDisk, assertSingleReplica, type ServiceBinding } from "./MountVolume.ts";
import { observePrivateHost } from "./PrivateNetwork.ts";
import { listInOwnedProjects, type Project, type ProjectRef } from "./Project.ts";
import type { Providers } from "./Providers.ts";
import { mintRpcToken, RPC_TOKEN_ENV } from "./rpc-token.ts";
import {
  deleteOwnedServiceDomain,
  ensureServiceDomain,
  findServiceDomainById,
  syncServiceDomainTargetPort,
  type ServiceDomainRecord,
} from "./ServiceDomain.ts";
import { serviceIpv6Egress, syncServiceIpv6Egress } from "./ServiceIpv6Egress.ts";
import {
  limitsPatch,
  serviceLimits,
  syncServiceLimits,
  validateServiceLimits,
  type ServiceLimits,
  type ServiceLimitsInput,
} from "./ServiceLimits.ts";
import {
  assertReplicaCount,
  readServicePlacement,
  readServiceReplicas,
  syncServicePlacement,
} from "./ServiceRegion.ts";
import { withEnvironmentConfigLock } from "./transient.ts";
import { queuedUploadOf, uploadDeployTarball, uploadMessage } from "./Up.ts";
import { listServiceVolumes } from "./Volume.ts";

const attributeInstanceFields = <E>(instance: Query<RailwayServiceInstance, E>) => ({
  source: instance.source.pipe(Query.map((s) => ({ image: s.image }))),
  region: instance.region,
  numReplicas: instance.numReplicas,
  sleepApplication: instance.sleepApplication,
  latestDeployment: instance.latestDeployment.pipe(
    Query.map((d) => ({ id: d.id, status: d.status })),
  ),
  cronSchedule: instance.cronSchedule,
});
const instanceFields = <E>(instance: Query<RailwayServiceInstance, E>) => ({
  ...attributeInstanceFields(instance),
  tracingEnabled: instance.tracingEnabled,
  autoInstrumentationEnabled: instance.autoInstrumentationEnabled,
  // Under restart `NEVER` Railway keeps a crashed deployment `SUCCESS`; only its
  // instance reads `CRASHED`.
  latestDeployment: instance.latestDeployment.pipe(
    Query.map((d) => ({
      id: d.id,
      status: d.status,
      meta: d.meta,
      instances: d.instances.pipe(Query.map((row) => ({ status: row.status }))),
    })),
  ),
  activeDeployments: instance.activeDeployments.pipe(Query.map((d) => ({ id: d.id }))),
  restartPolicyType: instance.restartPolicyType,
  deletedAt: instance.deletedAt,
  startCommand: instance.startCommand,
});
type AttributeInstance = UnwrapPlan<ReturnType<typeof attributeInstanceFields>>;
type ServiceInstanceResponse = UnwrapPlan<ReturnType<typeof instanceFields>>;

export { FunctionBundleNotSingleFile } from "./hosted.ts";
export type { InferEnv } from "./InferEnv.ts";

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Project(...)` and `Project(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

/**
 * Environment identity a Function is deployed into. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`,
 * or an `{ environmentId }` stub.
 */
export type FunctionEnvironment = { readonly environmentId: string };

/** Canvas Functions run on the Bun function runtime. */
export const FUNCTION_RUNTIME_NAME = "bun" as const;

/** Start-command prefix the Bun function runtime uses to decode source. */
export const FUNCTION_START_PREFIX = "./run.sh ";

/**
 * Canvas Functions are capped at 96KB (the encoded start command, which
 * includes `./run.sh ` and the base64 source). A larger `main` bundle is
 * uploaded instead (see {@link Function}).
 */
export const FUNCTION_MAX_BYTES = 96 * 1024;

/**
 * Railway function-runtime images (`ghcr.io/railwayapp/function-*`).
 * Canvas Functions are ordinary Services whose `source.image` uses this
 * prefix — the same check the Railway CLI uses.
 */
export const isFunctionImage = (image: string | null | undefined): boolean =>
  image != null && image.startsWith("ghcr.io/railwayapp/function");

export interface FunctionProps<
  Env extends Record<string, any> = Record<string, any>,
> extends PlatformProps {
  /**
   * Parent Railway Project. Accepts a `Railway.Project` or an Effect
   * that produces one. Changing the Project replaces the Function.
   * Also accepts a {@link ProjectRef} (`{ projectId, environmentId }`) for a
   * project made outside this stack.
   */
  project: Ref<Project | ProjectRef>;
  /**
   * Environment to deploy the function instance into. Accepts a
   * `Railway.Project` (primary environment), a `Railway.Environment`, or
   * `{ environmentId }`. Defaults to the project's primary environment, or the
   * supplied `ProjectRef.environmentId`.
   *
   * :::caution[Changing environment replaces the Function]
   * The new Function is created first, then the old instance is deleted with its
   * deployments and variables. When an explicit `name` stays in the same
   * Project, the old Function is deleted first because Railway service names are
   * unique per Project.
   * :::
   */
  environment?: Ref<FunctionEnvironment>;
  /**
   * Service name. Unique per Project. If omitted, a unique name is
   * generated from the stack, stage and logical ID. Changing it updates
   * in place and keeps the original private hostname.
   */
  name?: string;
  /**
   * Module entrypoint bundled with rolldown into a **single file** and
   * deployed as a canvas Function, usually `import.meta.url`. A bundle over
   * 96KB is uploaded as an image built on the function runtime. Exclusive with
   * {@link source} and {@link path}.
   */
  main?: string;
  /**
   * Named export to load from {@link main}.
   *
   * @default "default"
   */
  handler?: string;
  /**
   * Bundler configuration for {@link main}: rolldown `input`/`output`
   * overrides, plus `install` for packages Railway should `bun install`
   * from the function's imports (`pg`).
   */
  build?: RailwayBuildOptions;
  /**
   * Inline TypeScript source (one file). Mutually preferred over
   * {@link path}. Max 96KB once base64-encoded into the start command.
   */
  source?: string;
  /**
   * Path to a single TypeScript file (`railway functions new --path`).
   * A relative path resolves against the directory `alchemy` runs from. To name
   * a file next to the declaring module, pass
   * `new URL("./fn.ts", import.meta.url).href`. Distinct from
   * {@link main}, which bundles first, and from `Service({ main })`,
   * which pushes a Docker image.
   */
  path?: string;
  /**
   * Cron expression in UTC. When unset, the current schedule is kept; removing a
   * previously declared `cronSchedule` clears it. Railway requires at least 5
   * minutes between any two runs, also across the hour: `*\/5 * * * *` is valid,
   * `*\/7 * * * *` is not.
   */
  cronSchedule?: string;
  /**
   * Create a generated `*.up.railway.app` domain. Turning it off deletes the
   * domain this Function created; other domains stay.
   *
   * @default true unless {@link cronSchedule} is set
   */
  http?: boolean;
  /**
   * Sleep the application when idle (`--serverless` /
   * `sleepApplication`). When unset, the current setting is kept.
   */
  sleepApplication?: boolean;
  /**
   * Railway tracing. `true` turns on **Traced**, `{ autoInstrumentation: true }`
   * also asks for auto-instrumentation (which does not instrument Bun), and
   * `false` turns both off. When unset, the current setting is kept.
   *
   * With tracing on, Railway adds `OTEL_EXPORTER_OTLP_*` and `OTEL_SERVICE_NAME`
   * on the next deploy. Alchemy sets the metrics and logs exporters to `none`
   * because the receiver accepts traces only. An Effect-native Function exports
   * a server span per request with its child spans.
   */
  tracing?: boolean | { autoInstrumentation?: boolean };
  /**
   * Region the function runs in (`us-west2`, `europe-west4-drams3a`, …).
   * Railway places replicas with `deploy.multiRegionConfig`. Omit this
   * and the current placement is left alone (the workspace default on
   * first create). Updating it moves the replicas in place and keeps
   * the current replica count.
   *
   * @default the current placement (workspace default on first create)
   */
  region?: string;
  /**
   * Whether the function may make outbound IPv6 connections. Written to
   * `deploy.ipv6EgressEnabled` through `environmentPatchCommit`. Omit it
   * and the current Railway setting is left alone.
   */
  ipv6Egress?: boolean;
  /**
   * Number of replicas Railway runs in {@link region} (or in the region
   * the function already runs in). Railway load-balances requests across
   * them. A function with a mounted volume cannot scale past one replica
   * (`VolumeWithReplicas`). Omit it and the current count is left alone.
   */
  replicas?: number;
  /**
   * Per-replica resource limits (`deploy.limitOverride.containers`), matching
   * the dashboard's Resource Limits setting. Omit to leave existing limits
   * alone; pass `null` to clear both limits on Railway, or `{ cpu: null }` /
   * `{ memoryBytes: null }` to clear a single field while leaving the other
   * untouched.
   *
   * @default unset (keeps existing Railway limits)
   */
  limits?: ServiceLimitsInput;
  /**
   * Port published on the generated service domain. Passed as
   * `serviceDomainCreate.targetPort`. Omit to let Railway detect it.
   */
  port?: number;
  /**
   * Additional environment variables. Merged after binding-injected
   * `env`. Upserted as service-scoped Railway variables with
   * `skipDeploys: true`; this Function owns the subsequent deploy.
   *
   * Strings (including `""`) are written verbatim, `Redacted` values are
   * unwrapped, and other values are JSON-encoded. `undefined` and `null`
   * values are left out, removing a previously set variable.
   *
   * On an async Function, {@link InferEnv} types the handler's second
   * argument from these keys. Railway has no native bindings — every
   * value is a `string` at runtime (`process.env`).
   */
  env?: Env;
  /**
   * Private-mesh RPC token. Minted by a child `Alchemy.Random`
   * (`{logicalId}RpcToken`) and persisted in state. Set automatically.
   */
  rpcToken?: Redacted.Redacted<string>;
}

export type Function<Env extends Record<string, any> = Record<string, any>> = Resource<
  "Railway.Function",
  FunctionProps<Env>,
  {
    /** Railway service id. */
    serviceId: string;
    /** Physical service name (unique per project). */
    name: string;
    /** Parent Railway project id. */
    projectId: string;
    /** Environment the instance is deployed in. */
    environmentId: string;
    /** Observed function-runtime image. */
    image: string;
    /** Function runtime name (`bun`). */
    runtime: typeof FUNCTION_RUNTIME_NAME;
    /** Observed cron schedule, if set. */
    cronSchedule: string | undefined;
    /** Observed `sleepApplication`. */
    sleepApplication: boolean | undefined;
    /**
     * Region the function is placed in. Set when
     * `deploy.multiRegionConfig` has replicas in exactly one region.
     */
    region: string | undefined;
    /**
     * Observed `deploy.ipv6EgressEnabled`. `undefined` when Railway has
     * not stored a value.
     */
    ipv6Egress: boolean | undefined;
    /** Replicas Railway runs, summed across `deploy.multiRegionConfig`. */
    replicas: number | undefined;
    /** Observed per-replica resource limits, if any are set. */
    limits: ServiceLimits | undefined;
    /** Port published on the generated service domain. */
    port: number | undefined;
    /**
     * Internal DNS name on the default private mesh
     * (`{endpoint}.railway.internal`).
     */
    dnsName: string;
    /**
     * Shared token for private schemaless RPC. Value of the child
     * `Alchemy.Random` resource. Packed onto callers by
     * {@link bindFunction}; never send this to the public internet.
     */
    rpcToken: Redacted.Redacted<string>;
    /** Public `https://{domain}` URL (`*.up.railway.app`). */
    url: string | undefined;
    /** Generated Railway service domain hostname. */
    domain: string | undefined;
    /** Railway service domain id. */
    domainId: string | undefined;
    /**
     * Id of the deployment the last deploy recorded. A newer deployment of the same
     * configuration that Railway rolled on its own does not count as drift, unless
     * it failed or crashed.
     */
    deploymentId: string | undefined;
    /**
     * Variables injected by bindings at the last deploy. A key whose binding is
     * removed is deleted from Railway.
     */
    boundEnvKeys?: string[];
    /** Content hash of the TypeScript source. */
    code: { hash: string };
  },
  ServiceBinding,
  Providers
>;

export const isFunction = (value: unknown): value is Function =>
  typeof value === "object" &&
  value !== null &&
  (value as { Type?: string }).Type === "Railway.Function";

export type FunctionServices = ServerHost;

export type FunctionShape = Main<FunctionServices> & MainRpc<FunctionServices>;

export type FunctionRuntimeContext = RailwayHostRuntimeContext;

const resolveFunctionProps = (
  id: string,
  props: FunctionProps | Effect.Effect<FunctionProps, never, Providers>,
) =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const project = Effect.isEffect(resolved.project)
      ? yield* resolved.project as Effect.Effect<Project | ProjectRef, never, Providers>
      : resolved.project;
    const environment =
      resolved.environment === undefined
        ? undefined
        : Effect.isEffect(resolved.environment)
          ? yield* resolved.environment as Effect.Effect<FunctionEnvironment, never, Providers>
          : resolved.environment;
    const rpcToken = yield* mintRpcToken(id);
    return { ...resolved, project, environment, rpcToken };
  });

/**
 * A Railway.Function is a **single TypeScript file** on Railway's Bun
 * canvas runtime. No GitHub repo. No registry. Alchemy
 * queries `functionRuntime(bun)`, creates the Service with that image,
 * and writes the source as `startCommand` (`./run.sh` + base64).
 *
 * The start command is capped at 96KB. A larger `main` bundle, such as any
 * Effect-native Function, is uploaded and built into an image on the
 * function runtime. Inline `source` and `path` over the cap fail with
 * {@link FunctionTooLarge}.
 *
 * A Function is either **async** (`main` with `export default { fetch }`) or
 * **Effect-native** (a class with an Effect program). Use {@link Service}
 * for your own image or Dockerfile.
 *
 * Distinct from Effect-native {@link Service} (`main`), which bundles
 * with Rolldown and uploads a generated Dockerfile for Railway to
 * build.
 *
 * Railway reports a crashed deployment as `SUCCESS`. Under the default
 * `ON_FAILURE` restart policy a Function that crashes at start deploys
 * without an error; only under `NEVER` does the deploy fail.
 *
 * @see https://docs.railway.com/reference/functions
 *
 * ### Async Functions
 * You don't have to use Effect. Declare the Function with `main`
 * pointing at a file and **no** `Effect.gen` implementation — Alchemy
 * bundles that file as-is (no Effect runtime) and deploys it as a
 * canvas Function. The handler is a plain `async fetch`. Use the `env`
 * prop to declare variables, and {@link InferEnv} to type the second
 * argument (Railway bindings are environment variables).
 *
 * **Example:** Defining an async Function in your stack
 * ```typescript
 * const Site = Railway.Project("Site");
 * const Db = Railway.Postgres("Db", { project: Site });
 *
 * export const Ping = Railway.Function(
 *   "Ping",
 *   Effect.gen(function* () {
 *     const db = yield* Db;
 *     return {
 *       project: Site,
 *       main: "./src/ping.ts",
 *       env: { DATABASE_URL: db.connectionUri },
 *     };
 *   }),
 * );
 *
 * export type PingEnv = Railway.InferEnv<typeof Ping>;
 * ```
 *
 * **Example:** Writing the async handler
 * ```typescript
 * import type { PingEnv } from "../alchemy.run.ts";
 *
 * export default {
 *   async fetch(_request: Request, env: PingEnv) {
 *     return new Response(env.DATABASE_URL ? "ok" : "missing");
 *   },
 * };
 * ```
 *
 * ### Effect-native Function
 * A Function is a class. Props describe the canvas Function. The Effect
 * is the program that runs in it. `main: import.meta.url` is the bundle
 * entrypoint — Alchemy bundles this file into one JS file and deploys
 * it. The bundle is over the 96KB cap, so it deploys slower than a small
 * async Function.
 *
 * **Example:** Class + Project + main
 * ```typescript
 * const Site = Railway.Project("Site");
 *
 * export default class Ping extends Railway.Function<Ping>()(
 *   "Ping",
 *   {
 *     project: Site,
 *     main: import.meta.url,
 *   },
 *   Effect.gen(function* () {
 *     return {
 *       fetch: Effect.succeed(HttpServerResponse.text("ok")),
 *     };
 *   }),
 * ) {}
 * ```
 *
 * :::caution[Changing `project` replaces the Function]
 * The Function is created in the new Project. The old Function is deleted.
 * :::
 *
 * ### Inline source
 * Pass inline `source` (or `path` to a `.ts` file) instead of `main`
 * when the Function is not an Effect class. Alchemy generates a
 * `*.up.railway.app` domain unless `http: false` or a cron schedule is
 * set.
 *
 * **Example:** Inline source
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const ping = yield* Railway.Function("Ping", {
 *   project: site,
 *   source: `
 *     Bun.serve({
 *       hostname: "0.0.0.0",
 *       port: Number(process.env.PORT ?? 3000),
 *       fetch() { return new Response("ok"); },
 *     });
 *   `,
 * });
 * ```
 *
 * ### File path
 * `path` matches the CLI `--path`. A relative path resolves against the
 * directory `alchemy` runs from; a `file:` URL from `import.meta.url`
 * resolves next to the declaring module. Content changes update in place.
 *
 * **Example:** Path
 * ```typescript
 * const ping = yield* Railway.Function("Ping", {
 *   project: site,
 *   path: "./fn.ts",
 * });
 * ```
 *
 * **Example:** Path next to the stack module
 * ```typescript
 * const ping = yield* Railway.Function("Ping", {
 *   project: site,
 *   path: new URL("./fn.ts", import.meta.url).href,
 * });
 * ```
 *
 * ### Cron
 * `cronSchedule` runs the Function on a cron expression (`--cron`).
 * HTTP domains are skipped unless `http: true` is set explicitly.
 *
 * **Example:** Cron schedule
 * ```typescript
 * const job = yield* Railway.Function("Cleanup", {
 *   project: site,
 *   source: `console.log("tick");`,
 *   cronSchedule: "0 * * * *",
 * });
 * ```
 *
 * ### Serverless
 * `sleepApplication` sleeps the Function when idle (`--serverless`).
 *
 * **Example:** Sleep when idle
 * ```typescript
 * const ping = yield* Railway.Function("Ping", {
 *   project: site,
 *   source: `console.log("hi");`,
 *   http: false,
 *   sleepApplication: true,
 * });
 * ```
 *
 * ### IPv6 egress
 * `ipv6Egress` turns outbound IPv6 on or off for the Function
 * (`deploy.ipv6EgressEnabled`). Omit it to leave the current setting.
 *
 * **Example:** Enable IPv6 egress
 * ```typescript
 * const fetcher = yield* Railway.Function("Fetcher", {
 *   project: site,
 *   source: `console.log("hi");`,
 *   ipv6Egress: true,
 * });
 * ```
 *
 * ### Resource limits
 * `limits` caps each replica's vCPUs and memory (`memoryBytes`). Omit it
 * to leave existing limits alone; pass `null` to clear both limits on
 * Railway.
 *
 * **Example:** Per-replica CPU and memory limits
 * ```typescript
 * const ping = yield* Railway.Function("Ping", {
 *   project: site,
 *   path: "./fn.ts",
 *   limits: { cpu: 1, memoryBytes: 2_000_000_000 },
 * });
 * ```
 *
 * ### Tracing
 * `tracing: true` turns on Railway tracing. An Effect-native Function
 * continues the edge's trace with a server span per request.
 *
 * **Example:** Traced Function
 * ```typescript
 * export default class Ping extends Railway.Function<Ping>()(
 *   "Ping",
 *   { project: Site, main: import.meta.url, tracing: true },
 *   Effect.gen(function* () {
 *     return {
 *       fetch: Effect.succeed(HttpServerResponse.text("ok")).pipe(
 *         Effect.withSpan("ping"),
 *       ),
 *     };
 *   }),
 * ) {}
 * ```
 *
 * ### Schemaless RPC
 * Return methods next to `fetch` and run `yield* enableRailwayRpc()` in init.
 * Another Function or Service binds this class and calls them over
 * `{name}.railway.internal` with a shared token. Public
 * `*.up.railway.app` requests to `/__rpc__/*` get 401.
 *
 * **Example:** The Function (`query.ts`)
 * ```typescript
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
 * import Query, { Site } from "./query.ts";
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url },
 *   Effect.gen(function* () {
 *     const query = yield* Railway.bindFunction(Query);
 *     return {
 *       fetch: query
 *         .greet("sam")
 *         .pipe(Effect.map((greeting) => HttpServerResponse.text(greeting))),
 *     };
 *   }),
 * ) {}
 * ```
 *
 * ### Bundles over the start-command cap
 * A `main` bundle over 96KB is built into an image on the function runtime.
 * Packages in `build.install` are installed as the Function starts, so the
 * first request after a deploy can be slower.
 *
 * **Example:** An async Function that uses `pg`
 * ```typescript
 * const db = yield* Railway.Postgres("Db", { project: site });
 * const reports = yield* Railway.Function("Reports", {
 *   project: site,
 *   main: "./src/reports.ts",
 *   build: { install: ["pg"] },
 *   env: { DATABASE_URL: db.connectionUri },
 * });
 * ```
 *
 * ### Railway Infrastructure as Code ownership
 * Alchemy claims ownership of the Function's name under this stage's named
 * partial, `alchemy-<stack>-<stage>-<hash>`, so `railway config apply`
 * leaves it alone. A name another partial claims fails with
 * `Railway.OwnershipConflict`. An existing Function with no state, under a
 * foreign claim or a name Alchemy did not generate, is taken over only with
 * `--adopt` (or `adopt(true)`), which also moves the claim to this stage.
 * While it creates a Function under a `name` you give, the stage also
 * claims a placeholder address, `service.alchemy-pending-<fqnHash>-<nameHash>`, so the
 * next deploy after an interrupted create finds the service it left. Both
 * show in `railway config partials list`. Destroy releases them. Releasing
 * needs environment `ADMIN`: without it the claims stay, and the destroy
 * logs the `railway config partials release` command an admin can run.
 *
 * **Example:** Take over a Function another named partial made (with `adopt` from `alchemy/AdoptPolicy`)
 * ```typescript
 * const job = yield* Railway.Function("Cleanup", {
 *   project: site,
 *   name: "cleanup",
 *   source: `console.log("tick");`,
 *   cronSchedule: "0 * * * *",
 * }).pipe(adopt(true));
 * ```
 *
 * ### Module-scope declarations
 * Resource-valued props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope Function
 * ```typescript
 * // src/ping.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Ping = Railway.Function("Ping", {
 *   project: Site,
 *   source: `console.log("hello");`,
 *   http: false,
 * });
 * ```
 *
 * ### Destroying needs project Admin <!-- api-prose -->
 * Only a project Admin can delete a Railway service. A "Can edit" member can
 * deploy and update this Function, but destroy fails with
 * `Railway.DeleteNeedsAdmin` and the Function stays in state. Destroy again with
 * an Admin token.
 *
 * @resource
 * @product Function
 */
export const Function: Platform<
  Function,
  FunctionServices,
  FunctionShape,
  FunctionRuntimeContext
> & {
  /**
   * Async (no-impl) constructor — captures the `env` literal so
   * {@link InferEnv} types the handler's second argument.
   */
  <const Env extends Record<string, any>, PropsReq = never>(
    id: string,
    props:
      | InputProps<FunctionProps<Env>>
      | Effect.Effect<InputProps<FunctionProps<Env>>, never, PropsReq>,
  ): Effect.Effect<Function<Env>, never, Providers | PropsReq>;
} = Platform("Railway.Function", {
  createRuntimeContext: createRailwayFunctionRuntimeContext("Railway.Function"),
  transformProps: (id, props) => resolveFunctionProps(id, props),
});

export class FunctionNotCreated extends Data.TaggedError("Railway.FunctionNotCreated")<{
  resourceName: string;
  projectId: string;
}> {
  override get message(): string {
    return `Railway did not return a function service named "${this.resourceName}" in project ${this.projectId} after creating it.`;
  }
}

export class FunctionProjectRequired extends Data.TaggedError("Railway.FunctionProjectRequired")<{
  message: string;
}> {}

export class FunctionSourceRequired extends Data.TaggedError("Railway.FunctionSourceRequired")<{
  message: string;
}> {}

export class FunctionTooLarge extends Data.TaggedError("Railway.FunctionTooLarge")<{
  bytes: number;
  maxBytes: number;
}> {
  get message() {
    return `canvas Function is ${this.bytes} bytes (max ${this.maxBytes})`;
  }
}

export class FunctionRuntimeImageMissing extends Data.TaggedError(
  "Railway.FunctionRuntimeImageMissing",
)<{ message: string }> {}

/**
 * A Function deploy ended without running: Railway reported it `FAILED`,
 * `CRASHED`, `REMOVED` or `SKIPPED`. Railway skips a deployment when Wait for CI
 * sees a GitHub Actions workflow fail or not finish within two hours.
 */
export class FunctionDeployFailed extends Data.TaggedError("Railway.FunctionDeployFailed")<{
  serviceId: string;
  status: string;
  deploymentId: string | undefined;
  logs: string;
}> {
  override get message() {
    return this.logs.length > 0
      ? `Function deploy ${this.status}: ${this.logs}`
      : `Function deploy ${this.status}`;
  }
}

/**
 * A Function deployment is waiting for approval (`NEEDS_APPROVAL`). Approve it in
 * the Railway dashboard; Alchemy never approves it.
 */
export class FunctionDeployAwaitingApproval extends Data.TaggedError(
  "Railway.FunctionDeployAwaitingApproval",
)<{
  /** The Railway service the deployment belongs to. */
  serviceId: string;
  /** The deployment that awaits approval. */
  deploymentId: string | undefined;
}> {
  override get message() {
    return `Railway deployment ${this.deploymentId ?? "(unknown)"} of service ${this.serviceId} awaits approval.`;
  }
}

/**
 * Railway has not created an instance of the Function service in the target
 * environment yet.
 */
export class FunctionPending extends Data.TaggedError("Railway.FunctionPending")<{
  /** The Railway service whose instance is missing. */
  serviceId: string;
  /** The last observed state (for example `"creating"`). */
  status: string;
}> {
  override get message(): string {
    return `Railway has no instance of Function service ${this.serviceId} in this environment yet (${this.status})`;
  }
}

/**
 * A Function deploy did not settle in time. The deployment keeps running on
 * Railway.
 */
export class FunctionDeployPending extends Data.TaggedError("Railway.FunctionDeployPending")<{
  /** The Railway service the deployment belongs to. */
  serviceId: string;
  /** The last status Railway reported (e.g. `BUILDING`, `DEPLOYING`). */
  status: string;
  /** The deployment the wait was on, when Railway had reported one. */
  deploymentId: string | undefined;
}> {
  override get message() {
    return this.deploymentId !== undefined
      ? `deployment ${this.deploymentId} still ${this.status}`
      : `deployment still ${this.status}`;
  }
}

const isGoneInstance = (instance: ServiceInstanceResponse | undefined) =>
  instance === undefined || instance.deletedAt != null;

const wantsHttp = (props: FunctionProps) =>
  props.http === true || (props.http !== false && props.cronSchedule === undefined);

const hashSource = (source: string) => sha256(source);

const encodeStartCommand = (source: string) =>
  Effect.sync(() => `${FUNCTION_START_PREFIX}${bytesToBase64(new TextEncoder().encode(source))}`);

const assertStartCommandFits = (cmd: string) =>
  cmd.length > FUNCTION_MAX_BYTES
    ? Effect.fail(new FunctionTooLarge({ bytes: cmd.length, maxBytes: FUNCTION_MAX_BYTES }))
    : Effect.succeed(cmd);

const uploadDockerfile = (image: string) =>
  `FROM ${image}\nCOPY i.mjs ${FUNCTION_UPLOAD_MODULE_PATH}\n`;

const resolveSource = (props: FunctionProps) =>
  Effect.gen(function* () {
    if (props.source !== undefined && props.source.length > 0) {
      return props.source;
    }
    if (props.path !== undefined && props.path.length > 0) {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const location = props.path;
      const file = location.startsWith("file:")
        ? yield* Effect.try({
            try: () => new URL(location),
            catch: () =>
              new FunctionSourceRequired({
                message: `Railway.Function path ${location} is not a URL.`,
              }),
          }).pipe(Effect.flatMap((url) => path.fromFileUrl(url)))
        : path.resolve(initialCwd, location);
      return yield* fs.readFileString(file);
    }
    return yield* new FunctionSourceRequired({
      message:
        "Railway.Function requires `source` (inline TypeScript), `path` to a single file, or `main` (Effect-native).",
    });
  });

const readRuntimeImage = Query.fn(() => ({
  image: Railway.functionRuntime({ name: FUNCTION_RUNTIME_NAME }).latestVersion.image,
}));

const latestRuntimeImage = () =>
  readRuntimeImage().pipe(
    Effect.flatMap(({ image }) => {
      if (image.length === 0) {
        return new FunctionRuntimeImageMissing({
          message: "functionRuntime(bun) returned an empty latestVersion.image",
        });
      }
      return Effect.succeed(image);
    }),
  );

const readInstance = Query.fn((environmentId: string, serviceId: string) =>
  instanceFields(Railway.serviceInstance({ environmentId, serviceId })),
);

const getInstance = (environmentId: string, serviceId: string) =>
  readInstance(environmentId, serviceId).pipe(
    Effect.map((instance) => (isGoneInstance(instance) ? undefined : instance)),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const findByName = (projectId: string, name: string) =>
  listLiveProjectServices(projectId).pipe(
    Effect.map((services) => services.find((service) => service.name === name)),
  );

/** Polls every 2 seconds, `times` more times, for the Function service's instance in the environment. */
const awaitInstance = (environmentId: string, serviceId: string, times: number) =>
  getInstance(environmentId, serviceId).pipe(
    // Railway has answered "Not Authorized" for an instance it was still
    // creating, one read after "not found"; a lasting refusal still surfaces
    // from the read after the last retry.
    Effect.catchTag("RailwayForbidden", () =>
      Effect.logWarning(
        `Railway: service ${serviceId} in environment ${environmentId} answered Not Authorized while its instance is created; reading it again`,
      ).pipe(Effect.as(undefined)),
    ),
    Effect.flatMap((instance) => {
      if (instance === undefined) {
        return Effect.fail(new FunctionPending({ serviceId, status: "creating" }));
      }
      return Effect.succeed(instance);
    }),
    Effect.retry({
      while: (e) => e._tag === "Railway.FunctionPending",
      times,
      schedule: Schedule.spaced("2 seconds"),
    }),
  );

const waitForInstance = (environmentId: string, serviceId: string) =>
  awaitInstance(environmentId, serviceId, 10).pipe(
    Effect.catchTag("Railway.FunctionPending", () => getInstance(environmentId, serviceId)),
  );

const ensureInstance = (environmentId: string, serviceId: string, image: string) =>
  Effect.gen(function* () {
    const existing = yield* getInstance(environmentId, serviceId);
    if (existing !== undefined) return existing;
    yield* addServiceInstance({ environmentId, serviceId, source: { image } });
    // A new environment materializes every added instance at once, which can
    // take minutes; without the instance, later calls fail far from the cause.
    return yield* awaitInstance(environmentId, serviceId, 40).pipe(
      Effect.catchTag("Railway.FunctionPending", (pending) =>
        getInstance(environmentId, serviceId).pipe(
          Effect.flatMap((instance) =>
            instance !== undefined ? Effect.succeed(instance) : Effect.fail(pending),
          ),
        ),
      ),
    );
  });

const waitForDeployment = (input: {
  environmentId: string;
  serviceId: string;
  deploymentId: string | undefined;
  uploaded: boolean;
}) =>
  Effect.gen(function* () {
    const { environmentId, serviceId, deploymentId } = input;
    const instance = yield* getInstance(environmentId, serviceId);
    const latest = yield* watchDeployment({
      resource: "Railway.Function",
      environmentId,
      serviceId,
      deploymentId,
      latest: instance?.latestDeployment,
      follow: !input.uploaded,
    });
    const status = latest.status;
    if (status !== undefined && deployFailed(status)) {
      const logs = yield* fetchDeployLogs(latest.id);
      return yield* new FunctionDeployFailed({ serviceId, status, deploymentId: latest.id, logs });
    }
    if (deployAwaitingApproval(status)) {
      return yield* new FunctionDeployAwaitingApproval({ serviceId, deploymentId: latest.id });
    }
    if (instance !== undefined && deployReady(status)) {
      return { instance, deploymentId: latest.id ?? deploymentId };
    }
    return yield* new FunctionDeployPending({
      serviceId,
      status: status ?? "pending",
      deploymentId: latest.id ?? deploymentId,
    });
  }).pipe(
    Effect.retry({
      while: (e) => e._tag === "Railway.FunctionDeployPending",
      times: input.uploaded ? 24 : 15,
      schedule: Schedule.spaced("10 seconds"),
    }),
  );

// Railway keeps a crashed deployment `SUCCESS`, and only under restart `NEVER`
// does the instance read `CRASHED`.
const CRASH_WINDOW_READS = 3;
const CRASH_WINDOW_SPACING = "5 seconds";

const crashedInstanceOf = (
  instance: ServiceInstanceResponse | undefined,
  deploymentId: string,
): boolean => {
  const latest = instance?.latestDeployment;
  return (
    latest?.id === deploymentId &&
    ((latest.status != null && deployFailed(latest.status)) ||
      latest.instances.some((row) => row.status === "CRASHED"))
  );
};

const failIfInstanceCrashed = (input: {
  instance: ServiceInstanceResponse | undefined;
  deploymentId: string | undefined;
  serviceId: string;
  environmentId: string;
}) =>
  Effect.gen(function* () {
    const deploymentId = input.deploymentId;
    const latest = input.instance?.latestDeployment;
    if (
      deploymentId === undefined ||
      latest == null ||
      !deployReady(latest.status) ||
      input.instance?.restartPolicyType !== "NEVER" ||
      (input.instance?.cronSchedule ?? undefined) !== undefined
    ) {
      return;
    }
    const observed = yield* getInstance(input.environmentId, input.serviceId).pipe(
      Effect.repeat({
        schedule: Schedule.spaced(CRASH_WINDOW_SPACING),
        until: (instance) => crashedInstanceOf(instance, deploymentId),
        times: CRASH_WINDOW_READS,
      }),
    );
    if (!crashedInstanceOf(observed, deploymentId)) return;
    const observedStatus = observed?.latestDeployment?.status;
    const status =
      observedStatus != null && deployFailed(observedStatus) ? observedStatus : "CRASHED";
    const logs = yield* fetchDeployLogs(deploymentId);
    return yield* new FunctionDeployFailed({
      serviceId: input.serviceId,
      status,
      deploymentId,
      logs: [
        `instance of deployment ${deploymentId} crashed (restart policy NEVER)`,
        ...(logs.length > 0 ? [logs] : []),
      ].join("\n"),
    });
  });

const DEPLOY_OUTCOME_UNKNOWN_RETRIES = 2;

const deployInstanceIdempotently = Effect.fn(function* (
  environmentId: string,
  serviceId: string,
  priorDeploymentId: string | undefined,
) {
  for (let attempt = 0; ; attempt++) {
    const deployed = yield* Effect.result(serviceInstanceDeploy(environmentId, serviceId));
    if (Result.isSuccess(deployed)) {
      return deployed.success;
    }
    if (!isOutcomeUnknown(deployed.failure)) {
      return yield* deployed.failure;
    }
    const latest = yield* getInstance(environmentId, serviceId);
    const latestId = latest?.latestDeployment?.id;
    if (latestId !== undefined && latestId !== priorDeploymentId) {
      return latestId;
    }
    if (attempt >= DEPLOY_OUTCOME_UNKNOWN_RETRIES) {
      return yield* deployed.failure;
    }
    yield* Effect.sleep(Duration.millis(250 * 2 ** attempt));
  }
});

const serviceInstanceUpdate = Query.fn(
  (environmentId: string, serviceId: string, input: ServiceInstanceUpdateInput) =>
    Railway.serviceInstanceUpdate({ environmentId, serviceId, input }),
);

const hostedProgramProps = (
  props: FunctionProps,
  port: number | undefined,
): HostedProgramProps | undefined => {
  if (props.main === undefined || props.main.length === 0) return undefined;
  return {
    main: props.main,
    handler: props.handler,
    port,
    env: props.env,
    isExternal: props.isExternal,
    build: props.build,
  };
};

const toAttrs = (input: {
  service: CloudService;
  instance: AttributeInstance | undefined;
  domain: ServiceDomainRecord | undefined;
  projectId: string;
  environmentId: string;
  image: string;
  port: number | undefined;
  codeHash: string;
  rpcToken: string;
  region: string | undefined;
  ipv6Egress: boolean | undefined;
  replicas?: number | undefined;
  limits: ServiceLimits | undefined;
  boundEnvKeys?: string[];
  privateHost?: string;
}): Function["Attributes"] => ({
  serviceId: input.service.id,
  name: input.service.name,
  projectId: input.projectId,
  environmentId: input.environmentId,
  image: input.instance?.source?.image ?? input.image,
  runtime: FUNCTION_RUNTIME_NAME,
  cronSchedule: input.instance?.cronSchedule ?? undefined,
  sleepApplication: input.instance?.sleepApplication ?? undefined,
  region: input.region,
  ipv6Egress: input.ipv6Egress,
  replicas: input.replicas ?? input.instance?.numReplicas ?? undefined,
  limits: input.limits,
  port: input.port ?? input.domain?.targetPort,
  dnsName: input.privateHost ?? `${input.service.name}.railway.internal`,
  rpcToken: Redacted.make(input.rpcToken),
  url: input.domain?.url,
  domain: input.domain?.domain,
  domainId: input.domain?.id,
  deploymentId: input.instance?.latestDeployment?.id,
  ...(input.boundEnvKeys !== undefined ? { boundEnvKeys: input.boundEnvKeys } : {}),
  code: { hash: input.codeHash },
});

const instanceSettingsDelta = (input: {
  instance: ServiceInstanceResponse | undefined;
  sourceImage: string;
  startCommand: string;
  props: FunctionProps;
  olds?: FunctionProps;
}): ServiceInstanceUpdateInput | undefined => {
  const instance = input.instance;
  const delta: Types.Mutable<ServiceInstanceUpdateInput> = {};
  let changed = false;

  if (!sameImage(instance?.source?.image, input.sourceImage)) {
    delta.source = { image: input.sourceImage };
    changed = true;
  }
  if ((instance?.startCommand ?? undefined) !== input.startCommand) {
    delta.startCommand = input.startCommand;
    changed = true;
  }
  const desiredCronSchedule =
    input.props.cronSchedule ?? (input.olds?.cronSchedule !== undefined ? null : undefined);
  if (
    desiredCronSchedule !== undefined &&
    (instance?.cronSchedule ?? null) !== desiredCronSchedule
  ) {
    delta.cronSchedule = desiredCronSchedule;
    changed = true;
  }
  if (
    input.props.sleepApplication !== undefined &&
    instance?.sleepApplication !== input.props.sleepApplication
  ) {
    delta.sleepApplication = input.props.sleepApplication;
    changed = true;
  }
  const tracing = tracingSwitches(input.props.tracing);
  if (tracing !== undefined) {
    if ((instance?.tracingEnabled ?? false) !== tracing.tracingEnabled) {
      delta.tracingEnabled = tracing.tracingEnabled;
      changed = true;
    }
    if ((instance?.autoInstrumentationEnabled ?? false) !== tracing.autoInstrumentationEnabled) {
      delta.autoInstrumentationEnabled = tracing.autoInstrumentationEnabled;
      changed = true;
    }
  }
  // `serviceInstanceUpdate` defaults `numReplicas` to 1 when omitted.
  // Pass the desired or observed count so a scale is not reset.
  const numReplicas = input.props.replicas ?? instance?.numReplicas;
  if (changed && numReplicas != null) {
    delta.numReplicas = numReplicas;
  }
  return changed ? delta : undefined;
};

export const FunctionProvider = () =>
  Provider.effect(
    Function,
    Effect.gen(function* () {
      const stack = yield* Stack;
      const { dotAlchemy } = yield* AlchemyContext;
      const virtualEntryPlugin = yield* Bundle.virtualEntryPlugin;
      const hosted = createRailwayFunctionSupport({
        stackName: stack.name,
        stage: stack.stage,
        virtualEntryPlugin,
      });

      const packUpload = Effect.fn(function* (input: {
        id: string;
        main: string;
        image: string;
        module: string;
      }) {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const realMain = yield* resolveMainPath(input.main);
        const dir = yield* createTempBundleDir(realMain, dotAlchemy, `${input.id}-function`);
        return yield* Effect.gen(function* () {
          yield* fs.writeFileString(path.join(dir, "Dockerfile"), uploadDockerfile(input.image));
          yield* fs.writeFileString(path.join(dir, "i.mjs"), input.module);
          return yield* tarGzipDirectory(dir);
        }).pipe(Effect.ensuring(cleanupBundleTempDir(dir)));
      });

      const read = ({
        id,
        fqn,
        olds,
        output,
        previous,
      }: Parameters<NonNullable<Provider.ProviderService<Function>["read"]>>[0]) =>
        Effect.gen(function* () {
          const projectId =
            output?.projectId ?? (olds !== undefined ? projectIdOf(olds.project) : undefined);
          const environmentId =
            output?.environmentId ??
            (olds !== undefined
              ? (environmentIdOf(olds.environment) ?? environmentIdOf(olds.project))
              : undefined);
          const name = yield* resolveName(id, olds?.name, output?.name);
          const found =
            output?.serviceId !== undefined && output.serviceId.length > 0
              ? yield* getById(output.serviceId)
              : projectId !== undefined
                ? yield* findByName(projectId, name)
                : undefined;
          if (found === undefined) return undefined;
          const resolvedProjectId = projectId ?? "";
          const resolvedEnvId =
            environmentId ?? environmentIdOf(olds?.project) ?? output?.environmentId ?? "";
          const instance =
            resolvedEnvId.length > 0 ? yield* getInstance(resolvedEnvId, found.id) : undefined;
          if (resolvedEnvId.length > 0 && instance === undefined) return undefined;
          const domain =
            output?.domainId !== undefined &&
            resolvedProjectId.length > 0 &&
            resolvedEnvId.length > 0
              ? yield* findServiceDomainById({
                  projectId: resolvedProjectId,
                  environmentId: resolvedEnvId,
                  serviceId: found.id,
                  domainId: output.domainId,
                })
              : undefined;
          const placement =
            resolvedEnvId.length > 0
              ? yield* readServicePlacement({
                  environmentId: resolvedEnvId,
                  projectId: resolvedProjectId,
                  serviceId: found.id,
                  legacy: instance?.region,
                  fallbackReplicas: instance?.numReplicas,
                })
              : undefined;
          const rawIpv6Egress =
            placement?.config !== undefined
              ? yield* serviceIpv6Egress(placement.config, found.id).pipe(
                  Effect.catchTag("SchemaError", () => Effect.succeedNone),
                )
              : Option.none<boolean>();
          const ipv6Egress = Option.getOrUndefined(rawIpv6Egress);
          const limits =
            placement?.config !== undefined
              ? yield* serviceLimits(placement.config, found.id).pipe(
                  Effect.catchTag("SchemaError", () => Effect.succeed(undefined)),
                )
              : undefined;
          const privateHost =
            resolvedEnvId.length > 0
              ? yield* observePrivateHost(resolvedEnvId, found.id, found.name, placement?.config, {
                  known: placement !== undefined,
                  projectId: resolvedProjectId,
                })
              : undefined;
          const attrs = keepRecordedDeployment(
            toAttrs({
              service: found,
              privateHost,
              instance,
              domain,
              projectId: resolvedProjectId,
              environmentId: resolvedEnvId,
              image: instance?.source?.image ?? output?.image ?? "",
              port: output?.port ?? olds?.port,
              codeHash: output?.code.hash ?? "",
              rpcToken: plainEnvValue(output?.rpcToken) ?? "",
              region: placement?.region,
              replicas: placement?.replicas,
              ipv6Egress,
              limits,
              boundEnvKeys: output?.boundEnvKeys,
            }),
            output,
            instance?.latestDeployment?.status,
            (instance?.activeDeployments ?? []).length > 0,
          );
          if (output?.serviceId !== undefined && output.serviceId.length > 0) {
            // Keep only the recorded domainId so teardown still knows it while leaving `domain`
            // and `url` undefined to report out-of-band domain deletion as drift.
            if (domain === undefined && output.domainId !== undefined) {
              return {
                ...attrs,
                domainId: output.domainId,
              };
            }
            return attrs;
          }
          const judged = yield* ownership.judgeFound(
            {
              kind: "service",
              environmentId: attrs.environmentId,
              name: attrs.name,
              id: attrs.serviceId,
              creator: { fqn },
            },
            attrs,
          );
          if (judged !== undefined && Unowned.is(judged)) return judged;
          if (previous?.serviceId === found.id && previous.environmentId === resolvedEnvId) {
            return undefined;
          }
          if (judged !== undefined) return judged;
          return olds?.name === undefined && matchesAlchemyPhysicalName(found.name)
            ? attrs
            : Unowned(attrs);
        });

      return Function.Provider.of({
        stables: ["serviceId", "projectId", "environmentId"],
        nuke: { dependsOn: ["Railway.Project", "Railway.Environment", "Railway.Group"] },

        diff: Effect.fn(function* ({ news: desired, output }) {
          // Runtime exports are covered by the bundle hash, not evaluated
          // as infrastructure inputs during planning.
          const news = stripEffects(desired);
          if (news === undefined || output === undefined) return undefined;
          if (placementChanged(news, output)) {
            const project = "project" in news ? news.project : undefined;
            const nextProject = projectIdOf(project);
            const sameOrPendingProject =
              nextProject === undefined || nextProject === output.projectId;
            const name = "name" in news ? news.name : undefined;
            const sameOrPendingName =
              name !== undefined && (!isResolved(name) || name === output.name);
            return sameOrPendingProject && sameOrPendingName
              ? { action: "replace" as const, deleteFirst: true }
              : { action: "replace" as const };
          }
          const limits = "limits" in news ? news.limits : undefined;
          if (limits !== undefined && !Effect.isEffect(limits) && isResolved(limits)) {
            yield* validateServiceLimits(limits);
          }
          if (output.rpcToken !== undefined && !Redacted.isRedacted(output.rpcToken)) {
            return { action: "update" as const };
          }
          if (!isResolved(news)) return undefined;
          const program = hostedProgramProps(news, news.port);
          if (program !== undefined) {
            const hash = yield* hosted.hash(program);
            if (hash !== output.code.hash) {
              return { action: "update" as const };
            }
          } else {
            const hasSource =
              (news.source !== undefined && news.source.length > 0) ||
              (news.path !== undefined && news.path.length > 0);
            if (hasSource) {
              const source = yield* resolveSource(news);
              const hash = yield* hashSource(source);
              if (hash !== output.code.hash) {
                return { action: "update" as const };
              }
            }
          }
          if (news.limits !== undefined) {
            if (limitsPatch(news.limits, output.limits) !== undefined) {
              return { action: "update" as const };
            }
          }
          return undefined;
        }),

        read,

        observe: Effect.fn(function* ({ id, fqn, news, instanceId, previous }) {
          if (
            !isResolved(news.project) ||
            (news.environment !== undefined && !isResolved(news.environment)) ||
            (news.name !== undefined && !isResolved(news.name))
          ) {
            return Unresolved;
          }
          return yield* read({
            id,
            fqn,
            olds: {
              ...news,
              port: news.port !== undefined && isResolved(news.port) ? news.port : undefined,
            },
            output: undefined,
            instanceId,
            previous,
          });
        }),

        list: () =>
          listInOwnedProjects("service", ({ project, environmentIds, owns }) =>
            Effect.gen(function* () {
              const liveServices = yield* listLiveProjectServices(project.projectId);
              const services = new Map(
                liveServices
                  .filter((service) => owns("service", service))
                  .map((service) => [service.id, service]),
              );
              if (services.size === 0) return [];
              const perEnvironment = yield* serviceInstancesIn(
                project.projectId,
                environmentIds,
                (instance) => ({
                  ...attributeInstanceFields(instance),
                  serviceId: instance.serviceId,
                  deletedAt: instance.deletedAt,
                }),
              );
              const items = environmentIds.map((environmentId, index) =>
                perEnvironment[index]!.flatMap((instance) => {
                  const service = services.get(instance.serviceId);
                  const image = instance.source?.image;
                  if (
                    instance.deletedAt != null ||
                    service === undefined ||
                    !owns("service", service, environmentId) ||
                    !isFunctionImage(image)
                  )
                    return [];
                  return [
                    toAttrs({
                      service,
                      instance,
                      domain: undefined,
                      projectId: project.projectId,
                      environmentId,
                      image: image ?? "",
                      port: undefined,
                      codeHash: "",
                      rpcToken: "",
                      region: instance.region ?? undefined,
                      ipv6Egress: undefined,
                      limits: undefined,
                    }),
                  ];
                }),
              );
              return items.flat();
            }),
          ),

        // Circular Service↔Function RPC binds `dnsName` / `port` / `rpcToken`.
        // Those are knowable from the physical name and props; the cloud
        // service is created in reconcile (and re-synced in converge).
        precreate: Effect.fn(function* ({ id, news, bindings }) {
          const name = yield* resolveName(
            id,
            typeof news.name === "string" ? news.name : undefined,
          );
          const port = typeof news.port === "number" ? news.port : DEFAULT_PORT;
          const bound = collectBindingState(bindings ?? []);
          const dnsPrefix =
            bound.privateEndpoint !== undefined ? (bound.privateEndpoint ?? name) : name;
          return {
            serviceId: "",
            name,
            projectId: "",
            environmentId: "",
            image: "",
            runtime: FUNCTION_RUNTIME_NAME,
            cronSchedule: undefined,
            sleepApplication: undefined,
            region: undefined,
            ipv6Egress: undefined,
            replicas: undefined,
            limits: undefined,
            port,
            dnsName: `${dnsPrefix}.railway.internal`,
            rpcToken: Redacted.make(plainEnvValue(news.rpcToken) ?? ""),
            url: undefined,
            domain: undefined,
            domainId: undefined,
            deploymentId: undefined,
            code: { hash: "" },
          } satisfies Function["Attributes"];
        }),

        reconcile: Effect.fn(function* ({ id, fqn, news, olds, output, bindings }) {
          const props = news;
          const projectId = projectIdOf(props.project) ?? output?.projectId;
          if (projectId === undefined) {
            return yield* new FunctionProjectRequired({
              message: "Function requires a resolved Railway.Project",
            });
          }
          const environmentId =
            environmentIdOf(props.environment) ??
            environmentIdOf(props.project) ??
            output?.environmentId;
          if (environmentId === undefined) {
            return yield* new FunctionProjectRequired({
              message:
                "Function requires a Railway environment (pass environment or a Project with environmentId)",
            });
          }
          const name = yield* resolveName(id, props.name, output?.name);
          yield* validateServiceLimits(props.limits);
          const bound = collectBindingState(bindings ?? []);
          yield* assertHostDisk({ name, mounts: bound.mounts });
          yield* assertReplicaCount({ name, replicas: props.replicas });
          if (bound.mounts.length > 0 && props.replicas !== undefined) {
            yield* assertSingleReplica({
              name,
              serviceId: output?.serviceId,
              replicas: props.replicas,
              regions: props.region !== undefined ? [props.region] : [],
            });
          }
          const program = hostedProgramProps(
            props,
            props.port ?? (props.main !== undefined ? DEFAULT_PORT : undefined),
          );
          let startCommand: string;
          let codeHash: string;
          let upload: { main: string; module: string } | undefined;
          if (program !== undefined) {
            const bundled = yield* hosted.bundleToSource(program);
            codeHash = bundled.hash;
            startCommand = yield* encodeStartCommand(bundled.source);
            if (startCommand.length > FUNCTION_MAX_BYTES) {
              const loader = yield* encodeStartCommand(bundled.upload.source);
              startCommand = yield* assertStartCommandFits(loader);
              upload = { main: program.main, module: bundled.upload.module };
            }
          } else {
            const source = yield* resolveSource(props);
            codeHash = yield* hashSource(source);
            const encoded = yield* encodeStartCommand(source);
            startCommand = yield* assertStartCommandFits(encoded);
          }
          const image = yield* latestRuntimeImage();
          // Effect-native Functions listen on PORT (canvas default 3000).
          // Pin PORT and the generated domain's targetPort together so
          // private-mesh RPC and public HTTP hit the same listener.
          const port = program !== undefined ? (props.port ?? DEFAULT_PORT) : props.port;
          const rpcToken = plainEnvValue(props.rpcToken) ?? plainEnvValue(output?.rpcToken) ?? "";
          const env = {
            ...bound.env,
            ...(program !== undefined ? hosted.alchemyEnv : {}),
            ...(port !== undefined ? { PORT: String(port) } : {}),
            ...toEnvVariables(props.env),
            [RPC_TOKEN_ENV]: rpcToken.length > 0 ? Redacted.make(rpcToken) : rpcToken,
          };

          const owned = {
            kind: "service",
            environmentId,
            name,
            creator: { fqn, userGiven: props.name !== undefined },
          } as const;
          const reconcile = { output, olds };
          const resolveExisting = Effect.fnUntraced(function* (candidate: CloudService) {
            let attachSibling = false;
            if (props.name !== undefined && matchesAlchemyPhysicalName(candidate.name)) {
              const existingInstance = yield* getInstance(environmentId, candidate.id);
              attachSibling = existingInstance === undefined;
            }
            return yield* resolveRacedCreate(candidate, {
              target: owned,
              generated:
                (props.name === undefined && matchesAlchemyPhysicalName(candidate.name)) ||
                attachSibling,
              projectId,
              resourceType: "Railway.Function",
              logicalId: id,
              reconcile,
            });
          });
          const { current, existed, previousName } = yield* ownership.withCreateClaim(
            { ...owned, id: output?.serviceId },
            reconcile,
            findByName(projectId, name).pipe(Effect.map((found) => found !== undefined)),
          )(
            Effect.gen(function* () {
              let found: CloudService | undefined =
                output?.serviceId !== undefined && output.serviceId.length > 0
                  ? yield* getById(output.serviceId)
                  : undefined;
              if (found === undefined) {
                if (!output?.serviceId) {
                  const byName = yield* findByName(projectId, name);
                  if (byName !== undefined) {
                    found = yield* resolveExisting(byName);
                  }
                }
              }

              const alreadyExisted = found !== undefined;
              if (found === undefined) {
                const attemptCreate = serviceCreate({
                  projectId,
                  environmentId,
                  name,
                  source: { image },
                }).pipe(
                  Effect.catchTag("RailwayNameTaken", (error) =>
                    findByName(projectId, name).pipe(
                      Effect.repeat({
                        schedule: Schedule.spaced("2 seconds"),
                        until: (existing) => existing !== undefined,
                        times: 5,
                      }),
                      Effect.flatMap(
                        Effect.fnUntraced(function* (existing) {
                          if (existing === undefined) return yield* error;
                          return yield* resolveExisting(existing);
                        }),
                      ),
                    ),
                  ),
                );
                found = yield* attemptCreate.pipe(
                  // Concurrent same-name creates can fail with RailwayRequestProcessingError, and a
                  // dropped connection raises RailwayNoResponse (or a statusless
                  // GraphQLTransportError); read back before retrying once.
                  Effect.catchIf(
                    (error) =>
                      error._tag === "RailwayRequestProcessingError" || isNoResponse(error),
                    Effect.fnUntraced(function* () {
                      const existing = yield* findByName(projectId, name).pipe(
                        Effect.repeat({
                          schedule: Schedule.spaced("1 second"),
                          until: (row) => row !== undefined,
                          times: 3,
                        }),
                      );
                      if (existing === undefined) return yield* attemptCreate;
                      return yield* resolveExisting(existing);
                    }),
                  ),
                );
              }
              if (found === undefined || isGoneService(found)) {
                return yield* new FunctionNotCreated({ resourceName: name, projectId });
              }
              const previousName = found.name;
              if (found.name !== name) {
                yield* ownership.beforeRename(
                  { ...owned, name: found.name, id: found.id },
                  reconcile,
                );
                found = yield* serviceUpdate(found.id, name);
              }
              return { current: found, existed: alreadyExisted, previousName };
            }),
          );

          yield* ownership.afterCreate({ ...owned, id: output?.serviceId }, current.id, reconcile);

          // The service instance must exist in this environment before a
          // domain can be generated.
          let instance = existed
            ? yield* ensureInstance(environmentId, current.id, image)
            : ((yield* waitForInstance(environmentId, current.id)) ??
              (yield* ensureInstance(environmentId, current.id, image)));

          // Domain before PORT — Railway refuses serviceDomainCreate on a
          // service that already has PORT set ("please try again").
          let domain: ServiceDomainRecord | undefined;
          if (wantsHttp(props)) {
            domain = yield* ensureServiceDomain({
              projectId,
              environmentId,
              serviceId: current.id,
              domainId: output?.domainId ?? null,
            });
          } else {
            yield* deleteOwnedServiceDomain({
              projectId,
              environmentId,
              serviceId: current.id,
              domainId: output?.domainId,
              domain: output?.domain,
            });
          }
          if (
            bound.mounts.length > 0 ||
            (existed && props.replicas !== undefined && props.replicas > 1)
          ) {
            const attached = yield* listServiceVolumes(environmentId, projectId, current.id);
            yield* assertHostDisk({
              name,
              mounts: [
                ...bound.mounts,
                ...attached
                  .filter((row) => !bound.mounts.some((mount) => mount.volumeId === row.volumeId))
                  .map((row) => ({ volumeId: row.volumeId, path: row.mountPath })),
              ],
            });
            if (
              props.replicas !== undefined &&
              props.replicas > 1 &&
              bound.mounts.length === 0 &&
              attached.length > 0
            ) {
              yield* assertSingleReplica({
                name,
                serviceId: current.id,
                replicas: props.replicas,
                regions: props.region !== undefined ? [props.region] : [],
              });
            }
          }
          let needsDeploy = false;

          // Railway's switch before this reconcile changes it: an omitted `tracing` keeps it,
          // and exporter settings written while it was on are ours to remove.
          const observedTracing = instance?.tracingEnabled ?? undefined;
          let knownConfig: { readonly config: EnvironmentConfig | undefined } | undefined;
          const instanceDelta = instanceSettingsDelta({
            instance,
            sourceImage: image,
            startCommand,
            props,
            olds,
          });
          if (instanceDelta !== undefined) {
            yield* withEnvironmentConfigLock(
              environmentId,
              serviceInstanceUpdate(environmentId, current.id, instanceDelta),
            );
            needsDeploy = true;
          }

          // Pin `deploy.multiRegionConfig` before the build, then again after,
          // in case the deploy wrote the workspace default back.
          const serviceId = current.id;
          const placeRegion = (currentKnownConfig?: {
            readonly config: EnvironmentConfig | undefined;
          }) =>
            syncServicePlacement({
              environmentId,
              projectId,
              serviceId,
              region: props.region,
              replicas: props.replicas,
              legacy: instance?.region,
              fallbackReplicas: instance?.numReplicas,
              knownConfig: currentKnownConfig,
            });
          const prePlaced =
            props.region !== undefined || props.replicas !== undefined
              ? yield* placeRegion(knownConfig)
              : undefined;
          if (prePlaced !== undefined) {
            knownConfig = { config: prePlaced.config };
            if (prePlaced.patched && upload !== undefined) needsDeploy = true;
          }
          const placeIpv6Egress = (
            currentKnownConfig?: {
              readonly config: EnvironmentConfig | undefined;
            },
            skipDeploys?: boolean,
          ) =>
            syncServiceIpv6Egress({
              environmentId,
              projectId,
              serviceId,
              enabled: props.ipv6Egress,
              knownConfig: currentKnownConfig,
              skipDeploys,
            });
          if (props.ipv6Egress !== undefined) {
            const preIpv6 = yield* placeIpv6Egress(knownConfig);
            knownConfig = preIpv6.knownConfig;
            if (preIpv6.changed) needsDeploy = true;
          }

          if (props.limits !== undefined) {
            const limitsSync = yield* syncServiceLimits({
              environmentId,
              projectId,
              serviceId: current.id,
              limits: props.limits,
              knownConfig,
            });
            knownConfig = limitsSync.knownConfig;
            if (limitsSync.changed) needsDeploy = true;
          }

          const tracingVars = managedTracingEnv({
            next: props.tracing,
            previous: olds?.tracing,
            observed: observedTracing,
          });
          const envChanged = yield* syncEnv({
            projectId,
            environmentId,
            serviceId: current.id,
            desired: {
              ...tracingVars.desired,
              ...env,
            },
            previous: {
              ...(olds?.port !== undefined || olds?.main !== undefined ? { PORT: "" } : {}),
              ...(olds?.main !== undefined ? hosted.alchemyEnv : {}),
              ...Object.fromEntries((output?.boundEnvKeys ?? []).map((name) => [name, ""])),
              ...tracingVars.previous,
              ...toEnvRecord(olds?.env),
            },
          });
          if (envChanged) {
            needsDeploy = true;
            knownConfig = undefined;
          }

          if (domain !== undefined && port !== undefined) {
            const previousPort = domain.targetPort;
            domain = yield* syncServiceDomainTargetPort(domain, port);
            if (domain.targetPort !== previousPort) {
              knownConfig = undefined;
            }
          }

          if (bound.mounts.length > 0) {
            const placed = yield* readServiceReplicas({
              environmentId,
              projectId,
              serviceId: current.id,
              fallback: instance?.numReplicas,
              config: knownConfig?.config ?? prePlaced?.config,
            });
            yield* assertSingleReplica({
              name,
              serviceId: current.id,
              ...placed,
            });
          }

          let mountAdopt = false;
          if (bound.mounts.length > 0) {
            mountAdopt = yield* ownership.resolveAdopt(fqn);
          }
          const mountsChanged = yield* syncMounts({
            environmentId,
            projectId,
            serviceId: current.id,
            mounts: bound.mounts,
            resourceType: "Railway.Function",
            adopt: mountAdopt,
          });
          if (mountsChanged) {
            knownConfig = undefined;
            if (upload !== undefined) needsDeploy = true;
          }

          let watchedDeploymentId: string | undefined;
          let uploadedTarball:
            | { readonly tarball: Uint8Array; readonly message: string }
            | undefined;
          const ensureUploadedTarball = (spec: NonNullable<typeof upload>) =>
            Effect.gen(function* () {
              if (uploadedTarball !== undefined) return uploadedTarball;
              const tarball = yield* packUpload({
                id,
                main: spec.main,
                image,
                module: spec.module,
              });
              uploadedTarball = { tarball, message: uploadMessage(id, codeHash) };
              return uploadedTarball;
            });
          if (upload !== undefined) {
            const latest = instance?.latestDeployment;
            const message = uploadMessage(id, codeHash);
            // A changed setting or variable needs a new upload: a plain redeploy runs the
            // runtime image without the uploaded code, and an earlier upload of the same
            // code predates the change.
            const needsUpload =
              needsDeploy || codeHash !== output?.code.hash || !deployReady(latest?.status);
            const queuedUpload =
              needsUpload && !needsDeploy ? queuedUploadOf(latest, message) : undefined;
            if (queuedUpload !== undefined) {
              watchedDeploymentId = queuedUpload;
            }
            if (needsUpload && queuedUpload === undefined) {
              const packed = yield* ensureUploadedTarball(upload);
              const uploaded = yield* uploadDeployTarball({
                projectId,
                environmentId,
                serviceId: current.id,
                tarball: packed.tarball,
                message: packed.message,
              });
              watchedDeploymentId = uploaded.deploymentId;
            }
          } else if (
            needsDeploy ||
            instance?.latestDeployment == null ||
            (existed && deployFailed(instance.latestDeployment.status))
          ) {
            const currentInstance = (yield* getInstance(environmentId, current.id)) ?? instance;
            const priorDeploymentId = currentInstance?.latestDeployment?.id;
            watchedDeploymentId = yield* deployInstanceIdempotently(
              environmentId,
              current.id,
              priorDeploymentId,
            );
          }

          if (watchedDeploymentId !== undefined || needsDeploy) {
            knownConfig = undefined;
          }

          const waitRetryingRemoved = (deploymentId: string | undefined) => {
            const wait = (targetDeploymentId: string | undefined) =>
              waitForDeployment({
                environmentId,
                serviceId: current.id,
                deploymentId: targetDeploymentId,
                uploaded: upload !== undefined,
              });
            return wait(deploymentId).pipe(
              Effect.catchTag("Railway.FunctionDeployFailed", (error) =>
                Effect.gen(function* () {
                  if (
                    error.status !== "REMOVED" ||
                    upload === undefined ||
                    deploymentId === undefined
                  ) {
                    return yield* error;
                  }
                  // Setting `source.image` or `placeRegion` queues a delayed bare-image
                  // patch deployment that can supersede an in-flight `/up` deploy.
                  const latestId = (yield* getInstance(environmentId, current.id))?.latestDeployment
                    ?.id;
                  if (latestId === undefined || latestId === deploymentId) {
                    return yield* error;
                  }
                  const packed = yield* ensureUploadedTarball(upload);
                  const retried = yield* uploadDeployTarball({
                    projectId,
                    environmentId,
                    serviceId: current.id,
                    tarball: packed.tarball,
                    message: packed.message,
                  });
                  watchedDeploymentId = retried.deploymentId;
                  return yield* wait(retried.deploymentId);
                }),
              ),
            );
          };

          // Cron-only Functions sleep until the schedule. Waiting for
          // SUCCESS queues behind sibling Docker builds and can sit in
          // QUEUED/BUILDING for the full retry budget.
          if (wantsHttp(props) || props.cronSchedule === undefined) {
            const waited = yield* waitRetryingRemoved(watchedDeploymentId);
            instance = waited.instance;
            watchedDeploymentId = waited.deploymentId;
          } else {
            instance = (yield* getInstance(environmentId, current.id)) ?? instance;
            const latest = instance?.latestDeployment;
            const status = latest?.status;
            if (
              status !== undefined &&
              deployFailed(status) &&
              (watchedDeploymentId === undefined || latest?.id === watchedDeploymentId)
            ) {
              const logs = yield* fetchDeployLogs(latest?.id);
              return yield* new FunctionDeployFailed({
                serviceId: current.id,
                status,
                deploymentId: latest?.id,
                logs,
              });
            }
          }

          const pinned = yield* placeRegion(knownConfig);
          const postIpv6 =
            props.ipv6Egress !== undefined
              ? yield* placeIpv6Egress({ config: pinned.config }, upload !== undefined)
              : undefined;
          const finalConfig = postIpv6?.knownConfig?.config ?? pinned.config;
          const rawIpv6Egress =
            finalConfig !== undefined
              ? yield* serviceIpv6Egress(finalConfig, current.id).pipe(
                  Effect.catchTag("SchemaError", () => Effect.succeedNone),
                )
              : Option.none<boolean>();
          const ipv6Egress = Option.getOrUndefined(rawIpv6Egress);
          const limits =
            finalConfig !== undefined
              ? yield* serviceLimits(finalConfig, current.id).pipe(
                  Effect.catchTag("SchemaError", () => Effect.succeed(undefined)),
                )
              : undefined;

          const postPatched = pinned.patched || postIpv6?.changed === true;
          const settled = yield* getInstance(environmentId, current.id);
          const latestId = settled?.latestDeployment?.id;
          const superseded =
            latestId !== undefined &&
            latestId !== instance?.latestDeployment?.id &&
            latestId !== watchedDeploymentId;
          if (postPatched || superseded) {
            if (upload !== undefined) {
              const packed = yield* ensureUploadedTarball(upload);
              const reuploaded = yield* uploadDeployTarball({
                projectId,
                environmentId,
                serviceId: current.id,
                tarball: packed.tarball,
                message: packed.message,
              });
              watchedDeploymentId = reuploaded.deploymentId;
              if (wantsHttp(props) || props.cronSchedule === undefined) {
                const waited = yield* waitRetryingRemoved(reuploaded.deploymentId);
                instance = waited.instance;
                watchedDeploymentId = waited.deploymentId;
              } else {
                const refreshed = yield* getInstance(environmentId, current.id);
                if (refreshed !== undefined) instance = refreshed;
              }
            } else if (superseded && (wantsHttp(props) || props.cronSchedule === undefined)) {
              const waited = yield* waitForDeployment({
                environmentId,
                serviceId: current.id,
                deploymentId: latestId,
                uploaded: false,
              });
              instance = waited.instance;
              watchedDeploymentId = waited.deploymentId;
            } else if (settled !== undefined) {
              instance = settled;
              if (superseded) watchedDeploymentId = latestId;
            }
          } else if (settled !== undefined) {
            instance = settled;
          }

          yield* failIfInstanceCrashed({
            instance,
            deploymentId: watchedDeploymentId,
            serviceId: current.id,
            environmentId,
          });

          const privateHost =
            bound.privateEndpoint !== undefined
              ? `${bound.privateEndpoint ?? current.name}.railway.internal`
              : yield* observePrivateHost(
                  environmentId,
                  current.id,
                  current.name,
                  postPatched || superseded ? undefined : finalConfig,
                  { known: !(postPatched || superseded), projectId },
                );

          const attrs = toAttrs({
            service: current,
            privateHost,
            instance,
            domain,
            projectId,
            environmentId,
            image,
            port,
            codeHash,
            rpcToken,
            region: pinned.region,
            replicas: pinned.replicas,
            ipv6Egress,
            limits,
            boundEnvKeys: Object.keys(bound.env),
          });
          yield* ownership.releasePreviousNames(owned, [
            previousName,
            output !== undefined && output.serviceId.length > 0 ? output.name : undefined,
          ]);
          return attrs;
        }),

        delete: Effect.fn(function* ({ fqn, output, force }) {
          const serviceId = output.serviceId;
          if (serviceId.length === 0) return;
          const owned = {
            kind: "service",
            environmentId: output.environmentId,
            name: output.name,
            id: serviceId,
            creator: { fqn },
          } as const;
          yield* ownership.beforeDelete(owned, {
            force,
            isGone: serviceInstanceGone(output.environmentId, serviceId),
          });
          yield* deleteServiceInEnvironment({
            serviceId,
            environmentId: output.environmentId,
            projectId: output.projectId,
            resourceType: "Function",
            resourceName: output.name,
          });
          yield* ownership.afterDelete(owned, { force });
        }),
      });
    }),
  );

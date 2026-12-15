import type { Builder, RestartPolicyType } from "@distilled.cloud/railway";
import type { HttpEffect } from "alchemy/Http";
import { Platform, type Main, type MainRpc, type PlatformProps } from "alchemy/Platform";
import type { LookupMethod, Resource } from "alchemy/Resource";
import type { ServerHost } from "alchemy/Runtime/ServerHost";
import * as Effect from "effect/Effect";
import type * as Redacted from "effect/Redacted";
import {
  createRailwayHostRuntimeContext,
  type ExtraFile,
  type RailwayBuildOptions,
  type RailwayHostRuntimeContext,
} from "./hosted.ts";
import type { EdgeRule } from "./internal/serviceEdge.ts";
import type { RegistryCredentials } from "./internal/serviceRegistryCredentials.ts";
import type { ObservedServiceWebsite, ServiceWebsiteConfig } from "./internal/serviceWebsite.ts";
import type { ServiceBinding } from "./MountVolume.ts";
import type { Project, ProjectRef } from "./Project.ts";
import type { Providers } from "./Providers.ts";
import { serveRailwayRpc } from "./rpc-server.ts";
import { mintRpcToken } from "./rpc-token.ts";
import type { ImageUpdates, ObservedImageUpdates } from "./ServiceImageUpdates.ts";
import type { ServiceLimits, ServiceLimitsInput } from "./ServiceLimits.ts";

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Project(...)` and `Project(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

export type {
  ExtraFile,
  RailwayBuildOptions,
  RegistryCredentials,
  ServiceLimits,
  ServiceLimitsInput,
};
export type {
  ImageUpdates,
  ImageUpdateTagMode,
  ImageUpdateType,
  ImageUpdateWindow,
  ObservedImageUpdates,
} from "./ServiceImageUpdates.ts";
export type { ObservedServiceWebsite, ServiceWebsiteConfig } from "./internal/serviceWebsite.ts";

/**
 * Whether `Railway.Service` creates and manages a generated `*.up.railway.app`
 * domain, or adopts an existing generated domain on the service.
 */
export type ServicePublicDomain =
  | boolean
  | {
      /**
       * Existing generated `*.up.railway.app` hostname to adopt (failing with
       * `AdoptedServiceDomainNotFound` if the service does not have it), or `true` to
       * adopt the service's current generated domain (creating a new one if it
       * has none).
       */
      readonly adopt: string | true;
    };

/**
 * Environment identity a Service is deployed into. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`,
 * or an `{ environmentId }` stub.
 */
export type ServiceEnvironment = {
  readonly environmentId: string;
};

export interface ServiceProps extends PlatformProps {
  /**
   * Parent Railway Project. Accepts a `Railway.Project` or an Effect
   * that produces one. Changing the Project replaces the Service.
   * Also accepts a {@link ProjectRef} (`{ projectId, environmentId }`) for a
   * project made outside this stack.
   */
  project: Ref<Project | ProjectRef>;
  /**
   * Environment to deploy the service instance into. Accepts a
   * `Railway.Project` (primary environment), a `Railway.Environment`, or
   * `{ environmentId }`. Defaults to the project's primary environment, or the
   * supplied `ProjectRef.environmentId`. Creating a service creates an instance
   * only in that environment, leaving other environments in the project
   * untouched.
   *
   * :::caution[Changing environment replaces the Service]
   * The new Service is created first, then the old instance is deleted with its
   * deployments and variables. When an explicit `name` stays in the same
   * Project, the old Service is deleted first because Railway service names are
   * unique per Project.
   * :::
   */
  environment?: Ref<ServiceEnvironment>;
  /**
   * Module entrypoint bundled with rolldown and packed into a generated
   * Dockerfile. Railway builds that Dockerfile (`railway up`). Typically
   * `import.meta.url`. Mutually exclusive with the public-image path
   * (`image` without `main`). A content-hash change updates in place.
   */
  main?: string;
  /**
   * Local build context uploaded with Railway `up`. Paths are relative to the
   * initial working directory. Limited to a 32 MiB archive, 10,000 entries,
   * ASCII paths, and no symlinks; Docker ignore files apply. Requires a
   * Dockerfile unless {@link website} is set (Railpack builds a website
   * context without a Dockerfile).
   *
   * Railway accepts a BuildKit cache mount only when its id starts with
   * `s/<service id>-`, so Alchemy prefixes each `--mount=type=cache` id in the
   * uploaded Dockerfile. The file on disk is not changed. For a GitHub-repo
   * source, hardcode the prefixed id.
   */
  context?: string;
  /**
   * Docker image Railway should run.
   *
   * When `main` is omitted this is `source.image` (e.g.
   * `hashicorp/http-echo`). When `main` is set this is the generated
   * Dockerfile's `FROM` (default `node:26-slim`).
   */
  image?: string;
  /**
   * Credentials for pulling a private {@link image} (for example a GHCR token
   * with `read:packages`). Railway never returns plaintext credentials, so
   * Alchemy stores a salted `Redacted` SHA-256 fingerprint and writes them
   * only on create, adoption, or when they change.
   *
   * Only applies to a service that runs an `image` (without `main`, `context`,
   * or `repo`). Omit to leave existing Railway credentials alone; pass `null`
   * to clear them on Railway.
   *
   * @default unset (keeps existing Railway credentials)
   */
  registryCredentials?: RegistryCredentials | null;
  /**
   * Region the service runs in (`us-west2`, `europe-west4-drams3a`, …).
   * Railway places replicas with `deploy.multiRegionConfig`. Omit this
   * and the current placement is left alone (the workspace default on
   * first create). Updating it moves the replicas in place and keeps
   * the replica count.
   *
   * @default the current placement (workspace default on first create)
   */
  region?: string;
  /**
   * Number of replicas Railway runs in {@link region} (or in the region
   * the service already runs in). Railway load-balances requests across
   * them. A service with a mounted volume cannot scale past one replica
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
   * Port the process listens on. Written to `PORT` and used as the
   * generated domain's target port. Pass `5678` for
   * `hashicorp/http-echo`.
   *
   * @default 3000 for a `main` Service; unset otherwise
   */
  port?: number;
  /**
   * Whether to create and manage a generated `*.up.railway.app` domain.
   *
   * Pass `{ adopt: "api-production.up.railway.app" }` to adopt a specific
   * existing generated hostname (failing with `AdoptedServiceDomainNotFound` if
   * absent), or `{ adopt: true }` to adopt the service's current generated
   * domain (creating a new one if it has none). When `true` or omitted,
   * existing unowned generated or custom domains are neither claimed nor
   * removed.
   *
   * @default true
   */
  publicDomain?: ServicePublicDomain;
  /**
   * DNS label to claim for the generated domain, so its URL is
   * `https://{subdomain}.up.railway.app` and known before the service
   * exists. The label is global across Railway: a label another service
   * holds fails the deploy. Ignored when {@link publicDomain} is `false`.
   * @default the name Railway generates (`{name}-{environment}`)
   */
  subdomain?: string;
  /**
   * Additional environment variables. Merged after binding-injected
   * `env`. Upserted as service-scoped Railway variables with
   * `skipDeploys: true`; this Service owns the subsequent deploy.
   *
   * Strings (including `""`) are written verbatim, `Redacted` values are
   * unwrapped, and other values are JSON-encoded. `undefined` and `null`
   * values are left out, removing a previously set variable.
   */
  env?: Record<string, any>;
  /**
   * Private-mesh RPC token. Minted by a child `Alchemy.Random`
   * (`{logicalId}RpcToken`) and persisted in state. Set automatically for
   * a `main` program; other Services serve no RPC and get none.
   */
  rpcToken?: Redacted.Redacted<string>;
  /**
   * Bundler configuration for `main`: rolldown `input`/`output`
   * overrides, plus `install` for packages that must ship as real
   * `node_modules` (see {@link RailwayBuildOptions}).
   */
  build?: RailwayBuildOptions;
  /**
   * Extra files/directories copied into `/app` in the generated
   * Dockerfile (`COPY dest /app/dest`). Website composites use this to
   * bake the framework `clientDirectory` (or Next.js `.next`) so asset
   * changes rebuild on Railway.
   */
  extraFiles?: ReadonlyArray<ExtraFile>;
  /**
   * Named export to load from `main`.
   *
   * @default "default"
   */
  handler?: string;
  /**
   * Service name. Unique per Project. If omitted, a unique name is
   * generated from the stack, stage and logical ID. Changing it updates
   * in place and keeps the original private hostname.
   */
  name?: string;
  /**
   * GitHub repository (`owner/repo`). Syncs `serviceInstanceUpdate.source.repo`.
   * Mutually exclusive with the public-image and `main` paths. Requires a
   * GitHub connection on the account. On a new service, Alchemy configures
   * settings, variables, domains, mounts, and {@link branch} before attaching
   * `repo` so the first deployment builds with them. The build is started but
   * not awaited, so a failed build does not fail the deploy.
   */
  repo?: string;
  /**
   * GitHub branch for {@link repo}, synced onto the deployment trigger before
   * attaching {@link repo} on a new service.
   */
  branch?: string;
  /**
   * "Wait for CI": hold each deployment of a GitHub-sourced service in
   * `WAITING` until every GitHub Actions check suite on the commit has
   * finished, and skip it if one fails (`source.checkSuites` in the
   * environment config). Omit to leave the current Railway setting
   * unchanged. Needs a GitHub workflow that runs on `push`.
   *
   * A new service's first deployment starts when the repo is attached,
   * before this is written, so it does not wait for CI.
   *
   * Only applies to a {@link repo} service. Setting it on an `image`,
   * `main` or `context` service fails with `ServiceSourceInvalid` before
   * any change is made.
   *
   * @see https://docs.railway.com/deployments/github-autodeploys#wait-for-ci
   */
  waitForChecks?: boolean;
  /**
   * Monorepo subdirectory Railway builds from (`rootDirectory`).
   * When unset, the current setting is kept.
   */
  rootDirectory?: string;
  /**
   * Build command (`pnpm build`). Distinct from hosted
   * {@link RailwayBuildOptions} (`build.install`). When unset, the current
   * setting is kept.
   */
  buildCommand?: string;
  /**
   * Pre-deploy step Railway runs after the image build and before
   * start (migrations, seed). Omit to leave the current Railway setting
   * unchanged. Pass `{ command: null }` to clear it.
   *
   * @see https://docs.railway.com/deployments/pre-deploy-command
   */
  preDeploy?: {
    /**
     * Shell command Railway executes in a separate container after
     * build and before start. Must exit 0 or the deployment fails.
     * Pass `null` to clear it.
     */
    command: string | null;
    /**
     * Seconds the pre-deploy command may run before the deployment fails, from 1 to
     * 3600. Without a limit a hanging command holds the deployment in progress.
     * When unset, the current setting is kept; `null` clears it. A value out of
     * range fails with `Railway.ServicePreDeployTimeoutInvalid`.
     *
     * @see https://docs.railway.com/deployments/pre-deploy-command#pre-deploy-timeout
     */
    timeoutSeconds?: number | null;
  };
  /**
   * Start command (`pnpm start`). When unset, the current setting is kept.
   * Pass `null` to clear one the service has, so it runs its image's own command.
   */
  startCommand?: string | null;
  /**
   * HTTP healthcheck path (`/health`). Synced via
   * `serviceInstanceUpdate.healthcheckPath`. Alias of {@link healthcheck}
   * (Railway IaC `healthcheck: "/health"`). Pass `null` for a service that
   * serves no HTTP, so Railway marks it live once it starts.
   *
   * Railway fails a deployment whose process never answers the healthcheck.
   * Without one, Railway reports `SUCCESS` even when the container exits, and the
   * crash is visible only under `NEVER` (see {@link restartPolicyType}).
   *
   * A `main` Service gets `/health`, which its generated server answers. Moving
   * away from `main` clears it unless you set one.
   *
   * @default "/health" for a `main` Service; unset otherwise
   */
  healthcheckPath?: string | null;
  /**
   * HTTP healthcheck path. Same as {@link healthcheckPath}; matches
   * Railway IaC `healthcheck`. Pass `null` to clear a healthcheck or disable
   * the default `/health` on a `main` Service.
   */
  healthcheck?: string | null;
  /**
   * Healthcheck timeout in seconds. Cleared when a Service moves away from `main`.
   * A deploy waits at least 600 seconds (or 240 seconds plus this timeout when
   * larger) before it fails with `Railway.ServiceDeployPending`.
   *
   * @default 300 for a `main` Service; unset otherwise
   */
  healthcheckTimeout?: number;
  /**
   * Cron expression in UTC. When unset, the current schedule is kept; removing a
   * previously declared `cronSchedule` clears it. Railway requires at least 5
   * minutes between any two runs, also across the hour: `*\/5 * * * *` is valid,
   * `*\/7 * * * *` is not.
   */
  cronSchedule?: string;
  /**
   * Restart policy (`ALWAYS`, `NEVER`, `ON_FAILURE`). When unset, the current
   * setting is kept.
   *
   * Railway reports `SUCCESS` even when the container exits with an error. Under
   * `NEVER` a crash within about 15 seconds fails the deploy; an exit 0 is fine.
   * Under `ON_FAILURE` and `ALWAYS` Railway restarts the container, so a crash at
   * start is invisible. Set {@link healthcheckPath} to catch it.
   *
   * @default "ON_FAILURE"
   */
  restartPolicyType?: RestartPolicyType;
  /** Max retries under `ON_FAILURE`. When unset, the current setting is kept. */
  restartPolicyMaxRetries?: number;
  /**
   * Seconds to drain a replica before it stops. When unset, the current setting
   * is kept.
   */
  drainingSeconds?: number;
  /**
   * Seconds a new replica overlaps the old one. When unset, the current setting is
   * kept.
   */
  overlapSeconds?: number;
  /** Sleep the application when idle. When unset, the current setting is kept. */
  sleepApplication?: boolean;
  /**
   * Whether the service may make outbound IPv6 connections. Written to
   * `deploy.ipv6EgressEnabled` through `environmentPatchCommit`. Omit it
   * and the current Railway setting is left alone.
   */
  ipv6Egress?: boolean;
  /**
   * Auto-deploy toggle (`serviceInstanceAutoDeployUpdate`): redeploy on
   * new commits or image pushes. This is not the image update policy; to
   * choose which image versions Railway takes and when, use
   * {@link imageUpdates}.
   */
  autoUpdates?: boolean;
  /**
   * Image update policy (`source.autoUpdates`): which new versions of
   * {@link image} Railway takes, how it compares tags, and the weekly UTC
   * windows in which it may apply them. This is not the auto-deploy toggle;
   * that is {@link autoUpdates}.
   *
   * Only for a service that runs a public image (`image` without `main`,
   * `context` or `repo`); any other source fails with
   * `Railway.ServiceSourceInvalid`. Railway supports it only for Docker
   * Hub and GHCR images.
   *
   * Omit to leave the current policy alone. Fields you set are converged;
   * fields you leave out keep Railway's value. To clear a schedule (apply
   * updates at any time) pass `schedule: []`. Changing the policy does not
   * redeploy the service.
   */
  imageUpdates?: ImageUpdates;
  /**
   * Dockerfile path relative to {@link rootDirectory}, or to {@link context}
   * for a local context.
   * @default "Dockerfile"
   */
  dockerfilePath?: string;
  /**
   * Builder (`RAILPACK`, `NIXPACKS`, `HEROKU`, `PAKETO`). When unset, the current
   * setting is kept.
   */
  builder?: Builder;
  /**
   * Git watch patterns that trigger a rebuild. When unset, the current setting is
   * kept.
   */
  watchPatterns?: string[];
  /**
   * Railway tracing. `true` turns on **Traced**, `{ autoInstrumentation: true }`
   * also turns on eBPF auto-instrumentation, and `false` turns both off. When
   * unset, the current setting is kept.
   *
   * With tracing on, Railway adds `OTEL_EXPORTER_OTLP_*` and `OTEL_SERVICE_NAME`
   * on the next deploy. Alchemy sets the metrics and logs exporters to `none`
   * because the receiver accepts traces only. An Effect-native program exports
   * its spans there. Setting `OTEL_EXPORTER_OTLP_ENDPOINT` yourself stops Railway
   * adding its variables.
   */
  tracing?: boolean | { autoInstrumentation?: boolean };
  /**
   * Rules Railway applies at its edge, in priority order: block, allow,
   * challenge, redirect or override caching. They apply to every domain of the
   * service, so it needs a public domain. An invalid ruleset fails with
   * `Railway.ServiceEdgeRulesInvalid` and leaves existing edge rules unchanged. Omit to leave
   * existing rules alone; pass `[]` or `null` to clear them on Railway.
   *
   * @default unset (keeps existing Railway rules)
   * @see https://docs.railway.com/networking/edge-rules
   */
  edgeRules?: EdgeRule[] | null;
  /**
   * Railway Website configuration (`services[id].website` in environment
   * config). Setting an object enables Railway Website hosting
   * (`kind: "WEBSITE"`, one-way upgrade for existing services) so Railpack
   * builds can publish a static release from `website.static` directly to
   * Railway's edge with zero running containers, or set `static: false` to run
   * a server. Invalid `static` or `fallback` paths, or setting `website` on an
   * image-backed service (`image` without `main`, `context`, or `repo`), fail
   * with `Railway.ServiceWebsiteInvalid` before any cloud write.
   *
   * Omit to leave the current Railway website configuration alone; pass `null`
   * to clear `services[id].website` (the service's `WEBSITE` kind stays intact
   * because Railway rejects downgrading a Website back to an ordinary service).
   *
   * @default unset (keeps existing Railway website configuration)
   */
  website?: ServiceWebsiteConfig | null;
}

export type {
  EdgeRule,
  EdgeRuleAction,
  EdgeRuleCondition,
  EdgeRuleDiagnostic,
  EdgeRuleExpression,
} from "./internal/serviceEdge.ts";

export type Service = Resource<
  "Railway.Service",
  ServiceProps,
  {
    /** Railway service id. */
    serviceId: string;
    /** Physical service name (unique per project). */
    name: string;
    /** Parent Railway project id. */
    projectId: string;
    /** Environment the instance is deployed in. */
    environmentId: string;
    /** Observed `source.image`, if set. */
    image: string | undefined;
    /** Observed `source.repo` (`owner/repo`), if set. */
    repo: string | undefined;
    /** Observed healthcheck path. */
    healthcheckPath: string | undefined;
    /** Observed healthcheck timeout in seconds. */
    healthcheckTimeout: number | undefined;
    /** Observed replica count, across every region. */
    replicas: number | undefined;
    /** Observed per-replica resource limits, if any are set. */
    limits: ServiceLimits | undefined;
    /** Observed build command. */
    buildCommand: string | undefined;
    /** Observed start command. */
    startCommand: string | undefined;
    /** Observed cron schedule. */
    cronSchedule: string | undefined;
    /** Observed root directory. */
    rootDirectory: string | undefined;
    /**
     * Region the service is placed in. Set when
     * `deploy.multiRegionConfig` has replicas in exactly one region.
     */
    region: string | undefined;
    /**
     * Observed `deploy.ipv6EgressEnabled`. `undefined` when Railway has
     * not stored a value.
     */
    ipv6Egress: boolean | undefined;
    /**
     * Observed image update policy (`source.autoUpdates`), schedule sorted
     * by day and hour. `undefined` when Railway has none or when the
     * environment config could not be read.
     */
    imageUpdates: ObservedImageUpdates | undefined;
    /**
     * Observed "Wait for CI" (`source.checkSuites`) on a `repo` service.
     * `undefined` on non-repo services or when the environment config could
     * not be read.
     */
    waitForChecks: boolean | undefined;
    /**
     * Observed Railway Website configuration (`services[id].website`).
     * `undefined` when Railway has none or when the environment config could
     * not be read.
     */
    website: ObservedServiceWebsite | undefined;
    /** Salted SHA-256 fingerprint of the last `registryCredentials` written. */
    registryCredentialsDigest: Redacted.Redacted<string> | undefined;
    /** Port published on the generated service domain. */
    port: number | undefined;
    /** Public `https://{domain}` URL (`*.up.railway.app`). */
    url: string | undefined;
    /** Generated Railway service domain hostname. */
    domain: string | undefined;
    /**
     * Internal DNS name on the default private mesh
     * (`{endpoint}.railway.internal`).
     */
    dnsName: string;
    /**
     * Shared token for private schemaless RPC. Value of the child
     * `Alchemy.Random` resource. Packed onto callers by `bindService` /
     * `bindFunction`; never send this to the public internet. Empty for a
     * Service without `main` or a looked-up service.
     */
    rpcToken: Redacted.Redacted<string>;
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
    /** Content hash of the bundled program (empty for public images and lookups). */
    code: {
      hash: string;
    };
  },
  ServiceBinding,
  Providers,
  ServiceLookup
>;

/**
 * How {@link Service.lookup} finds a service: by name in a project or by id. It
 * returns the instance in `environmentId`.
 */
export type ServiceLookup =
  | {
      /** Railway project id the service belongs to. */
      readonly projectId: string;
      /** Exact service name (unique per project). */
      readonly name: string;
      /**
       * Environment whose instance to return.
       * @default the project's primary environment
       */
      readonly environmentId?: string;
    }
  | {
      /** Railway service id. */
      readonly serviceId: string;
      /** Railway project id; when given, a service of another project does not match. */
      readonly projectId?: string;
      /**
       * Environment whose instance to return.
       * @default the project's primary environment
       */
      readonly environmentId?: string;
    };

export const isService = (value: unknown): value is Service =>
  typeof value === "object" &&
  value !== null &&
  (value as { Type?: string }).Type === "Railway.Service";

export type ServiceServices = ServerHost;

export type ServiceShape = Main<ServiceServices> & MainRpc<ServiceServices>;

export type ServiceRuntimeContext = RailwayHostRuntimeContext;

const createServiceRuntimeContext = (id: string): ServiceRuntimeContext => {
  const base = createRailwayHostRuntimeContext("Railway.Service")(id);
  const inner = base.serve;
  return Object.assign(base, {
    serve: ((handler, options) =>
      inner(
        (options?.shape === undefined
          ? handler
          : // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion -- the RPC server provides the request service at call time
            serveRailwayRpc(options.shape, handler as HttpEffect)) as typeof handler,
        options,
      )) as ServiceRuntimeContext["serve"],
  });
};

/**
 * A Railway.Service is a container in a Project. Point it at a public
 * image (`hashicorp/http-echo`) or an Effect program (`main`). Alchemy
 * stamps the name, creates a `*.up.railway.app` domain via
 * `serviceDomainCreate`, and deploys.
 *
 * @see https://docs.railway.com/guides/services
 *
 * ### Image service
 * Pass `image` without `main`. Railway pulls the image and runs it.
 * `url` is the generated `*.up.railway.app` hostname.
 *
 * **Example:** Public image
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 *   port: 5678,
 * });
 * ```
 *
 * :::caution[Changing `project` replaces the Service]
 * The Service is created in the new Project. The old Service is deleted.
 * :::
 *
 * ### Effect-native Service
 * A Service is a class. `main: import.meta.url` is the bundle
 * entrypoint. Alchemy bundles this file with Rolldown, generates a
 * Dockerfile (`FROM node:26-slim`), and uploads the context. Railway
 * builds the image. `build.install: ["pg"]` ships `pg` unbundled.
 *
 * **Example:** Class + Project + main
 * ```typescript
 * const Site = Railway.Project("Site");
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   {
 *     project: Site,
 *     main: import.meta.url,
 *     build: { install: ["pg"] },
 *   },
 *   Effect.gen(function* () {
 *     return {
 *       fetch: Effect.succeed(HttpServerResponse.text("hello")),
 *     };
 *   }),
 * ) {}
 * ```
 *
 * ### Local Docker context
 * `context` is a directory Railway builds with `up`. Mutually exclusive
 * with `image` (without `main`) and `repo`. Docker ignore files apply.
 *
 * **Example:** Upload a local Dockerfile
 * ```typescript
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   context: "./api",
 *   port: 80,
 * });
 * ```
 *
 * ### The public URL
 * Yield the Service in the Stack. `api.url` is
 * `https://{name}.up.railway.app`.
 *
 * **Example:** Stack output
 * ```typescript
 * export default Alchemy.Stack(
 *   "MyApp",
 *   { providers: Railway.providers(), state: Alchemy.localState() },
 *   Effect.gen(function* () {
 *     const api = yield* Api;
 *     return { url: api.url };
 *   }),
 * );
 * ```
 *
 * ### Private service
 * `publicDomain: false` skips the generated `*.up.railway.app` hostname.
 * `url` / `domain` stay unset. Reach it on the private mesh at
 * `{name}.railway.internal`. Unowned generated or custom domains are
 * left alone.
 *
 * **Example:** Private-only service
 * ```typescript
 * const worker = yield* Railway.Service("Worker", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 *   port: 5678,
 *   publicDomain: false,
 * });
 * ```
 *
 * **Example:** Adopt an existing generated domain
 * ```typescript
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 *   port: 5678,
 *   publicDomain: { adopt: "existing.up.railway.app" },
 * });
 * ```
 *
 * ### Pin a region
 * Omit `region` to leave placement alone. On first create that is the
 * workspace default. Updating `region` moves the replicas in place.
 *
 * **Example:** Region
 * ```typescript
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 *   port: 5678,
 *   region: "us-west2",
 * });
 * ```
 *
 * ### Private registry credentials
 * `registryCredentials` pulls a private `image` with a `username` and a
 * `Redacted` `password`. Omit it to leave stored credentials alone; pass
 * `null` to clear them on Railway.
 *
 * **Example:** Pull from GHCR with a token
 * ```typescript
 * const token = yield* Config.Redacted("GHCR_TOKEN");
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "ghcr.io/acme/api:1.4.0",
 *   registryCredentials: { username: "acme-bot", password: token },
 *   port: 3000,
 * });
 * ```
 *
 * ### Image update policy
 * `imageUpdates` sets which new versions of `image` Railway takes
 * (`source.autoUpdates`): `type` is `disabled`, `patch` or `minor`,
 * `tagMode` is `semver` or `sha`, and `schedule` lists the weekly UTC
 * windows (`day` 0 is Sunday, `endHour` is exclusive) in which Railway may
 * apply an update. It is separate from `autoUpdates`, the auto-deploy
 * toggle. Docker Hub and GHCR images only. Omit it to leave the policy as
 * it is.
 *
 * **Example:** Patch updates on Saturday mornings
 * ```typescript
 * const db = yield* Railway.Service("Db", {
 *   project: site,
 *   image: "ghcr.io/railwayapp-templates/postgres-ssl:18",
 *   imageUpdates: {
 *     type: "patch",
 *     tagMode: "semver",
 *     schedule: [{ day: 6, startHour: 2, endHour: 6 }],
 *   },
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
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 *   port: 5678,
 *   limits: { cpu: 1, memoryBytes: 4_000_000_000 },
 * });
 * ```
 *
 * ### Healthcheck
 * `healthcheckPath` (or `healthcheck`, matching Railway IaC) is the
 * HTTP path Railway probes. Railway load-balances public traffic
 * across whatever replicas are running.
 *
 * **Example:** Healthcheck
 * ```typescript
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 *   port: 5678,
 *   healthcheck: "/health",
 * });
 * ```
 *
 * :::caution[One volume per service]
 * Railway does not give each replica its own disk. A second volume
 * on one Service fails with `Railway.MultipleVolumes`.
 * :::
 *
 * ### GitHub source
 * `repo` + `branch` is the third source, next to `image` and `main`.
 * Railway must have GitHub connected to the account.
 *
 * **Example:** GitHub repo
 * ```typescript
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   repo: "acme/web",
 *   branch: "main",
 *   rootDirectory: "apps/api",
 *   buildCommand: "pnpm build",
 *   startCommand: "pnpm start",
 * });
 * ```
 *
 * ### Wait for CI
 * `waitForChecks` holds each GitHub deployment until the commit's GitHub
 * Actions checks pass. It applies to `repo` services only.
 *
 * **Example:** Deploy only green commits
 * ```typescript
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   repo: "acme/web",
 *   branch: "main",
 *   waitForChecks: true,
 * });
 * ```
 *
 * ### Start command
 * `startCommand` overrides the command Railway runs when the container
 * starts. Omit it to keep the current command, or pass `null` to clear an
 * existing start command back to the image's own default.
 *
 * **Example:** Clear a start command
 * ```typescript
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "ghcr.io/acme/api:1.2.0",
 *   port: 8080,
 *   startCommand: null,
 * });
 * ```
 *
 * ### Pre-deploy
 * Railway runs `preDeploy.command` after the image build and before
 * start — the same setting as the dashboard Pre-deploy Command.
 *
 * **Example:** Run migrations before traffic
 * ```typescript
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 *   preDeploy: { command: "bun --cwd apps/api migrate" },
 * });
 * ```
 *
 * **Example:** Fail a pre-deploy that runs longer than 5 minutes
 * ```typescript
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 *   preDeploy: { command: "bun --cwd apps/api migrate", timeoutSeconds: 300 },
 * });
 * ```
 *
 * ### Static website
 * `website` enables Railway Website hosting (`kind: "WEBSITE"`). Point
 * `context` (or `repo`) at a Railpack project that writes static files into
 * `website.static`, and Railway serves the release directly from its edge with
 * zero running containers. Pass `fallback: "index.html"` for SPA routing, or
 * `fallback: null` to return 404 on misses. Omit `website` to leave existing
 * configuration alone; pass `website: null` to clear `services[id].website`.
 *
 * **Example:** Static website from a local build context
 * ```typescript
 * const site = yield* Railway.Service("Docs", {
 *   project: siteProject,
 *   context: "./site",
 *   website: {
 *     static: "dist",
 *     fallback: "index.html",
 *   },
 * });
 * ```
 *
 * ### Edge rules
 * `edgeRules` handles matching requests at Railway's edge. Put narrow
 * exceptions at a lower `priority` than broad terminal rules.
 *
 * **Example:** Let an office network reach `/admin` and block everyone else
 * ```typescript
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "nginx:alpine",
 *   port: 80,
 *   edgeRules: [
 *     {
 *       description: "Allow office access to admin",
 *       priority: 10,
 *       if: {
 *         and: [
 *           { attr: "http.path", op: "matches", value: "/admin*" },
 *           { attr: "ipv4.src", op: "in", value: ["203.0.113.0/24"] },
 *         ],
 *       },
 *       then: { action: "allow" },
 *     },
 *     {
 *       description: "Block other admin requests",
 *       priority: 20,
 *       if: { attr: "http.path", op: "matches", value: "/admin*" },
 *       then: { action: "block", params: { status: 403, body: "Forbidden" } },
 *     },
 *   ],
 * });
 * ```
 *
 * ### IPv6 egress
 * `ipv6Egress` turns outbound IPv6 on or off for the service
 * (`deploy.ipv6EgressEnabled`). Omit it to leave the current setting.
 *
 * **Example:** Enable IPv6 egress
 * ```typescript
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 *   port: 5678,
 *   ipv6Egress: true,
 * });
 * ```
 *
 * ### Cron
 * `cronSchedule` runs the service on a cron expression.
 *
 * **Example:** Cron schedule
 * ```typescript
 * const worker = yield* Railway.Service("Worker", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 *   cronSchedule: "0 * * * *",
 * });
 * ```
 *
 * ### Tracing
 * `tracing: true` turns on Railway tracing. The Effect-native program's spans
 * show under the edge's request span on the project's **Traces** page.
 *
 * **Example:** Traced Service
 * ```typescript
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url, tracing: true },
 *   Effect.gen(function* () {
 *     return {
 *       fetch: Effect.succeed(HttpServerResponse.text("hello")).pipe(
 *         Effect.withSpan("hello"),
 *       ),
 *     };
 *   }),
 * ) {}
 * ```
 *
 * **Example:** Automatic instrumentation of an image
 * ```typescript
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 *   port: 5678,
 *   tracing: { autoInstrumentation: true },
 * });
 * ```
 *
 * ### Mount a disk
 * Bind {@link MountVolume} inside init. Provide {@link MountVolumeLive}.
 *
 * **Example:** Volume
 * ```typescript
 * const Site = Railway.Project("Site");
 * const Data = Railway.Volume("Data", { project: Site, mountPath: "/data" });
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url, port: 3000 },
 *   Effect.gen(function* () {
 *     const disk = yield* Railway.MountVolume(Data, { path: "/data" });
 *     return {
 *       fetch: Effect.succeed(HttpServerResponse.text(disk.path)),
 *     };
 *   }).pipe(Effect.provide(Railway.MountVolumeLive)),
 * ) {}
 * ```
 *
 * ### Schemaless RPC
 * Return methods next to `fetch`. Another Service or Function binds
 * this class and calls them over `{name}.railway.internal` with a
 * shared token. Public `*.up.railway.app` requests to `/__rpc__/*`
 * that reach the service get 401.
 *
 * **Example:** The Service (`query.ts`)
 * ```typescript
 * export const Site = Railway.Project("Site");
 *
 * export default class Query extends Railway.Service<Query>()(
 *   "Query",
 *   { project: Site, main: import.meta.url },
 *   Effect.gen(function* () {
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
 * export default class Api extends Railway.Function<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url },
 *   Effect.gen(function* () {
 *     const query = yield* Railway.bindService(Query);
 *     return {
 *       fetch: query
 *         .greet("sam")
 *         .pipe(Effect.map((greeting) => HttpServerResponse.text(greeting))),
 *     };
 *   }),
 * ) {}
 * ```
 *
 * ### Railway Infrastructure as Code ownership
 * Alchemy claims ownership of the Service's name under this stage's named
 * partial, `alchemy-<stack>-<stage>-<hash>`, so `railway config apply`
 * leaves it alone. A name another partial claims fails with
 * `Railway.OwnershipConflict`. An existing Service with no state, under a
 * foreign claim or a name Alchemy did not generate, is taken over only with
 * `--adopt` (or `adopt(true)`), which also moves the claim to this stage.
 * While it creates a Service under a `name` you give, the stage also
 * claims a placeholder address, `service.alchemy-pending-<fqnHash>-<nameHash>`, so the
 * next deploy after an interrupted create finds the service it left. Both
 * show in `railway config partials list`. Destroy releases them. Releasing
 * needs environment `ADMIN`: without it the claims stay, and the destroy
 * logs the `railway config partials release` command an admin can run.
 *
 * **Example:** Take over a Service another named partial made (with `adopt` from `alchemy/AdoptPolicy`)
 * ```typescript
 * const worker = yield* Railway.Service("Worker", {
 *   project: site,
 *   name: "worker",
 *   image: "ghcr.io/acme/worker:1",
 * }).pipe(adopt(true));
 * ```
 *
 * ### Reference an existing Service
 * `Railway.Service.lookup` finds a service this stack does not manage, by
 * name in a project or by id, and its instance in an environment. Pass it
 * wherever a Service goes, such as a Variable's `service`. Nothing is written
 * to state, so `destroy` never touches it. The deploy fails with
 * `LookupNotFoundError` when nothing matches.
 *
 * **Example:** Set a variable on a service made in the dashboard
 * ```typescript
 * const projectId = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
 * const project = Railway.Project.lookup({ projectId });
 * const web = Railway.Service.lookup({ projectId, name: "web" });
 * yield* Railway.Variable("ApiUrl", {
 *   project,
 *   service: web,
 *   name: "API_URL",
 *   value: "https://api.example.com",
 * });
 * ```
 *
 * ### Module-scope declarations
 * Declare the Project once. Pass it into every child. Resource-valued
 * props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope Service
 * ```typescript
 * // src/api.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Api = Railway.Service("Api", {
 *   project: Site,
 *   image: "hashicorp/http-echo",
 *   port: 5678,
 * });
 * ```
 *
 * ### Destroying needs project Admin <!-- api-prose -->
 * Only a project Admin can delete a Railway service. A "Can edit" member can
 * deploy and update this Service, but destroy fails with
 * `Railway.DeleteNeedsAdmin` and the Service stays in state. Destroy again with
 * an Admin token.
 *
 * @resource
 * @product Service
 */
export const Service: Platform<Service, ServiceServices, ServiceShape, ServiceRuntimeContext> &
  LookupMethod<Service> = Platform("Railway.Service", {
  createRuntimeContext: createServiceRuntimeContext,
  transformProps: (id, props) =>
    Effect.gen(function* () {
      if (globalThis.__ALCHEMY_RUNTIME__) return props;
      const project = Effect.isEffect(props.project)
        ? yield* props.project as Effect.Effect<Project | ProjectRef, never, Providers>
        : props.project;
      const environment =
        props.environment === undefined
          ? undefined
          : Effect.isEffect(props.environment)
            ? yield* props.environment as Effect.Effect<ServiceEnvironment, never, Providers>
            : props.environment;
      // Only a hosted program (`main`) serves RPC and reads the token. An
      // image-, repo- or context-built Service gets none: minting one leaves
      // its props unresolved at plan time, so an existing service could not
      // be adopted.
      if (!props.main) return { ...props, project, environment };
      const rpcToken = yield* mintRpcToken(id);
      return { ...props, project, environment, rpcToken };
    }),
});

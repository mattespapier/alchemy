import type { EnvironmentConfig } from "@distilled.cloud/railway";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import { databaseFailureReason, ownedProxyId } from "./GraphQL.ts";
import {
  cleanupRecordedHighAvailability,
  clusterGroupName,
  desiredClusterShape,
  disableHighAvailability,
  enableHighAvailability,
  observeCluster,
  observeDatabaseCluster,
  type ObservedCluster,
  readDatabaseCluster,
  scaleClusterProxies,
  syncDatabaseVolumeSize,
  waitForCluster,
  withClusterMemberNames,
  waitForWorkflow,
} from "./internal/databaseCluster.ts";
import { clusterMemberTargets, deleteDatabaseLifecycle } from "./internal/databaseDelete.ts";
import {
  awaitDatabaseRedeployment,
  claimDatabaseVolume,
  type CloudAttributeInstance,
  type CloudInstance,
  type CloudProxy,
  dataNodeVolumes,
  databaseImageUpdatesFromConfig,
  deployReady,
  deployStandaloneDatabaseTemplate,
  diffDatabaseCommonProps,
  findDatabaseVolume,
  findProxy,
  getDatabaseInstance,
  getVolumeByInstanceId,
  judgeFoundDatabase,
  listDatabase,
  lookupDatabase,
  namedGroupIdsIn,
  normalizeDomain,
  observedDatabaseBackups,
  parseTemplateJson,
  readDatabaseTarget,
  readDatabaseVariables,
  readOptionalEnvironmentConfig,
  reconcileDatabaseCreate,
  refuseDatabaseVolumeShrink,
  resolveDatabasePlacement,
  resolveDatabaseProps,
  rotateDatabasePassword,
  shouldDisableHighAvailability,
  syncDatabaseBackups,
  syncDatabaseImageUpdates,
  syncDatabasePublicProxy,
  syncDatabaseVolumeMove,
  waitForDatabaseDeployment,
  waitForDatabaseInstance,
  waitForDatabaseVolume,
} from "./internal/databaseService.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { observePrivateHost } from "./PrivateNetwork.ts";
import type { Project, ProjectRef } from "./Project.ts";
import type { Providers } from "./Providers.ts";
import { REDIS_URL_ENV } from "./RedisBinding.ts";
import {
  validateImageUpdates,
  type ImageUpdates,
  type ObservedImageUpdates,
} from "./ServiceImageUpdates.ts";
import { readServicePlacement } from "./ServiceRegion.ts";

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Project(...)` and `Project(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

/**
 * Environment identity a Redis service is deployed into. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`,
 * or an `{ environmentId }` stub.
 */
export type RedisEnvironment = { readonly environmentId: string };

/** Railway's Redis template, the one `railway add --database redis` deploys. */
const REDIS_TEMPLATE_CODE = "redis";
/** Railway's Redis HA template, the one the dashboard's Convert to HA applies. */
const REDIS_CLUSTER_TEMPLATE_CODE = "redis-ha";
export const REDIS_PORT = 6379;

export { REDIS_URL_ENV };

/** A volume backup schedule Railway keeps for the data volume. */
export type RedisBackupSchedule = "daily" | "weekly" | "monthly";

/**
 * The cluster Railway's Redis high-availability template builds: data nodes
 * beside the primary, and the HAProxy instances clients connect through.
 */
export interface RedisHighAvailabilityOptions {
  /**
   * Data nodes beside the primary. Fixed once converted: a change fails with
   * {@link RedisHighAvailabilityReplicasImmutable}.
   *
   * @default the template's own count
   */
  readonly replicas?: 2 | 4 | 6 | 8;
  /**
   * HAProxy instances. Trial workspaces get 1. A change applies in place.
   *
   * @default the template's own count
   */
  readonly proxies?: 1 | 2;
}

export interface RedisProps {
  /**
   * Parent Railway Project: a `Railway.Project`, an Effect that produces one, or
   * a `{ projectId, environmentId }` ref for a project Alchemy does not manage.
   * Changing it replaces Redis.
   */
  project: Ref<Project | ProjectRef>;
  /**
   * Environment to deploy into. Accepts a `Railway.Project` (primary
   * environment), a `Railway.Environment`, or `{ environmentId }`.
   * Changing it replaces Redis and deletes the old instance.
   *
   * @default the project's primary environment, or the supplied `ProjectRef.environmentId`
   */
  environment?: Ref<RedisEnvironment>;
  /**
   * Service name. Unique per Project. If omitted, a unique name is
   * generated from the stack, stage and logical ID. Changing it updates
   * in place and keeps the original private hostname.
   *
   * @default generated from the stack, stage and logical ID
   */
  name?: string;
  /**
   * Region for the service instance (`us-west2`, `us-east4`, …). Changing it
   * moves the service and migrates its volume in place, with downtime. If
   * Railway does not finish the move, the deploy fails with
   * {@link RedisRegionMoveFailed} and the database is not recreated.
   *
   * @default Railway's default region
   */
  region?: string;
  /**
   * Expose Redis on a public TCP proxy (`*.proxy.rlwy.net`). The URL is
   * `publicConnectionUri`.
   *
   * @default false
   */
  public?: boolean;
  /**
   * Change to any new value to have Railway generate a new password, as the
   * dashboard's Regenerate does. The first deploy only records it.
   *
   * @default no rotation
   */
  passwordRotation?: string | number;
  /**
   * Convert to Railway's Redis HA cluster (Sentinel with HAProxy). `true` takes
   * the template's sizes. Removing it, or `false`, reverts to standalone.
   *
   * @default unset: Railway's setting is left as it is, unless the previous props set it
   */
  highAvailability?: boolean | RedisHighAvailabilityOptions;
  /**
   * Volume backup schedules, set on every data node. `[]` clears them, and so
   * does removing a value the previous props set; leaving it unset otherwise
   * keeps what Railway has.
   *
   * @default unset: Railway's schedules are left as they are, unless the previous props set them
   */
  backups?: ReadonlyArray<RedisBackupSchedule>;
  /**
   * Data volume size in megabytes, on every data node. Grows in place; a smaller
   * size fails with {@link RedisVolumeSizeCannotShrink}.
   *
   * @default the template's size
   */
  volumeSizeMB?: number;
  /**
   * Image update policy (`source.autoUpdates`): which new versions of the
   * database image Railway takes, how it compares tags, and the weekly UTC
   * windows in which it may apply them.
   *
   * Omit to leave the current policy alone. Fields you set are converged;
   * fields you leave out keep Railway's value. To clear a schedule (apply
   * updates at any time) pass `schedule: []`. Changing the policy does not
   * redeploy the database.
   */
  imageUpdates?: ImageUpdates;
}

/** The HA cluster around a converted Redis. */
export interface RedisCluster {
  /** The Railway group the cluster sits in. */
  readonly groupId: string | undefined;
  /** The HAProxy service clients connect through, named `<name>-ha`. */
  readonly proxyServiceId: string;
  /** Physical name of the HAProxy service. */
  readonly proxyName: string;
  /** HAProxy instances. */
  readonly proxies: number;
  /** The replica data-node services. */
  readonly replicaServiceIds: ReadonlyArray<string>;
  /** The volumes of the HAProxy and replica services. */
  readonly volumeIds: ReadonlyArray<string>;
}

export type Redis = Resource<
  "Railway.Redis",
  RedisProps,
  {
    /** Railway service id of the primary. */
    serviceId: string;
    /** Physical service name (unique per project). */
    name: string;
    /** Parent Railway project id. */
    projectId: string;
    /** Environment the instance is deployed in. */
    environmentId: string;
    /** Observed `source.image`. */
    image: string | undefined;
    /**
     * Observed image update policy (`source.autoUpdates`), schedule sorted
     * by day and hour. `undefined` when Railway has none or when the
     * environment config could not be read.
     */
    imageUpdates: ObservedImageUpdates | undefined;
    /** Observed region, if Railway reported one. */
    region: string | undefined;
    /** Redis listen port (`6379`). */
    port: number;
    /** Private hostname clients use: the primary's, or HAProxy's when `highAvailability` is on. */
    privateHost: string;
    /** The service holding `REDIS_URL`: HAProxy when `highAvailability` is on, otherwise the primary. */
    frontServiceId: string;
    /** Name of the service holding `REDIS_URL`: HAProxy when `highAvailability` is on, otherwise the primary. */
    frontServiceName: string;
    /** Data volume id. */
    volumeId: string;
    /** Data volume instance id. */
    volumeInstanceId: string;
    /** Observed size of the primary data volume in megabytes, if known. */
    volumeSizeMB: number | undefined;
    /** Observed backup schedules on the primary data volume, if known. */
    backups: ReadonlyArray<RedisBackupSchedule> | undefined;
    /** TCP proxy id, when `public` is on. */
    tcpProxyId: string | undefined;
    /** TCP proxy domain, when `public` is on. */
    tcpProxyDomain: string | undefined;
    /** TCP proxy port, when `public` is on. */
    tcpProxyPort: number | undefined;
    /** Redis user (`REDISUSER`). */
    user: string;
    /** Private URI, password included. */
    connectionUri: Redacted.Redacted<string>;
    /** Public TCP-proxy URI, password included. Empty unless `public` is on. */
    publicConnectionUri: Redacted.Redacted<string>;
    /** The cluster, when `highAvailability` is on. */
    highAvailability: RedisCluster | undefined;
  },
  never,
  Providers,
  RedisLookup
>;

/**
 * Props for {@link Redis.lookup}: find a Redis service this stack
 * doesn't manage by its project, environment and id.
 */
export interface RedisLookup {
  /** Railway project id. */
  projectId: string;
  /** Railway environment id. */
  environmentId: string;
  /** Railway service id of the Redis primary. */
  serviceId: string;
}

const RedisResource = Resource<Redis>("Railway.Redis");

/**
 * A Railway.Redis is Railway's own Redis template, deployed as
 * `railway add --database redis` deploys it: Railway's image, start command,
 * volume and variables. The dashboard's flows (backups, Regenerate, Convert to
 * HA) keep working on it. Bind {@link ReadRedis}, {@link WriteRedis}, or
 * {@link ReadWriteRedis} on a {@link Service}. See Railway's
 * [Redis guide](https://docs.railway.com/databases/redis).
 *
 * ### Create Redis
 * Pass a Project. Alchemy generates a unique name unless you pass one. Railway
 * generates the password.
 *
 * **Example:** Generated name
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const cache = yield* Railway.Redis("Cache", { project: site });
 * ```
 *
 * :::note
 * Prefer omitting `name` in tests and CI so names stay unique and
 * reclaimable.
 * :::
 *
 * ### A stable name
 * Pass `name` when you want a stable service name. Changing it later
 * updates the service in place.
 *
 * **Example:** Explicit name
 * ```typescript
 * const cache = yield* Railway.Redis("Cache", {
 *   project: site,
 *   name: "cache",
 * });
 * ```
 *
 * ### Public TCP
 * `public: true` adds a TCP proxy on `6379`. `publicConnectionUri` is then
 * the URL to reach Redis from a laptop.
 *
 * **Example:** Laptop access
 * ```typescript
 * const cache = yield* Railway.Redis("Cache", { project: site, public: true });
 * const url = Output.map(cache.publicConnectionUri, Redacted.value);
 * ```
 *
 * ### Connection URIs are Redacted
 * `connectionUri` and `publicConnectionUri` are `Redacted<string>`, so
 * state encryption seals them and logs print `<redacted>`. Bound into a
 * host's `env`, they arrive as the plain URI. Anywhere else, unwrap them
 * with `Redacted.value`.
 *
 * **Example:** Bind the URI into env
 * ```typescript
 * const ping = yield* Railway.Function("Ping", {
 *   project: site,
 *   main: "./src/ping.ts",
 *   env: { REDIS_URL: cache.connectionUri },
 * });
 * ```
 *
 * **Example:** Read the plain URI at deploy time
 * ```typescript
 * import * as Output from "alchemy/Output";
 * import * as Redacted from "effect/Redacted";
 *
 * const url = cache.publicConnectionUri.pipe(Output.map(Redacted.value));
 * ```
 *
 * ### Image update policy
 * `imageUpdates` sets which new versions of the database image Railway takes
 * (`source.autoUpdates`): `type` is `disabled`, `patch` or `minor`, `tagMode`
 * is `semver` or `sha`, and `schedule` lists the weekly UTC windows (`day` 0
 * is Sunday, `endHour` is exclusive). Omit it to leave Railway's current
 * policy alone; changing it does not redeploy Redis.
 *
 * **Example:** Patch updates on Saturday mornings
 * ```typescript
 * const cache = yield* Railway.Redis("Cache", {
 *   project: site,
 *   imageUpdates: {
 *     type: "patch",
 *     tagMode: "semver",
 *     schedule: [{ day: 6, startHour: 2, endHour: 6 }],
 *   },
 * });
 * ```
 *
 * ### Rotate the password
 * Change `passwordRotation` to any new value and the next deploy has Railway
 * generate a new password, as the dashboard's Regenerate does. Clients that
 * read `REDIS_URL` pick it up on their next deploy.
 *
 * **Example:** Rotate
 * ```typescript
 * const cache = yield* Railway.Redis("Cache", {
 *   project: site,
 *   passwordRotation: 2, // was 1
 * });
 * ```
 *
 * ### Backups and volume size
 * `backups` sets Railway's volume backup schedules on every data node, and
 * `volumeSizeMB` grows the data volume, in megabytes. Railway cannot shrink a
 * volume, so a smaller size fails with {@link RedisVolumeSizeCannotShrink}.
 *
 * **Example:** Daily backups on a 10 GB volume
 * ```typescript
 * const cache = yield* Railway.Redis("Cache", {
 *   project: site,
 *   backups: ["daily"],
 *   volumeSizeMB: 10_000,
 * });
 * ```
 *
 * ### High availability
 * `highAvailability` converts the service with Railway's Redis HA template, as
 * the dashboard's Convert to HA does. The service stays the primary and keeps
 * its volume; Railway adds Sentinel replicas named `<name>-2`, `<name>-3` and
 * so on, and an HAProxy service named `<name>-ha`. Open connections drop, and
 * `REDIS_URL`, the TCP proxy and `publicConnectionUri` move to HAProxy. Alchemy
 * takes a backup first, which Railway may refuse; the conversion goes on
 * without it.
 *
 * `highAvailability.proxies` changes in place. `highAvailability.replicas`
 * cannot change once converted, since Railway has no way to resize a cluster: a
 * change fails with {@link RedisHighAvailabilityReplicasImmutable}.
 *
 * Removing `highAvailability` reverts to standalone, as Revert to Standalone
 * does. The primary keeps its data and Railway's Sentinel image, which runs as
 * a plain Redis. The replicas only copied the primary, so Alchemy then deletes
 * their services and volumes; Railway would otherwise keep the volumes and bill
 * them. Railway refuses a revert while a replica is the primary.
 *
 * **Example:** Convert to HA
 * ```typescript
 * const cache = yield* Railway.Redis("Cache", {
 *   project: site,
 *   highAvailability: { replicas: 2, proxies: 2 },
 * });
 * ```
 *
 * ### Bind from a Service
 * Yield {@link ReadWriteRedis} (or {@link ReadRedis} / {@link WriteRedis})
 * in Service init. Provide the matching `*Http` layer. The binding references
 * `REDIS_URL` on the service that holds it, HAProxy when `highAvailability` is
 * on.
 *
 * **Example:** Read and write
 * ```typescript
 * import * as Railway from "@alchemy.run/railway";
 * import * as Effect from "effect/Effect";
 * import * as HttpServerResponse from "effect/http/HttpServerResponse";
 *
 * export const Site = Railway.Project("Site");
 * export const Cache = Railway.Redis("Cache", { project: Site });
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url },
 *   Effect.gen(function* () {
 *     const cache = yield* Railway.ReadWriteRedis(Cache);
 *     return {
 *       fetch: Effect.gen(function* () {
 *         yield* cache.set("marker", "hello");
 *         const value = yield* cache.get("marker");
 *         return yield* HttpServerResponse.json({ value });
 *       }),
 *     };
 *   }).pipe(Effect.provide(Railway.ReadWriteRedisHttp)),
 * ) {}
 * ```
 *
 * ### Protecting the data
 * Moving a Redis to another project or environment replaces it, and the new
 * one starts empty. `RemovalPolicy.protect()` (from `alchemy/RemovalPolicy`)
 * fails any plan that would replace or delete it. `RemovalPolicy.retain()`
 * keeps it on Railway when the stack stops managing it.
 *
 * **Example:** Protect it in production
 * ```typescript
 * const cache = yield* Railway.Redis("Cache", { project: site }).pipe(
 *   RemovalPolicy.protect(stack.stage === "prod"),
 * );
 * ```
 *
 * ### Migrating from an earlier alchemy Railway.Redis <!-- api-prose -->
 * A Redis created by an earlier version of alchemy's Railway.Redis, which
 * deployed a plain image instead of Railway's Redis template, is not upgraded
 * in place: `reconcile` refuses it with {@link RedisTemplateMismatch} before
 * making any cloud write, leaving data and existing proxies untouched, while
 * `read` and `lookup` keep working.
 *
 * **Recommended path (before upgrading):** Add `RemovalPolicy.retain()` to
 * the existing Redis and run `alchemy deploy` while still on the prior
 * release. Then upgrade, remove the old declaration (referencing it via
 * `Railway.Redis.lookup({ projectId, environmentId, serviceId })` if
 * services still need its URI during cutover), deploy a new managed
 * `Railway.Redis` under a new logical id, copy the data with `redis-cli --rdb`,
 * switch your bindings to the new Redis, and delete the old service in Railway.
 *
 * **If you already upgraded first:** Add `RemovalPolicy.retain()` to the
 * existing Redis and run `alchemy deploy`. Alchemy persists the retain
 * policy before `reconcile` fails with {@link RedisTemplateMismatch} and
 * makes no cloud writes. On the next deploy, remove the old declaration
 * (referencing it with `Railway.Redis.lookup({ projectId, environmentId, serviceId })`
 * during cutover if needed) so Alchemy drops it from state without deleting
 * the Redis, then deploy the new `Railway.Redis` under a new logical id,
 * copy data with `redis-cli --rdb`, switch bindings, and delete the old
 * service in Railway.
 *
 * ### Module-scope declarations
 * Resource-valued props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope Redis
 * ```typescript
 * // src/cache.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Cache = Railway.Redis("Cache", { project: Site });
 * ```
 *
 * ### Destroying needs project Admin <!-- api-prose -->
 * Only a project Admin can delete a Railway service. A "Can edit" member can
 * deploy and update this Redis, but destroy fails with
 * `Railway.DeleteNeedsAdmin` and the Redis stays in state. Destroy again with
 * an Admin token.
 *
 * ### Railway Infrastructure as Code ownership <!-- api-prose -->
 * Alchemy claims the Redis's name, at `service.<name>` and
 * `database.<name>`, under this stage's named partial,
 * `alchemy-<stack>-<stage>-<hash>`, so `railway config apply` leaves it
 * alone. A name another partial claims fails with
 * `Railway.OwnershipConflict`. An existing Redis with no state under a
 * foreign claim is taken over only with `--adopt`, which also moves the
 * claim to this stage. While it creates a Redis under a `name` you give,
 * the stage also claims a placeholder address,
 * `service.alchemy-pending-<fqnHash>-<nameHash>`, so the next deploy after an interrupted
 * create finds the service it left. Both show in
 * `railway config partials list`. Destroy releases them. Releasing needs
 * environment `ADMIN`: without it the claims stay, and the destroy logs the
 * `railway config partials release` command an admin can run.
 *
 * ### Looking up an existing Redis service
 * `Redis.lookup` references a Redis service Alchemy doesn't manage (created in
 * the Railway dashboard or by another stack). It is read during
 * plan/deploy, never created, updated or deleted.
 *
 * **Example:** Connect to an existing Redis
 * ```typescript
 * const cache = Railway.Redis.lookup({
 *   projectId: "a1b2c3d4-…",
 *   environmentId: "e5f6a7b8-…",
 *   serviceId: "c9d0e1f2-…",
 * });
 * ```
 *
 * @resource
 * @product Redis
 */
export const Redis: typeof RedisResource = Object.assign(
  (id: string, props: RedisProps | Effect.Effect<RedisProps, never, Providers>) =>
    RedisResource(id, resolveDatabaseProps(props)),
  RedisResource,
);

// Re-export from the defining module, not the `@alchemy.run/redis` barrel:
// rolldown's lazyBarrel rejects an unused re-export from an `export *` barrel
// (https://github.com/rolldown/rolldown/issues/11344).
export {
  CommandError as RedisCommandError,
  UrlMissing as RedisUrlMissing,
} from "@alchemy.run/redis/Errors";
// Clients' runtime effects require redis's `RuntimeContext` twin, so it shows
// up in users' inferred types. Exporting it here lets TypeScript name it
// through this package without users depending on @alchemy.run/redis.
export type { RuntimeContext as RedisRuntimeContext } from "@alchemy.run/redis/RuntimeContext";
// Re-export from the defining module, not the `@alchemy.run/redis` barrel:
// rolldown's lazyBarrel rejects an unused re-export from an `export *` barrel
// (https://github.com/rolldown/rolldown/issues/11344).
export {
  command as redisCommand,
  connectionUrl as redisConnectionUrl,
  run as runRedisCommand,
} from "@alchemy.run/redis/Protocol";

export class RedisNotCreated extends Data.TaggedError("Railway.RedisNotCreated")<{
  resourceName: string;
  projectId: string;
}> {
  override get message(): string {
    return `Railway did not return a Redis service named "${this.resourceName}" in project ${this.projectId} after deploying its template.`;
  }
}

export class RedisProjectRequired extends Data.TaggedError("Railway.RedisProjectRequired")<{
  message: string;
}> {}

export class RedisDeployFailed extends Data.TaggedError("Railway.RedisDeployFailed")<{
  serviceId: string;
  status: string;
  deploymentId: string | undefined;
  /** The errors Railway recorded in the deployment's events, or else the last lines of its log. */
  reason?: string;
}> {
  override get message(): string {
    const summary = `Railway Redis service ${this.serviceId} did not deploy successfully (deployment ${this.deploymentId ?? "none"}, status ${this.status})`;
    return this.reason === undefined ? `${summary}.` : `${summary}: ${this.reason}`;
  }
}

export class RedisVolumeNotCreated extends Data.TaggedError("Railway.RedisVolumeNotCreated")<{
  serviceId: string;
}> {
  override get message(): string {
    return `Railway's Redis template left no volume on service ${this.serviceId}.`;
  }
}

/**
 * Railway did not finish moving the Redis volume to the requested region. The
 * database is not recreated.
 */
export class RedisRegionMoveFailed extends Data.TaggedError("Railway.RedisRegionMoveFailed")<{
  /** Railway service id of the Redis container. */
  serviceId: string;
  /** Volume id of the volume that was being moved. */
  volumeId: string;
  /** Region the volume was asked to move to. */
  region: string;
  /** Region Railway last reported for the volume. */
  observed: string | undefined;
  /** Volume state Railway last reported, such as `MIGRATING`. */
  state: string | undefined;
  /** The errors Railway recorded in the migrating deployment's events. */
  reason?: string;
}> {
  override get message(): string {
    const summary = `Railway Redis volume ${this.volumeId} did not move to ${this.region} (it is ${this.state ?? "unknown"} in ${this.observed ?? "no region"})`;
    return this.reason === undefined ? `${summary}.` : `${summary}: ${this.reason}`;
  }
}

/** Railway's template no longer has the shape Alchemy deploys. Nothing was deployed. */
export class RedisTemplateUnsupported extends Data.TaggedError("Railway.RedisTemplateUnsupported")<{
  code: string;
  detail: string;
}> {
  override get message(): string {
    return `Railway's "${this.code}" template cannot be deployed as Alchemy expects: ${this.detail}`;
  }
}

/** A Railway workflow Alchemy waited on ended in an error or did not finish. */
export class RedisWorkflowFailed extends Data.TaggedError("Railway.RedisWorkflowFailed")<{
  /** What the workflow was doing, such as `deploying the redis template`. */
  workflow: string;
  workflowId?: string;
  error: string;
}> {
  override get message(): string {
    return `Railway workflow${this.workflowId !== undefined ? ` ${this.workflowId}` : ""} (${this.workflow}) failed: ${this.error}`;
  }
}

/**
 * The service was created by an earlier version of alchemy's Railway.Redis,
 * which deployed a plain image instead of Railway's Redis template. Nothing was
 * changed.
 */
export class RedisTemplateMismatch extends Data.TaggedError("Railway.RedisTemplateMismatch")<{
  serviceId: string;
  resourceName: string;
}> {
  override get message(): string {
    return `Railway.Redis "${this.resourceName}" (service ${this.serviceId}) was created by an earlier version of alchemy's Railway.Redis, which deployed a plain image instead of Railway's Redis template. Upgrading it in place could lose its data, so nothing was changed. Follow the migration steps in the changelog.`;
  }
}

/**
 * The environment holds changes someone else staged, which committing
 * Alchemy's change would deploy with it. Nothing was staged.
 */
export class RedisStagedChangesPending extends Data.TaggedError(
  "Railway.RedisStagedChangesPending",
)<{
  environmentId: string;
  serviceId: string;
}> {
  override get message(): string {
    return `Railway environment ${this.environmentId} holds staged changes, which committing Alchemy's change to Redis service ${this.serviceId} would deploy. Deploy or discard them in Railway, then deploy again.`;
  }
}

/**
 * A Redis cannot become or stay the high-availability cluster asked for.
 * `size` means the template does not offer the size; `proxies` means the
 * HAProxy service has no region to scale. Nothing was converted.
 */
export class RedisHighAvailabilityNotEligible extends Data.TaggedError(
  "Railway.RedisHighAvailabilityNotEligible",
)<{
  serviceId: string;
  reason: "size" | "proxies";
  detail: string;
}> {
  override get message(): string {
    return `Railway Redis service ${this.serviceId} cannot become the high-availability cluster asked for (${this.reason}): ${this.detail}`;
  }
}

/** The props ask a converted cluster for another replica count, which Railway cannot change in place. */
export class RedisHighAvailabilityReplicasImmutable extends Data.TaggedError(
  "Railway.RedisHighAvailabilityReplicasImmutable",
)<{
  serviceId: string;
  observed: number;
  desired: number;
}> {
  override get message(): string {
    return `Railway Redis service ${this.serviceId} is a high-availability cluster with ${this.observed} replicas, and the props ask for ${this.desired}. Railway cannot change a cluster's replica count in place: restore ${this.observed}, or revert to standalone and convert again.`;
  }
}

/** Railway did not finish the high-availability conversion or revert it accepted. */
export class RedisHighAvailabilityConversionFailed extends Data.TaggedError(
  "Railway.RedisHighAvailabilityConversionFailed",
)<{
  serviceId: string;
  direction: "convert" | "revert";
  reason: string;
}> {
  override get message(): string {
    return this.direction === "convert"
      ? `Railway Redis service ${this.serviceId} did not finish converting to high availability: ${this.reason}`
      : `Railway Redis service ${this.serviceId} did not finish reverting to standalone: ${this.reason}`;
  }
}

/** `volumeSizeMB` asks for a smaller volume than Railway has. Railway cannot shrink a volume. */
export class RedisVolumeSizeCannotShrink extends Data.TaggedError(
  "Railway.RedisVolumeSizeCannotShrink",
)<{
  serviceId: string;
  volumeId: string;
  sizeMB: number;
  desiredMB: number;
}> {
  override get message(): string {
    return `Railway Redis volume ${this.volumeId} of service ${this.serviceId} holds ${this.sizeMB} MB, and volumeSizeMB asks for ${this.desiredMB} MB. Railway cannot shrink a volume: set volumeSizeMB to at least ${this.sizeMB}.`;
  }
}

/** Railway did not apply a `volumeSizeMB` grow in time. */
export class RedisVolumeResizePending extends Data.TaggedError("Railway.RedisVolumeResizePending")<{
  volumeId: string;
  observedMB: number;
  desiredMB: number;
}> {
  override get message(): string {
    return `Railway volume ${this.volumeId} still reads ${this.observedMB} MB after Alchemy asked for ${this.desiredMB} MB; deploy again to check.`;
  }
}

/**
 * Whether `image` is a Redis image the provider configures.
 *
 * @deprecated Will become private.
 */
export const isRedisImage = (image: string | null | undefined): boolean =>
  image != null && /redis/i.test(image) && !/haproxy/i.test(image);

const awaitWorkflow = (workflowId: string | null | undefined, step: string) =>
  waitForWorkflow({
    workflowId,
    step,
    onFailed: ({ workflowId, step, status, error }) =>
      new RedisWorkflowFailed({
        workflowId,
        workflow: step,
        error:
          status === "Error"
            ? (error ?? "Railway reported no error text")
            : `still ${status} after six minutes`,
      }),
  });

/** Waits on Railway's own deployment of the service; Alchemy never sends one. */
const waitForDeployment = (environmentId: string, serviceId: string, deploymentId?: string) =>
  waitForDatabaseDeployment("Railway.Redis", environmentId, serviceId, deploymentId, {
    times: 35,
  }).pipe(
    Effect.flatMap((observed) =>
      observed.instance !== undefined && deployReady(observed.status)
        ? Effect.succeed(observed.instance)
        : databaseFailureReason(observed.deploymentId).pipe(
            Effect.flatMap((reason) =>
              Effect.fail(
                new RedisDeployFailed({
                  serviceId,
                  status: observed.status ?? "pending",
                  deploymentId: observed.deploymentId,
                  reason,
                }),
              ),
            ),
          ),
    ),
  );

/** Waits for the deployment a committed change starts, after the one before it. */
const requireRedeployed = Effect.fn(function* (
  environmentId: string,
  serviceId: string,
  previousId: string | undefined,
) {
  const redeployed = yield* awaitDatabaseRedeployment(
    "Railway.Redis",
    environmentId,
    serviceId,
    previousId,
    { times: 30, interval: "2 seconds", waitTimes: 35 },
  );
  if (redeployed === undefined) {
    return yield* waitForDeployment(environmentId, serviceId);
  }
  if (!deployReady(redeployed.status)) {
    const reason = yield* databaseFailureReason(redeployed.deploymentId);
    return yield* new RedisDeployFailed({
      serviceId,
      status: redeployed.status ?? "pending",
      deploymentId: redeployed.deploymentId,
      reason,
    });
  }
  return redeployed;
});

const passwordOf = (vars: Readonly<Record<string, string>>) =>
  vars.REDIS_PASSWORD ?? vars.REDISPASSWORD;

// A standalone template service gets no REDIS_PUBLIC_URL with its proxy, so the URL is
// built from the proxy. HAProxy carries one after a convert.
const publicUri = (input: {
  front: Readonly<Record<string, string>>;
  root: Readonly<Record<string, string>>;
  proxy: CloudProxy | undefined;
}) => {
  if (input.proxy === undefined) return "";
  const published = input.front.REDIS_PUBLIC_URL;
  if (published !== undefined && published.length > 0) return published;
  const password = passwordOf(input.root);
  const domain = normalizeDomain(input.proxy.domain);
  if (password === undefined || domain.length === 0) return "";
  const user = input.root.REDISUSER ?? "default";
  return `redis://${encodeURIComponent(user)}:${encodeURIComponent(password)}@${domain}:${input.proxy.proxyPort}`;
};

const toAttrs = (input: {
  service: { readonly id: string; readonly name: string };
  instance: Pick<CloudAttributeInstance, "source" | "latestDeployment"> | undefined;
  imageUpdates: ObservedImageUpdates | undefined;
  volume: CloudInstance | undefined;
  backups: ReadonlyArray<RedisBackupSchedule> | undefined;
  proxy: CloudProxy | undefined;
  highAvailability: RedisCluster | undefined;
  rootVars: Readonly<Record<string, string>>;
  frontVars: Readonly<Record<string, string>>;
  projectId: string;
  environmentId: string;
  region: string | undefined;
  privateHost: string;
}): Redis["Attributes"] => ({
  serviceId: input.service.id,
  name: input.service.name,
  projectId: input.projectId,
  environmentId: input.environmentId,
  image: input.instance?.source?.image ?? undefined,
  imageUpdates: input.imageUpdates,
  region: input.region,
  port: REDIS_PORT,
  privateHost: input.privateHost,
  frontServiceId: input.highAvailability?.proxyServiceId ?? input.service.id,
  frontServiceName: input.highAvailability?.proxyName ?? input.service.name,
  volumeId: input.volume?.volumeId || input.volume?.volume.id || "",
  volumeInstanceId: input.volume?.id ?? "",
  volumeSizeMB: input.volume?.sizeMB,
  backups: input.backups,
  tcpProxyId: input.proxy?.id,
  tcpProxyDomain: input.proxy !== undefined ? normalizeDomain(input.proxy.domain) : undefined,
  tcpProxyPort: input.proxy?.proxyPort,
  user: input.rootVars.REDISUSER ?? "default",
  connectionUri: Redacted.make(input.frontVars[REDIS_URL_ENV] ?? ""),
  publicConnectionUri: Redacted.make(
    publicUri({ front: input.frontVars, root: input.rootVars, proxy: input.proxy }),
  ),
  highAvailability: input.highAvailability,
});

const observeOutputs = Effect.fn(function* (input: {
  service: { readonly id: string; readonly name: string };
  instance: Pick<CloudAttributeInstance, "source" | "latestDeployment"> | undefined;
  volume: CloudInstance | undefined;
  proxy: CloudProxy | undefined;
  highAvailability: RedisCluster | undefined;
  projectId: string;
  environmentId: string;
  region: string | undefined;
  config?: unknown;
}) {
  const front =
    input.highAvailability !== undefined
      ? { id: input.highAvailability.proxyServiceId, name: input.highAvailability.proxyName }
      : input.service;
  const rootVars = yield* readDatabaseVariables(
    input.projectId,
    input.environmentId,
    input.service.id,
  );
  const frontVars =
    front.id === input.service.id
      ? rootVars
      : yield* readDatabaseVariables(input.projectId, input.environmentId, front.id);
  const privateHost =
    input.environmentId.length > 0
      ? yield* observePrivateHost(input.environmentId, front.id, front.name, input.config)
      : `${front.name}.railway.internal`;
  const backups =
    input.volume !== undefined && input.volume.id.length > 0
      ? yield* observedDatabaseBackups(input.volume.id)
      : undefined;
  return toAttrs({
    ...input,
    imageUpdates: databaseImageUpdatesFromConfig(input.config, input.service.id),
    backups,
    rootVars,
    frontVars,
    privateHost,
  });
});

/**
 * Observe a Redis from its last known attributes or its props. `lookup`
 * passes the ids it was given as a partial `output`, as a refresh would.
 */
const readRedisAttributes = Effect.fn(function* ({
  id,
  fqn,
  olds,
  output,
  previous,
}: {
  id: string;
  fqn?: string;
  olds?: RedisProps;
  output?: Partial<Redis["Attributes"]>;
  previous?: Partial<Redis["Attributes"]>;
}) {
  const target = yield* readDatabaseTarget({ id, olds, output });
  if (target === undefined) return undefined;
  const { projectId, environmentId, service: found, instance } = target;
  const placement = yield* readServicePlacement({
    environmentId,
    projectId,
    serviceId: found.id,
    legacy: instance.region,
  });
  const observedCluster = yield* observeDatabaseCluster(environmentId, found.id, placement.config);
  const cluster = observedCluster.resolved;
  const frontId = cluster?.proxyServiceId ?? found.id;
  const wantProxy =
    olds === undefined || olds.public === true || ownedProxyId(olds, output) !== undefined;
  const listed = wantProxy ? yield* findProxy(environmentId, frontId, REDIS_PORT) : undefined;
  const proxy =
    listed !== undefined &&
    (olds === undefined || olds.public === true || listed.id === ownedProxyId(olds, output))
      ? listed
      : undefined;
  const volume = yield* findDatabaseVolume({
    environmentId,
    projectId,
    serviceId: found.id,
    volumeInstanceId: output?.volumeInstanceId,
  });
  const attrs = yield* observeOutputs({
    service: found,
    instance,
    volume,
    proxy,
    highAvailability: cluster,
    projectId,
    environmentId,
    region: placement.region,
    config: observedCluster.config ?? placement.config,
  });
  if (output !== undefined) return attrs;
  return yield* judgeFoundDatabase(attrs, fqn, previous);
});

const awaitStartCommandCleared = (environmentId: string, serviceId: string) =>
  getDatabaseInstance(environmentId, serviceId).pipe(
    Effect.repeat({
      until: (instance) => (instance?.startCommand ?? "").length === 0,
      times: 30,
      schedule: Schedule.spaced("2 seconds"),
    }),
    Effect.filterOrFail(
      (instance) => (instance?.startCommand ?? "").length === 0,
      () =>
        new RedisHighAvailabilityConversionFailed({
          serviceId,
          direction: "convert",
          reason: "Railway still showed the start command a minute after Alchemy cleared it",
        }),
    ),
    Effect.asVoid,
  );

const failUnreadyMembers = (
  serviceId: string,
  unready: ReadonlyArray<{ readonly id: string; readonly status: string }>,
) =>
  new RedisHighAvailabilityConversionFailed({
    serviceId,
    direction: "convert",
    reason: `these members did not deploy: ${unready.map((row) => `${row.id} (${row.status})`).join(", ")}`,
  });

/**
 * Converts a standalone Redis to Railway's HA cluster, as the dashboard's
 * Convert to HA does. Conversions in one environment run one at a time:
 * Railway stages only one.
 */
const enableCluster = Effect.fn(function* (input: {
  id: string;
  fqn: string;
  projectId: string;
  environmentId: string;
  serviceId: string;
  rootName: string;
  volumeId: string;
  volumeInstanceId: string;
  startCommand: string | null | undefined;
  rootDeploymentBefore: string | undefined;
  shape: RedisHighAvailabilityOptions;
}) {
  const { environmentId, serviceId } = input;
  const groupName = yield* clusterGroupName(input.id);
  yield* enableHighAvailability({
    engine: "Redis",
    fqn: input.fqn,
    projectId: input.projectId,
    environmentId,
    serviceId,
    groupName,
    templateCode: REDIS_CLUSTER_TEMPLATE_CODE,
    volumeId: input.volumeId,
    volumeInstanceId: input.volumeInstanceId,
    startCommand: input.startCommand,
    rootDeploymentBefore: input.rootDeploymentBefore,
    commitMessage: `Alchemy: convert ${input.rootName} to HA`,
    pollStagedConversion: true,
    awaitWorkflowOnRollback: true,
    waitGroupGoneOnRollback: true,
    buildConfig: (serializedConfig) =>
      parseTemplateJson(
        serializedConfig,
        (detail) => new RedisTemplateUnsupported({ code: REDIS_CLUSTER_TEMPLATE_CODE, detail }),
      ).pipe(
        Effect.flatMap((config) =>
          withClusterMemberNames(config.services, {
            serviceId,
            rootName: input.rootName,
            numberedRoles: ["replica"],
            restampOrder: "afterRename",
            replicas: input.shape.replicas,
            proxies: input.shape.proxies,
            onInvalidSize: ({ field, allowed, desired }) =>
              new RedisHighAvailabilityNotEligible({
                serviceId,
                reason: "size",
                detail: `Railway offers ${allowed.join(", ")} ${field}, not ${desired}`,
              }),
          }).pipe(Effect.map((services) => ({ ...config, services }))),
        ),
      ),
    afterClearStartCommand: () => awaitStartCommandCleared(environmentId, serviceId),
    awaitWorkflow,
    onBackupWorkflowFailed: ({ workflowId, error }) =>
      new RedisWorkflowFailed({
        ...(workflowId !== undefined ? { workflowId } : {}),
        workflow: "backing the volume up before HA",
        error,
      }),
    onForeignStaged: () => new RedisStagedChangesPending({ environmentId, serviceId }),
    onNothingStaged: () =>
      new RedisHighAvailabilityConversionFailed({
        serviceId,
        direction: "convert",
        reason: "Railway did not stage the cluster within a minute of accepting the template",
      }),
    onClusterTimeout: () =>
      new RedisHighAvailabilityConversionFailed({
        serviceId,
        direction: "convert",
        reason: "a minute after the commit, the environment config holds no HAProxy member",
      }),
    readCluster: readDatabaseCluster(environmentId, serviceId).pipe(
      Effect.map((found) => (found?.proxyServiceId !== undefined ? found : undefined)),
    ),
    memberIdsOf: (cluster) => [
      ...(cluster.proxyServiceId !== undefined ? [cluster.proxyServiceId] : []),
      ...cluster.replicaServiceIds,
    ],
    onUnready: (unready) => failUnreadyMembers(serviceId, unready),
  });
});

/**
 * Reverts to standalone, as Revert to Standalone does, then deletes the members
 * Railway leaves: their services, and their volumes, which it detaches.
 */
const disableCluster = Effect.fn(function* (input: {
  fqn: string;
  projectId: string;
  environmentId: string;
  serviceId: string;
  rootName: string;
  cluster: ObservedCluster;
  config: EnvironmentConfig | undefined;
  groupName: string;
}) {
  const { projectId, environmentId, serviceId, cluster } = input;
  const before = (yield* getDatabaseInstance(environmentId, serviceId))?.latestDeployment?.id;
  const memberIds = [
    ...(cluster.proxyServiceId !== undefined ? [cluster.proxyServiceId] : []),
    ...cluster.replicaServiceIds,
  ];
  const groupIds = [
    ...new Set([
      ...(cluster.groupId !== undefined ? [cluster.groupId] : []),
      ...namedGroupIdsIn(input.config, input.groupName),
    ]),
  ];
  yield* disableHighAvailability({
    resourceType: "Redis",
    fqn: input.fqn,
    projectId,
    environmentId,
    serviceId,
    templateCode: REDIS_CLUSTER_TEMPLATE_CODE,
    memberIds,
    clusterVolumeIds: cluster.memberVolumeIds,
    groupId: cluster.groupId,
    step: "staging the HA revert",
    commitMessage: `Alchemy: revert ${input.rootName} to standalone`,
    commitStep: `revert ${input.rootName} to standalone`,
    verifyStaged: {
      onNothingStaged: () =>
        new RedisWorkflowFailed({
          workflow: `revert ${input.rootName} to standalone`,
          error: "Railway accepted the change but staged nothing",
        }),
    },
    applied: readDatabaseCluster(environmentId, serviceId).pipe(
      Effect.map((left) => left === undefined),
    ),
    awaitWorkflow,
    onForeignStaged: () => new RedisStagedChangesPending({ environmentId, serviceId }),
    onRevertTimeout: () =>
      new RedisHighAvailabilityConversionFailed({
        serviceId,
        direction: "revert",
        reason: "three minutes after the commit, the environment config still shows the cluster",
      }),
    volumeLabel: (volumeId, row) =>
      row !== undefined ? `volume of ${row.volume.name}` : `Redis HA volume ${volumeId}`,
    groupIds,
    awaitGroupWorkflow: awaitWorkflow,
  });
  yield* requireRedeployed(environmentId, serviceId, before);
});

export const RedisProvider = () =>
  Provider.succeed(Redis, {
    stables: ["serviceId", "projectId", "environmentId", "volumeId"],
    nuke: { dependsOn: ["Railway.Project", "Railway.Environment", "Railway.Group"] },

    diff: Effect.fn(function* ({ id, news, olds, output }) {
      return yield* diffDatabaseCommonProps({
        id,
        news,
        olds,
        output,
        redactedFields:
          output === undefined ? [] : [output.connectionUri, output.publicConnectionUri],
        resolveCluster: (resolved) => ({
          desired: desiredClusterShape(resolved.highAvailability),
          disable: shouldDisableHighAvailability(resolved.highAvailability, olds?.highAvailability),
        }),
      });
    }),

    lookup: lookupDatabase(readRedisAttributes),

    read: readRedisAttributes,

    list: () =>
      listDatabase({
        isImage: isRedisImage,
        toAttrs: ({
          service,
          instance,
          volume,
          envConfig,
          serviceNamesById,
          projectId,
          environmentId,
        }) => {
          const cluster = observeCluster(envConfig?.services, service.id);
          const proxyName =
            cluster?.proxyServiceId !== undefined
              ? (serviceNamesById.get(cluster.proxyServiceId) ?? "")
              : undefined;
          return toAttrs({
            service,
            instance,
            imageUpdates: databaseImageUpdatesFromConfig(envConfig, service.id),
            volume,
            backups: undefined,
            proxy: undefined,
            highAvailability:
              cluster?.proxyServiceId !== undefined
                ? {
                    groupId: cluster.groupId,
                    proxyServiceId: cluster.proxyServiceId,
                    proxyName: proxyName ?? "",
                    proxies: cluster.proxies,
                    replicaServiceIds: [...cluster.replicaServiceIds],
                    volumeIds: [...cluster.memberVolumeIds],
                  }
                : undefined,
            rootVars: {},
            frontVars: {},
            projectId,
            environmentId,
            region: undefined,
            privateHost: `${proxyName || service.name}.railway.internal`,
          });
        },
      }),

    reconcile: Effect.fn(function* ({ id, fqn, news, olds, output }) {
      const props = news;
      const desiredImageUpdates =
        props.imageUpdates !== undefined
          ? yield* validateImageUpdates(props.imageUpdates)
          : undefined;
      const { projectId, environmentId, name } = yield* resolveDatabasePlacement({
        id,
        engine: "Redis",
        project: props.project,
        environment: props.environment,
        name: props.name,
        output,
        onProjectRequired: (message) => new RedisProjectRequired({ message }),
      });

      const reconcile = { output, olds };
      const {
        service: current,
        instance: existingInstance,
        created,
        releasePreviousName,
      } = yield* reconcileDatabaseCreate({
        id,
        fqn,
        resourceType: "Railway.Redis",
        projectId,
        environmentId,
        name,
        propsName: props.name,
        output,
        olds,
        onTemplateMismatch: (candidate) =>
          new RedisTemplateMismatch({ serviceId: candidate.id, resourceName: candidate.name }),
        beforeExisting: (existing) => {
          const desiredSizeMB = props.volumeSizeMB;
          return desiredSizeMB === undefined
            ? Effect.void
            : Effect.gen(function* () {
                const existingCluster = yield* readDatabaseCluster(environmentId, existing.id);
                const existingVolumes = yield* dataNodeVolumes({
                  environmentId,
                  projectId,
                  serviceIds: [existing.id, ...(existingCluster?.replicaServiceIds ?? [])],
                });
                yield* refuseDatabaseVolumeShrink({
                  serviceId: existing.id,
                  volumes: existingVolumes,
                  desiredMB: desiredSizeMB,
                  onShrink: (info) => new RedisVolumeSizeCannotShrink(info),
                });
              });
        },
        deployTemplate: () =>
          deployStandaloneDatabaseTemplate({
            resourceType: "Redis",
            templateCode: REDIS_TEMPLATE_CODE,
            projectId,
            environmentId,
            name,
            region: props.region,
            requireSingleService: true,
            requireTemplateLink: "any",
            findTimes: 12,
            findInterval: "5 seconds",
            onUnsupported: (detail) =>
              new RedisTemplateUnsupported({ code: REDIS_TEMPLATE_CODE, detail }),
            awaitWorkflow: (workflowId) =>
              awaitWorkflow(workflowId, "deploying the redis template"),
          }),
        onNotCreated: () => new RedisNotCreated({ resourceName: name, projectId }),
      });
      const serviceId = current.id;

      let instance = created
        ? yield* waitForDeployment(environmentId, serviceId)
        : (existingInstance ?? (yield* waitForDatabaseInstance(environmentId, serviceId)));

      let rootVolume = yield* waitForDatabaseVolume({
        environmentId,
        projectId,
        serviceId,
        times: 30,
        interval: "3 seconds",
        onNotCreated: () => new RedisVolumeNotCreated({ serviceId }),
      });
      yield* claimDatabaseVolume(environmentId, rootVolume, fqn, reconcile);
      const moved = yield* syncDatabaseVolumeMove({
        resource: "Railway.Redis",
        projectId,
        environmentId,
        serviceId,
        region: props.region,
        legacy: instance?.region,
        volume: rootVolume,
        onMoveFailed: (failure) => new RedisRegionMoveFailed(failure),
      });
      rootVolume = moved.volume;
      instance = moved.instance ?? instance;

      let observedCluster = yield* observeDatabaseCluster(environmentId, serviceId, moved.config);
      let { cluster } = observedCluster;

      const shape = desiredClusterShape(props.highAvailability);
      let serviceMutated = moved.patched && !moved.moved;
      if (shape !== undefined && cluster === undefined) {
        yield* enableCluster({
          id,
          fqn,
          projectId,
          environmentId,
          serviceId,
          rootName: name,
          volumeId: rootVolume.volumeId,
          volumeInstanceId: rootVolume.id,
          startCommand: instance?.startCommand,
          rootDeploymentBefore: instance?.latestDeployment?.id,
          shape,
        });
        serviceMutated = true;
        observedCluster = yield* observeDatabaseCluster(environmentId, serviceId);
        cluster = observedCluster.cluster;
      } else if (shape !== undefined && cluster !== undefined) {
        if (shape.replicas !== undefined && shape.replicas !== cluster.replicaServiceIds.length) {
          return yield* new RedisHighAvailabilityReplicasImmutable({
            serviceId,
            observed: cluster.replicaServiceIds.length,
            desired: shape.replicas,
          });
        }
        if (shape.proxies !== undefined && shape.proxies !== cluster.proxies) {
          const proxyServiceId = cluster.proxyServiceId;
          if (proxyServiceId === undefined) {
            return yield* new RedisHighAvailabilityNotEligible({
              serviceId,
              reason: "proxies",
              detail: "the HAProxy service has no region to scale",
            });
          }
          const proxies = shape.proxies;
          yield* scaleClusterProxies({
            engine: "Redis",
            environmentId,
            serviceId,
            proxyServiceId,
            proxies,
            proxyRegions: cluster.proxyRegions,
            step: `scale ${name} HAProxy to ${proxies}`,
            commitMessage: `Alchemy: scale ${name} HAProxy to ${proxies}`,
            applied: readDatabaseCluster(environmentId, serviceId).pipe(
              Effect.map((live) => live?.proxies === proxies),
            ),
            awaitWorkflow,
            onNoRegion: () =>
              new RedisHighAvailabilityNotEligible({
                serviceId,
                reason: "proxies",
                detail: "the HAProxy service has no region to scale",
              }),
            onForeignStaged: () => new RedisStagedChangesPending({ environmentId, serviceId }),
            onTimeout: () =>
              new RedisWorkflowFailed({
                workflow: `scale ${name} HAProxy to ${proxies}`,
                error: "Railway committed the change, but the environment does not show it applied",
              }),
          });
          serviceMutated = true;
          observedCluster = yield* observeDatabaseCluster(environmentId, serviceId);
          cluster = observedCluster.cluster;
        }
        // A retry after a failed conversion finds the cluster committed, and its
        // members may still be deploying.
        if (output?.highAvailability === undefined && cluster !== undefined) {
          const unready = yield* waitForCluster({
            environmentId,
            rootId: serviceId,
            rootDeploymentBefore: undefined,
            memberIds: [
              ...(cluster.proxyServiceId !== undefined ? [cluster.proxyServiceId] : []),
              ...cluster.replicaServiceIds,
            ],
          });
          if (unready.length > 0) return yield* failUnreadyMembers(serviceId, unready);
        }
      } else if (
        shape === undefined &&
        cluster !== undefined &&
        shouldDisableHighAvailability(props.highAvailability, olds?.highAvailability)
      ) {
        const groupName = yield* clusterGroupName(id);
        yield* disableCluster({
          fqn,
          projectId,
          environmentId,
          serviceId,
          rootName: name,
          cluster,
          config: observedCluster.config,
          groupName,
        });
        serviceMutated = true;
        observedCluster = yield* observeDatabaseCluster(environmentId, serviceId);
        cluster = observedCluster.cluster;
      } else if (
        shape === undefined &&
        cluster === undefined &&
        shouldDisableHighAvailability(props.highAvailability, olds?.highAvailability) &&
        output?.highAvailability !== undefined
      ) {
        const groupName = yield* clusterGroupName(id);
        yield* cleanupRecordedHighAvailability({
          resourceType: "Redis",
          fqn,
          projectId,
          environmentId,
          recorded: output.highAvailability,
          config: observedCluster.config,
          groupName,
          volumeLabel: (volumeId, row) =>
            row !== undefined ? `volume of ${row.volume.name}` : `Redis HA volume ${volumeId}`,
          awaitGroupWorkflow: awaitWorkflow,
        });
        serviceMutated = true;
        observedCluster = yield* observeDatabaseCluster(environmentId, serviceId);
        cluster = observedCluster.cluster;
      }
      if (cluster !== undefined) {
        const clusterMemberIds = [
          ...(cluster.proxyServiceId !== undefined ? [cluster.proxyServiceId] : []),
          ...cluster.replicaServiceIds,
        ];
        const clusterGroupIds = cluster.groupId !== undefined ? [cluster.groupId] : [];
        if (clusterMemberIds.length > 0 || clusterGroupIds.length > 0) {
          yield* ownership.claimCluster(
            { environmentId, fqn },
            {
              members: clusterMemberTargets(environmentId, projectId, clusterMemberIds),
              groupIds: clusterGroupIds,
            },
            reconcile,
          );
        }
      }

      const desiredBackups = props.backups ?? (olds?.backups !== undefined ? [] : undefined);
      const nodes =
        desiredBackups !== undefined || props.volumeSizeMB !== undefined
          ? cluster === undefined
            ? [rootVolume]
            : yield* dataNodeVolumes({
                environmentId,
                projectId,
                serviceIds: [serviceId, ...cluster.replicaServiceIds],
              })
          : [];
      yield* syncDatabaseBackups(
        nodes.map((volume) => volume.id),
        desiredBackups,
      );
      const volumeGrew = yield* syncDatabaseVolumeSize({
        engine: "Redis",
        environmentId,
        serviceId,
        volumes: nodes,
        desiredMB: props.volumeSizeMB,
        step: `grow ${name}'s volume to ${props.volumeSizeMB ?? 0} MB`,
        commitMessage: `Alchemy: grow ${name}'s volume to ${props.volumeSizeMB ?? 0} MB`,
        awaitWorkflow,
        onShrink: (info) => new RedisVolumeSizeCannotShrink(info),
        onForeignStaged: () => new RedisStagedChangesPending({ environmentId, serviceId }),
        onPending: (info) => new RedisVolumeResizePending(info),
      });
      if (volumeGrew) serviceMutated = true;

      const frontServiceId = observedCluster.resolved?.proxyServiceId ?? serviceId;
      const passwordRotated = yield* rotateDatabasePassword({
        databaseType: "redis",
        projectId,
        environmentId,
        serviceId,
        frontServiceId,
        passwordRotation: props.passwordRotation,
        previousPasswordRotation: olds?.passwordRotation,
        hasOlds: !created && olds !== undefined,
        recordedConnectionUri: output?.connectionUri,
        extractLivePassword: passwordOf,
        onDeployFailed: ({ serviceId: failedId, status, deploymentId, reason }) =>
          new RedisDeployFailed({
            serviceId: failedId,
            status: status ?? "pending",
            deploymentId,
            reason,
          }),
      });
      if (passwordRotated) serviceMutated = true;

      const proxy = yield* syncDatabasePublicProxy({
        environmentId,
        serviceId: frontServiceId,
        applicationPort: REDIS_PORT,
        wantPublic: props.public === true,
        ownedId: ownedProxyId(olds, output),
        priorServiceId: output?.frontServiceId ?? output?.serviceId,
      });

      const settledConfig = yield* syncDatabaseImageUpdates({
        projectId,
        environmentId,
        serviceId,
        desired: desiredImageUpdates,
        knownConfig: observedCluster.config,
      });

      const latestInstance =
        serviceMutated || instance === undefined
          ? ((yield* getDatabaseInstance(environmentId, serviceId)) ?? instance)
          : instance;
      const resolvedRegion =
        props.region !== undefined && !moved.patched && !moved.moved
          ? moved.region
          : (yield* readServicePlacement({
              environmentId,
              projectId,
              serviceId,
              legacy: latestInstance?.region,
              config: settledConfig,
            })).region;
      const latestVolume =
        volumeGrew && rootVolume.id.length > 0
          ? ((yield* getVolumeByInstanceId(rootVolume.id)) ?? rootVolume)
          : rootVolume;
      const attrs = yield* observeOutputs({
        service: current,
        instance: latestInstance,
        volume: latestVolume,
        proxy,
        highAvailability: observedCluster.resolved,
        projectId,
        environmentId,
        region: resolvedRegion,
        config: settledConfig,
      });
      yield* releasePreviousName;
      return attrs;
    }),

    delete: Effect.fn(function* ({ id, fqn, output, force }) {
      const { serviceId, environmentId, projectId } = output;
      const volume = yield* findDatabaseVolume({
        environmentId,
        projectId,
        serviceId,
        volumeInstanceId: output.volumeInstanceId,
        volumeId: output.volumeId,
      });
      const volumeId =
        output.volumeId !== undefined && output.volumeId.length > 0
          ? output.volumeId
          : (volume?.volumeId ?? "");
      const volumeInstanceId =
        output.volumeInstanceId !== undefined && output.volumeInstanceId.length > 0
          ? output.volumeInstanceId
          : (volume?.id ?? "");
      const recordedMemberIds =
        output.highAvailability === undefined
          ? []
          : [output.highAvailability.proxyServiceId, ...output.highAvailability.replicaServiceIds];
      yield* deleteDatabaseLifecycle({
        id,
        fqn,
        force,
        resourceType: "Redis",
        resourceName: output.name,
        projectId,
        environmentId,
        serviceId,
        frontServiceId: output.frontServiceId,
        tcpProxyId: output.tcpProxyId,
        rootVolume: { volumeId, volumeInstanceId, name: volume?.volume.name },
        recordedMemberIds,
        recordedVolumeIds: output.highAvailability?.volumeIds ?? [],
        recordedGroupId: output.highAvailability?.groupId,
        memberVolumeLabel: (candidate, row) =>
          row !== undefined ? `volume of ${row.volume.name}` : `Redis HA volume ${candidate}`,
        awaitGroupWorkflow: awaitWorkflow,
        inspectCluster: (clusterGroup) =>
          Effect.gen(function* () {
            const liveConfig = yield* readOptionalEnvironmentConfig(environmentId);
            const cluster = observeCluster(liveConfig?.services ?? {}, serviceId);
            return {
              memberIds: [
                ...(cluster?.proxyServiceId !== undefined ? [cluster.proxyServiceId] : []),
                ...(cluster?.replicaServiceIds ?? []),
              ],
              mountedVolumeIds: cluster?.memberVolumeIds ?? [],
              groupIds: [
                ...namedGroupIdsIn(liveConfig, clusterGroup),
                ...(cluster?.groupId !== undefined ? [cluster.groupId] : []),
              ],
            };
          }),
      });
    }),
  });

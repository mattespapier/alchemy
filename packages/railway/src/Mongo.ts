import type { EnvironmentConfig } from "@distilled.cloud/railway";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import { unwrapRedacted } from "alchemy/Util/data";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import {
  databaseFailureReason,
  deleteServiceInEnvironment,
  ownedProxyId,
  projectGroups,
  projectServices,
} from "./GraphQL.ts";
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
  templateRoleOf,
  waitForCluster,
  withClusterMemberNames,
  waitForWorkflow,
} from "./internal/databaseCluster.ts";
import {
  clusterMemberTargets,
  deleteDatabaseGroups,
  deleteDatabaseLifecycle,
  discardStagedDatabaseChanges,
  readOptionalStagedChanges,
} from "./internal/databaseDelete.ts";
import {
  awaitDatabaseRedeployment,
  claimDatabaseVolume,
  clipDatabaseName,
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
  listVolumeInstances,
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
  type TemplateConfig,
  waitForDatabaseDeployment,
  waitForDatabaseInstance,
  waitForDatabaseVolume,
} from "./internal/databaseService.ts";
import { deleteVolumeInEnvironment } from "./internal/environmentVolume.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { listLiveProjectServices } from "./internal/serviceQueries.ts";
import type { Project, ProjectRef } from "./Project.ts";
import type { Providers } from "./Providers.ts";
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

/** Railway's Mongo template, the one `railway add --database mongo` deploys. */
const MONGO_TEMPLATE_CODE = "mongo";
/** Railway's Mongo HA template, the one the dashboard's Convert to HA deploys. */
const MONGO_CLUSTER_TEMPLATE_CODE = "mongo-ha";
const MONGO_CLUSTER_IMAGE_REPOSITORY = "ghcr.io/railwayapp-templates/mongo-ha/mongo";
/**
 * The image a new Mongo boots on: the one Railway's Revert to Standalone
 * leaves, which runs plain standalone `mongod`.
 */
const MONGO_CLUSTER_IMAGE = `${MONGO_CLUSTER_IMAGE_REPOSITORY}:8.0`;
export const MONGO_PORT = 27017;
export const MONGO_URL_SECRET = "MONGO_URL";
export const MONGO_PUBLIC_URL_SECRET = "MONGO_PUBLIC_URL";

/**
 * Environment identity Mongo is deployed into. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`,
 * or an `{ environmentId }` stub.
 */
export type MongoEnvironment = { readonly environmentId: string };

/** Size of a high-availability Mongo, from Railway's Convert to HA options. */
export interface MongoHighAvailabilityOptions {
  /**
   * Replica data nodes added beside the primary. The replica set has one more
   * member than this (3, 5 or 7). Fixed once converted: a change fails with
   * {@link MongoHighAvailabilityReplicasImmutable}.
   *
   * @default 2
   */
  replicas?: 2 | 4 | 6;
  /**
   * HAProxy instances that route connections to the primary. Trial workspaces
   * allow 1. A change applies in place.
   *
   * @default 2
   */
  proxies?: 1 | 2;
}

/** A scheduled volume backup Railway takes of every data node. */
export type MongoBackupSchedule = "daily" | "weekly" | "monthly";

export interface MongoProps {
  /**
   * Parent Railway Project: a `Railway.Project`, an Effect that produces one, or
   * a `{ projectId, environmentId }` ref for a project Alchemy does not manage.
   * Changing it replaces Mongo.
   */
  project: Ref<Project | ProjectRef>;
  /**
   * Environment to deploy into. Accepts a `Railway.Project` (primary
   * environment), a `Railway.Environment`, or `{ environmentId }`.
   * Changing it replaces Mongo and deletes the old instance with its data.
   *
   * @default the project's primary environment, or the supplied `ProjectRef.environmentId`
   */
  environment?: Ref<MongoEnvironment>;
  /**
   * Service name. Unique per Project. If omitted, a unique name is
   * generated from the stack, stage and logical ID. Used as the private
   * hostname `{name}.railway.internal`. A rename keeps that hostname.
   *
   * @default generated from the stack, stage and logical ID
   */
  name?: string;
  /**
   * Region for the service instance and volume (`us-west2`, `us-east4`,
   * …). Changing it moves the database in place: Railway migrates the volume,
   * which causes downtime, and keeps its data. Take a backup first.
   *
   * @default Railway's default region
   */
  region?: string;
  /**
   * Rotation trigger. Changing it regenerates the root password through Railway's
   * Regenerate and redeploys every service that references it. On create and on
   * adoption the value is only recorded. Services holding a copied connection
   * string keep the old password until they redeploy.
   *
   * @default no rotation
   */
  passwordRotation?: string | number;
  /**
   * Expose Mongo on a public TCP proxy (`*.proxy.rlwy.net`) for
   * laptop access. In-service connections always use the private
   * hostname in `connectionUri`.
   *
   * When unset the database is private, and a proxy Mongo made is deleted.
   * A separate `Railway.TcpProxy` on the port is left alone. On an HA Mongo
   * the proxy is on its HAProxy service.
   *
   * @default false
   */
  public?: boolean;
  /**
   * Run Mongo as Railway's high-availability replica set. The service becomes the
   * primary, Railway adds replica nodes and HAProxy, and HAProxy routes every
   * connection to the primary. `true` uses Railway's defaults (2 replicas, 2
   * HAProxy instances).
   *
   * Setting it converts the database in place and keeps its data, after a
   * best-effort volume backup. Connections drop once, and both URIs move to
   * HAProxy. Setting it to `false`, or removing a value the previous props
   * set, reverts to a standalone Mongo on the primary's data:
   * the replica and HAProxy services and their volumes are deleted, since the
   * replicas only copied the primary and kept volumes would go on billing.
   * The conversion and the revert fail with {@link MongoStagedChangesPending}
   * when the environment holds other staged changes.
   *
   * @default unset: Railway's setting is left as it is, unless the previous props set it
   */
  highAvailability?: boolean | MongoHighAvailabilityOptions;
  /**
   * Scheduled volume backups, set on every data node. `[]` clears them, and so
   * does removing a value the previous props set. Unset otherwise leaves
   * whatever schedule the volume has. For a one-off backup use
   * `Railway.VolumeBackup`.
   *
   * @default unchanged
   */
  backups?: ReadonlyArray<MongoBackupSchedule>;
  /**
   * Volume size in MB, for every data node. Railway only grows a volume: a
   * smaller value fails with {@link MongoVolumeSizeCannotShrink} before anything
   * is changed.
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

/** The HA cluster around an HA Mongo. */
export interface MongoCluster {
  /** The Railway group holding the cluster, if Railway made one. */
  readonly groupId: string | undefined;
  /** The HAProxy service clients connect through. */
  readonly proxyServiceId: string;
  /** Name of the HAProxy service; its private hostname is in `connectionUri`. */
  readonly proxyName: string;
  /** HAProxy instances. */
  readonly proxies: number;
  /** Replica data-node services, beside the primary (`serviceId`). */
  readonly replicaServiceIds: ReadonlyArray<string>;
  /** The volumes of the HAProxy and replica services. */
  readonly volumeIds: ReadonlyArray<string>;
}

export type Mongo = Resource<
  "Railway.Mongo",
  MongoProps,
  {
    /** Railway service id for the Mongo container. */
    serviceId: string;
    /** Physical service name. Private hostname defaults to `{name}.railway.internal`. */
    name: string;
    /** Parent Railway project id. */
    projectId: string;
    /** Environment the instance is deployed in. */
    environmentId: string;
    /** Observed `source.image`, which Railway's template sets. */
    image: string | undefined;
    /**
     * Observed image update policy (`source.autoUpdates`), schedule sorted
     * by day and hour. `undefined` when Railway has none or when the
     * environment config could not be read.
     */
    imageUpdates: ObservedImageUpdates | undefined;
    /** Observed region, if Railway reported one. */
    region: string | undefined;
    /** Volume id holding `/data/db`. */
    volumeId: string;
    /** Volume instance id in the target environment. */
    volumeInstanceId: string;
    /** Observed size of the primary data volume in megabytes, if known. */
    volumeSizeMB: number | undefined;
    /** Observed backup schedules on the primary data volume, if known. */
    backups: ReadonlyArray<MongoBackupSchedule> | undefined;
    /** The service holding the connection variables: HAProxy on HA, otherwise the database. */
    frontServiceId: string;
    /** TCP proxy id, when `public` is enabled. */
    tcpProxyId: string | undefined;
    /** Public proxy hostname (`*.proxy.rlwy.net`). */
    tcpProxyDomain: string | undefined;
    /** Public proxy port. Pair with `tcpProxyDomain`. */
    tcpProxyPort: number | undefined;
    /** Root username, from the template's `MONGOUSER`. */
    user: string;
    /**
     * Private Mongo URI, the template's `MONGO_URL`, password included.
     * Prefer {@link ConnectMongo} from a {@link Service}.
     */
    connectionUri: Redacted.Redacted<string>;
    /** Public TCP-proxy URI, password included. Empty unless `public` is true. */
    publicConnectionUri: Redacted.Redacted<string>;
    /** The HA cluster when `highAvailability` is set. Both URIs then point at its HAProxy service. */
    highAvailability: MongoCluster | undefined;
  },
  never,
  Providers,
  MongoLookup
>;

/**
 * Props for {@link Mongo.lookup}: find a MongoDB service this stack
 * doesn't manage by its project, environment and id.
 */
export interface MongoLookup {
  /** Railway project id. */
  projectId: string;
  /** Railway environment id. */
  environmentId: string;
  /** Railway service id of the MongoDB container. */
  serviceId: string;
}

const MongoResource = Resource<Mongo>("Railway.Mongo");

/**
 * A Railway.Mongo is Railway's own MongoDB template, deployed as
 * `railway add --database mongo` deploys it: Railway owns the image, the
 * credentials, the `MONGO*` and `MONGO_URL` variables and the volume at
 * `/data/db`, so its dashboard and CLI flows keep working on it. Alchemy adds
 * the name, region, an optional TCP proxy, high availability, backup schedules,
 * volume size and password rotation.
 *
 * The service boots on `ghcr.io/railwayapp-templates/mongo-ha/mongo:8.0`, the
 * image Railway's Revert to Standalone leaves, with no start command. That is
 * the image Railway's HA conversion accepts.
 *
 * Private hostname defaults to `{name}.railway.internal`, and to
 * HAProxy's with `highAvailability`. From a {@link Service}, yield
 * {@link ConnectMongo}. From a laptop, use `publicConnectionUri`. The IaC
 * helper is {@link mongo}. See Railway's
 * [MongoDB guide](https://docs.railway.com/databases/mongodb).
 *
 * ### Create Mongo
 * Pass a Project. Railway's template generates the user, password and volume.
 * The database is private unless `public: true`.
 *
 * **Example:** Generated name
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const db = yield* Railway.Mongo("Db", { project: site });
 * ```
 *
 * :::caution[Changing `project` or `environment` replaces Mongo]
 * A new service and volume are created and the old ones are deleted. Data is
 * not copied.
 * :::
 *
 * ### Connect from a Service
 * Yield `ConnectMongo` inside init. Provide
 * {@link ConnectMongoHttp}. Pass `conn.connectionString` to the
 * MongoDB driver (or {@link pingMongo}). The binding packs the private
 * URI (`{name}.railway.internal` by default, HAProxy's with `highAvailability`).
 *
 * **Example:** Bind and ping
 * ```typescript
 * import * as Railway from "@alchemy.run/railway";
 * import * as Effect from "effect/Effect";
 * import * as HttpServerResponse from "effect/http/HttpServerResponse";
 *
 * export const Site = Railway.Project("Site");
 * export const Db = Railway.Mongo("Db", { project: Site });
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url, build: { install: ["mongodb"] } },
 *   Effect.gen(function* () {
 *     const conn = yield* Railway.ConnectMongo(Db);
 *     return {
 *       fetch: Effect.gen(function* () {
 *         const url = yield* conn.connectionString;
 *         const ping = yield* Railway.pingMongo(url);
 *         return yield* HttpServerResponse.json(ping);
 *       }),
 *     };
 *   }).pipe(Effect.provide(Railway.ConnectMongoHttp)),
 * ) {}
 * ```
 *
 * ### Public TCP
 * `public: true` creates a TCP proxy on 27017.
 * `publicConnectionUri` is `{domain}:{proxyPort}` for laptop access.
 *
 * **Example:** Public TCP proxy
 * ```typescript
 * const db = yield* Railway.Mongo("Db", {
 *   project: site,
 *   public: true,
 * });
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
 *   env: { MONGO_URL: db.connectionUri },
 * });
 * ```
 *
 * **Example:** Read the plain URI at deploy time
 * ```typescript
 * import * as Output from "alchemy/Output";
 * import * as Redacted from "effect/Redacted";
 *
 * const url = db.publicConnectionUri.pipe(Output.map(Redacted.value));
 * ```
 *
 * ### Region
 * `region` places the service and its volume. Changing it moves the database
 * in place: Railway migrates the volume, and the database is down meanwhile.
 * If Railway does not finish the move, the deploy fails with
 * `MongoRegionMoveFailed` and the database is not recreated.
 *
 * **Example:** Pin a region
 * ```typescript
 * const db = yield* Railway.Mongo("Db", {
 *   project: site,
 *   region: "europe-west4-drams3a",
 * });
 * ```
 *
 * ### High availability
 * `highAvailability` runs Mongo as Railway's replica set behind HAProxy, and
 * `connectionUri` points at HAProxy. Turning it on converts the database in
 * place and keeps its data; connections drop once. `proxies` changes in place.
 * `replicas` is fixed once converted: a change fails with
 * `MongoHighAvailabilityReplicasImmutable`.
 *
 * **Example:** A replica set of three with one HAProxy
 * ```typescript
 * const db = yield* Railway.Mongo("Db", {
 *   project: site,
 *   highAvailability: { replicas: 2, proxies: 1 },
 * });
 * ```
 *
 * Removing `highAvailability` reverts to a standalone Mongo on the primary's
 * data, as
 * Railway's Revert to Standalone does. Alchemy then deletes the replica and
 * HAProxy services and their volumes: the replicas only copied the primary,
 * and Railway would keep billing for the volumes it leaves behind. Railway
 * refuses a revert while the primary is not the cluster's leader.
 *
 * ### Backups and volume size
 * `backups` sets Railway's scheduled volume backups on every data node.
 * `volumeSizeMB` grows every data node's volume, in MB. Railway cannot shrink a
 * volume, so a smaller value fails with `MongoVolumeSizeCannotShrink`.
 *
 * **Example:** Daily backups on a 10 GB volume
 * ```typescript
 * const db = yield* Railway.Mongo("Db", {
 *   project: site,
 *   backups: ["daily"],
 *   volumeSizeMB: 10_000,
 * });
 * ```
 *
 * ### Image update policy
 * `imageUpdates` sets which new versions of the database image Railway takes
 * (`source.autoUpdates`): `type` is `disabled`, `patch` or `minor`, `tagMode`
 * is `semver` or `sha`, and `schedule` lists the weekly UTC windows (`day` 0
 * is Sunday, `endHour` is exclusive). Omit it to leave Railway's current
 * policy alone; changing it does not redeploy the database.
 *
 * **Example:** Patch updates on Saturday mornings
 * ```typescript
 * const db = yield* Railway.Mongo("Db", {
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
 * Change `passwordRotation` to have Railway generate a new root password and
 * redeploy the services that reference it.
 *
 * **Example:** Rotate
 * ```typescript
 * const db = yield* Railway.Mongo("Db", {
 *   project: site,
 *   passwordRotation: "2026-11",
 * });
 * ```
 *
 * ### Protecting the data
 * Moving a Mongo to another project or environment replaces it, and the old
 * one is deleted with its data. `RemovalPolicy.protect()` (from
 * `alchemy/RemovalPolicy`) fails any plan that would replace or delete it.
 * `RemovalPolicy.retain()` keeps the database on Railway when the stack stops
 * managing it.
 *
 * **Example:** Protect it in production
 * ```typescript
 * const db = yield* Railway.Mongo("Db", { project: site }).pipe(
 *   RemovalPolicy.protect(stack.stage === "prod"),
 * );
 * ```
 *
 * ### Migrating from an earlier alchemy Railway.Mongo <!-- api-prose -->
 * A Mongo created by an earlier version of alchemy's provider, which deployed
 * a plain image instead of Railway's Mongo template, is not upgraded in place:
 * `reconcile` refuses it with `Railway.MongoTemplateMismatch` before making
 * any cloud write, leaving data and existing proxies untouched, while `read`
 * and `lookup` keep working.
 *
 * **Recommended path (before upgrading):** Add `RemovalPolicy.retain()` to
 * the existing database and run `alchemy deploy` while still on the prior
 * release. Then upgrade, remove the old declaration (referencing it via
 * `Railway.Mongo.lookup({ projectId, environmentId, serviceId })` if
 * services still need its URI during cutover), deploy a new managed
 * `Railway.Mongo` under a new logical id, copy the data with `mongodump`
 * and `mongorestore`, switch your bindings to the new database, and delete
 * the old service in Railway.
 *
 * **If you already upgraded first:** Add `RemovalPolicy.retain()` to the
 * existing database and run `alchemy deploy`. Alchemy persists the retain
 * policy before `reconcile` fails with `Railway.MongoTemplateMismatch` and
 * makes no cloud writes. On the next deploy, remove the old declaration
 * (referencing it with `Railway.Mongo.lookup({ projectId, environmentId, serviceId })`
 * during cutover if needed) so Alchemy drops it from state without deleting
 * the database, then deploy the new `Railway.Mongo` under a new logical id,
 * copy data with `mongodump` and `mongorestore`, switch bindings, and delete
 * the old service in Railway.
 *
 * ### Module-scope declarations
 * Resource-valued props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope Mongo
 * ```typescript
 * // src/db.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Db = Railway.Mongo("Db", { project: Site });
 * ```
 *
 * ### Destroying needs project Admin <!-- api-prose -->
 * Only a project Admin can delete a Railway service. A "Can edit" member can
 * deploy and update this Mongo, but destroy fails with
 * `Railway.DeleteNeedsAdmin` and the Mongo stays in state. Destroy again with
 * an Admin token.
 *
 * ### Railway Infrastructure as Code ownership <!-- api-prose -->
 * Alchemy claims the Mongo's name, at `service.<name>` and
 * `database.<name>`, under this stage's named partial,
 * `alchemy-<stack>-<stage>-<hash>`, so `railway config apply` leaves it
 * alone. A name another partial claims fails with
 * `Railway.OwnershipConflict`. An existing Mongo with no state under a
 * foreign claim is taken over only with `--adopt`, which also moves the
 * claim to this stage. While it creates a Mongo under a `name` you give,
 * the stage also claims a placeholder address,
 * `service.alchemy-pending-<fqnHash>-<nameHash>`, so the next deploy after an interrupted
 * create finds the service it left. Both show in
 * `railway config partials list`. Destroy releases them. Releasing needs
 * environment `ADMIN`: without it the claims stay, and the destroy logs the
 * `railway config partials release` command an admin can run.
 *
 * ### Looking up an existing MongoDB service
 * `Mongo.lookup` references a MongoDB service Alchemy doesn't manage (created in
 * the Railway dashboard or by another stack). It is read during
 * plan/deploy, never created, updated or deleted.
 *
 * **Example:** Connect to an existing MongoDB
 * ```typescript
 * const db = Railway.Mongo.lookup({
 *   projectId: "a1b2c3d4-…",
 *   environmentId: "e5f6a7b8-…",
 *   serviceId: "c9d0e1f2-…",
 * });
 * ```
 *
 * @resource
 * @product MongoDB
 */
export const Mongo: typeof MongoResource = Object.assign(
  (id: string, props: MongoProps | Effect.Effect<MongoProps, never, Providers>) =>
    MongoResource(id, resolveDatabaseProps(props)),
  MongoResource,
);

/** Alias of {@link Mongo}, matching Railway's `mongo()` helper. */
export const mongo = Mongo;

export class MongoNotCreated extends Data.TaggedError("Railway.MongoNotCreated")<{
  resourceName: string;
  projectId: string;
}> {
  override get message(): string {
    return `Railway did not return a Mongo service named "${this.resourceName}" from its template in project ${this.projectId} after deploying it.`;
  }
}

export class MongoProjectRequired extends Data.TaggedError("Railway.MongoProjectRequired")<{
  message: string;
}> {}

/**
 * The Mongo service was created by an earlier version of alchemy's
 * Railway.Mongo, which deployed a plain image instead of Railway's Mongo
 * template. Nothing was changed.
 */
export class MongoTemplateMismatch extends Data.TaggedError("Railway.MongoTemplateMismatch")<{
  /** The existing Railway service. */
  serviceId: string;
  /** The existing service's name. */
  resourceName: string;
}> {
  override get message(): string {
    return `Railway.Mongo "${this.resourceName}" (service ${this.serviceId}) was created by an earlier version of alchemy's Railway.Mongo, which deployed a plain image instead of Railway's Mongo template. Upgrading it in place could lose its data, so nothing was changed. Follow the migration steps in the changelog.`;
  }
}

/** Railway's template no longer has the shape Alchemy deploys. Nothing was deployed. */
export class MongoTemplateUnsupported extends Data.TaggedError("Railway.MongoTemplateUnsupported")<{
  code: string;
  detail: string;
}> {
  override get message(): string {
    return `Railway's "${this.code}" template cannot be deployed as Alchemy expects: ${this.detail}`;
  }
}

/** A Railway workflow that a Mongo step waits on ended in an error, or never ended. */
export class MongoWorkflowFailed extends Data.TaggedError("Railway.MongoWorkflowFailed")<{
  /** The step that started the workflow, such as `deploying the mongo template`. */
  workflow: string;
  workflowId?: string;
  error: string;
}> {
  override get message(): string {
    return `Railway workflow${this.workflowId !== undefined ? ` ${this.workflowId}` : ""} (${this.workflow}) failed: ${this.error}`;
  }
}

export class MongoDeployFailed extends Data.TaggedError("Railway.MongoDeployFailed")<{
  serviceId: string;
  status: string;
  deploymentId: string | undefined;
  /** The errors Railway recorded in the deployment's events, or else the last lines of its log. */
  reason?: string;
}> {
  override get message(): string {
    const summary = `Railway Mongo service ${this.serviceId} did not deploy successfully (deployment ${this.deploymentId ?? "none"}, status ${this.status})`;
    return this.reason === undefined ? `${summary}.` : `${summary}: ${this.reason}`;
  }
}

export class MongoVolumeNotCreated extends Data.TaggedError("Railway.MongoVolumeNotCreated")<{
  serviceId: string;
}> {
  override get message(): string {
    return `Railway's Mongo template left no volume on service ${this.serviceId}.`;
  }
}

export class MongoCommandError extends Data.TaggedError("Railway.MongoCommandError")<{
  cause: unknown;
}> {
  override get message(): string {
    if (this.cause instanceof Error) return this.cause.message;
    if (
      typeof this.cause === "object" &&
      this.cause !== null &&
      "message" in this.cause &&
      typeof this.cause.message === "string"
    ) {
      return this.cause.message;
    }
    return String(this.cause);
  }
}

/**
 * Railway did not finish moving the Mongo volume to the requested region. The
 * database is not recreated.
 */
export class MongoRegionMoveFailed extends Data.TaggedError("Railway.MongoRegionMoveFailed")<{
  /** Railway service id of the Mongo container. */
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
    const summary = `Railway Mongo volume ${this.volumeId} did not move to ${this.region} (it is ${this.state ?? "unknown"} in ${this.observed ?? "no region"})`;
    return this.reason === undefined ? `${summary}.` : `${summary}: ${this.reason}`;
  }
}

/**
 * The environment holds changes someone else staged, which committing
 * Alchemy's change would deploy with it. Nothing was committed. A refusal
 * during a conversion comes after Alchemy has staged the cluster, which it then
 * discards.
 */
export class MongoStagedChangesPending extends Data.TaggedError(
  "Railway.MongoStagedChangesPending",
)<{
  environmentId: string;
  serviceId: string;
}> {
  override get message(): string {
    return `Railway environment ${this.environmentId} holds staged changes, which committing Alchemy's change to Mongo service ${this.serviceId} would deploy. Deploy or discard them in Railway, then deploy again.`;
  }
}

/**
 * A Mongo cannot become or stay the high-availability cluster asked for.
 * `size` means the template does not offer the size, `image` that it does not
 * support the image, and `proxies` that the HAProxy service has no region to
 * scale. Nothing is committed.
 */
export class MongoHighAvailabilityNotEligible extends Data.TaggedError(
  "Railway.MongoHighAvailabilityNotEligible",
)<{
  serviceId: string;
  reason: "size" | "image" | "proxies";
  detail: string;
}> {
  override get message(): string {
    return `Railway Mongo service ${this.serviceId} cannot become the high-availability cluster asked for (${this.reason}): ${this.detail}`;
  }
}

/**
 * The props ask a high-availability Mongo for another number of replicas.
 * Railway has no mutation that resizes a cluster, so Alchemy does not change
 * it. Nothing was changed.
 */
export class MongoHighAvailabilityReplicasImmutable extends Data.TaggedError(
  "Railway.MongoHighAvailabilityReplicasImmutable",
)<{
  serviceId: string;
  observed: number;
  desired: number;
}> {
  override get message(): string {
    return `Railway Mongo service ${this.serviceId} is a high-availability cluster with ${this.observed} replicas, and the props ask for ${this.desired}. Railway cannot resize a cluster in place: restore ${this.observed}, remove \`highAvailability\` and set it again, or create a new Mongo under another logical id.`;
  }
}

/** Railway did not finish the high-availability conversion or revert it accepted. */
export class MongoHighAvailabilityConversionFailed extends Data.TaggedError(
  "Railway.MongoHighAvailabilityConversionFailed",
)<{
  serviceId: string;
  direction: "convert" | "revert";
  reason: string;
}> {
  override get message(): string {
    return this.direction === "convert"
      ? `Railway Mongo service ${this.serviceId} did not finish converting to high availability: ${this.reason}`
      : `Railway Mongo service ${this.serviceId} did not finish reverting to standalone: ${this.reason}`;
  }
}

/** `volumeSizeMB` is smaller than a data node's volume. Railway only grows volumes. Nothing was changed. */
export class MongoVolumeSizeCannotShrink extends Data.TaggedError(
  "Railway.MongoVolumeSizeCannotShrink",
)<{
  serviceId: string;
  volumeId: string;
  /** The volume's size in MB. */
  sizeMB: number;
  /** The `volumeSizeMB` asked for, in MB. */
  desiredMB: number;
}> {
  override get message(): string {
    return `Railway Mongo volume ${this.volumeId} of service ${this.serviceId} holds ${this.sizeMB} MB, and \`volumeSizeMB\` asks for ${this.desiredMB} MB. Railway cannot shrink a volume: set \`volumeSizeMB\` to ${this.sizeMB} or more.`;
  }
}

/** Waits for a workflow Railway started, as the CLI does after each template step. */
const awaitWorkflow = (workflowId: string | null | undefined, step: string) =>
  waitForWorkflow({
    workflowId,
    step,
    onFailed: ({ workflowId, step, status, error }) =>
      new MongoWorkflowFailed({
        workflowId,
        workflow: step,
        error: status === "Error" ? (error ?? "failed") : "still running after 6 minutes",
      }),
  });

/** Waits on the latest deployment, Railway's own on a new Mongo. Alchemy never deploys a fresh volume. */
const waitForDeployed = (environmentId: string, serviceId: string) =>
  waitForDatabaseDeployment("Railway.Mongo", environmentId, serviceId, undefined, {
    times: 72,
  }).pipe(
    Effect.flatMap(
      Effect.fnUntraced(function* (deployed) {
        if (!deployReady(deployed.status)) {
          const reason = yield* databaseFailureReason(deployed.deploymentId);
          return yield* new MongoDeployFailed({
            serviceId,
            status: deployed.status ?? "none",
            deploymentId: deployed.deploymentId,
            reason,
          });
        }
        return deployed.instance;
      }),
    ),
  );

/** Waits for the deployment a committed change starts, after the one before it. */
const requireRedeployed = Effect.fn(function* (
  environmentId: string,
  serviceId: string,
  previousId: string | undefined,
) {
  const redeployed = yield* awaitDatabaseRedeployment(
    "Railway.Mongo",
    environmentId,
    serviceId,
    previousId,
    { times: 30, interval: "2 seconds", waitTimes: 72 },
  );
  if (redeployed === undefined) {
    return yield* waitForDeployed(environmentId, serviceId);
  }
  if (!deployReady(redeployed.status)) {
    const reason = yield* databaseFailureReason(redeployed.deploymentId);
    return yield* new MongoDeployFailed({
      serviceId,
      status: redeployed.status ?? "none",
      deploymentId: redeployed.deploymentId,
      reason,
    });
  }
  return redeployed.instance;
});

const isMongoImage = (image: string | null | undefined) =>
  image != null && /(^|\/)mongo(:|$)/i.test(image);

const publicUri = (
  user: string | undefined,
  password: string | undefined,
  domain: string,
  port: number,
) =>
  user === undefined || password === undefined
    ? ""
    : `mongodb://${encodeURIComponent(user)}:${encodeURIComponent(password)}@${domain}:${port}`;

/**
 * `root` holds the template's credentials; `front` is the service clients reach,
 * HAProxy on an HA Mongo, which Railway moves `MONGO_URL` and `MONGO_PUBLIC_URL` to.
 */
const toAttrs = (input: {
  service: { readonly id: string; readonly name: string };
  instance: CloudAttributeInstance | undefined;
  imageUpdates: ObservedImageUpdates | undefined;
  volume: CloudInstance | undefined;
  backups: ReadonlyArray<MongoBackupSchedule> | undefined;
  proxy: CloudProxy | undefined;
  projectId: string;
  environmentId: string;
  region: string | undefined;
  root: Readonly<Record<string, string>>;
  front: Readonly<Record<string, string>>;
  highAvailability: MongoCluster | undefined;
}): Mongo["Attributes"] => {
  const user = input.root.MONGOUSER ?? input.root.MONGO_INITDB_ROOT_USERNAME;
  const password = input.root.MONGOPASSWORD ?? input.root.MONGO_INITDB_ROOT_PASSWORD;
  const domain = input.proxy !== undefined ? normalizeDomain(input.proxy.domain) : undefined;
  const port = input.proxy?.proxyPort;
  return {
    serviceId: input.service.id,
    name: input.service.name,
    projectId: input.projectId,
    environmentId: input.environmentId,
    image: input.instance?.source?.image ?? undefined,
    imageUpdates: input.imageUpdates,
    region: input.region,
    volumeId: input.volume?.volumeId || input.volume?.volume.id || "",
    volumeInstanceId: input.volume?.id ?? "",
    volumeSizeMB: input.volume?.sizeMB,
    backups: input.backups,
    frontServiceId: input.highAvailability?.proxyServiceId ?? input.service.id,
    tcpProxyId: input.proxy?.id,
    tcpProxyDomain: domain,
    tcpProxyPort: port,
    user: user ?? "",
    connectionUri: Redacted.make(
      input.front[MONGO_URL_SECRET] ?? input.root[MONGO_URL_SECRET] ?? "",
    ),
    publicConnectionUri: Redacted.make(
      domain === undefined || domain.length === 0 || port === undefined
        ? ""
        : (input.front[MONGO_PUBLIC_URL_SECRET] ?? "").length > 0
          ? input.front[MONGO_PUBLIC_URL_SECRET]!
          : publicUri(user, password, domain, port),
    ),
    highAvailability: input.highAvailability,
  };
};

/**
 * Ping a MongoDB deployment. Used from tests over the public TCP proxy
 * and from a {@link Service} with {@link ConnectMongo}. Accepts the
 * `Redacted` URI. Needs the `mongodb` package.
 *
 * **Example:** Ping over a connection URI
 * ```typescript
 * import * as Config from "effect/Config";
 * import * as Railway from "@alchemy.run/railway";
 *
 * const url = yield* Config.Redacted("MONGO_PUBLIC_URL");
 * const { ok } = yield* Railway.pingMongo(url);
 * ```
 */
export const pingMongo = (
  url: string | Redacted.Redacted<string>,
): Effect.Effect<{ ok: number }, MongoCommandError> =>
  Effect.tryPromise({
    try: () => import("mongodb"),
    catch: (cause) => new MongoCommandError({ cause }),
  }).pipe(
    Effect.flatMap(({ MongoClient }) =>
      Effect.acquireUseRelease(
        Effect.try({
          try: () =>
            new MongoClient(unwrapRedacted(url), {
              directConnection: true,
              serverSelectionTimeoutMS: 8000,
            }),
          catch: (cause) => new MongoCommandError({ cause }),
        }),
        (client) =>
          Effect.tryPromise({
            try: () => client.connect(),
            catch: (cause) => new MongoCommandError({ cause }),
          }).pipe(
            Effect.flatMap(() =>
              Effect.tryPromise({
                try: () => client.db("admin").command({ ping: 1 }),
                catch: (cause) => new MongoCommandError({ cause }),
              }),
            ),
            Effect.map((result) => ({ ok: Number(result.ok) })),
          ),
        (client) =>
          Effect.tryPromise({
            try: () => client.close(),
            catch: (cause) => new MongoCommandError({ cause }),
          }).pipe(Effect.ignore),
      ),
    ),
  );

/**
 * Observe a Mongo from its last known attributes or its props. `lookup`
 * passes the ids it was given as a partial `output`, as a refresh would.
 */
const readMongoAttributes = Effect.fn(function* ({
  id,
  fqn,
  olds,
  output,
  previous,
}: {
  id: string;
  fqn?: string;
  olds?: MongoProps;
  output?: Partial<Mongo["Attributes"]>;
  previous?: Partial<Mongo["Attributes"]>;
}) {
  const target = yield* readDatabaseTarget({ id, olds, output });
  if (target === undefined) return undefined;
  const {
    projectId: resolvedProjectId,
    environmentId: resolvedEnvId,
    service: found,
    instance,
  } = target;
  const volume = yield* findDatabaseVolume({
    environmentId: resolvedEnvId,
    projectId: resolvedProjectId,
    serviceId: found.id,
    volumeInstanceId: output?.volumeInstanceId,
    volumeId: output?.volumeId,
  });
  const placement = yield* readServicePlacement({
    environmentId: resolvedEnvId,
    projectId: resolvedProjectId,
    serviceId: found.id,
    legacy: instance.region,
  });
  const observedCluster = yield* observeDatabaseCluster(resolvedEnvId, found.id, placement.config);
  const cluster = observedCluster.resolved;
  const frontId = cluster?.proxyServiceId ?? found.id;
  const wantProxy =
    olds === undefined || olds.public === true || ownedProxyId(olds, output) !== undefined;
  const portProxy = wantProxy ? yield* findProxy(resolvedEnvId, frontId, MONGO_PORT) : undefined;
  const proxy =
    portProxy !== undefined &&
    (olds === undefined || olds.public === true || portProxy.id === ownedProxyId(olds, output))
      ? portProxy
      : undefined;
  const root = yield* readDatabaseVariables(resolvedProjectId, resolvedEnvId, found.id);
  const front =
    frontId !== found.id
      ? yield* readDatabaseVariables(resolvedProjectId, resolvedEnvId, frontId)
      : root;
  const backups =
    volume !== undefined && volume.id.length > 0
      ? yield* observedDatabaseBackups(volume.id)
      : undefined;
  const attrs = toAttrs({
    service: found,
    instance,
    imageUpdates: databaseImageUpdatesFromConfig(
      observedCluster.config ?? placement.config,
      found.id,
    ),
    volume,
    backups,
    proxy,
    projectId: resolvedProjectId,
    environmentId: resolvedEnvId,
    region: placement.region,
    root,
    front,
    highAvailability: cluster,
  });
  if (output !== undefined) return attrs;
  return yield* judgeFoundDatabase(attrs, fqn, previous);
});

/**
 * The `major.minor` series the cluster pins its images to. A bare major, such as
 * `mongo:8`, floats across minors, so it has no series.
 */
const mongoClusterSeries = (image: string | null | undefined) => {
  if (image == null) return undefined;
  const match =
    /^(?:(?:docker\.io\/)?(?:library\/)?mongo|ghcr\.io\/railwayapp-templates\/mongo-ha\/mongo):(\d+)\.(\d+)(?:\.\d+)?$/.exec(
      image,
    );
  return match === null
    ? undefined
    : { major: Number(match[1]), series: `${match[1]}.${match[2]}` };
};

const clusterMemberNames = (rootName: string): ReadonlySet<string> =>
  new Set([
    clipDatabaseName(rootName, "-ha"),
    ...Array.from({ length: 8 }, (_, index) => clipDatabaseName(rootName, `-${index + 2}`)),
  ]);

/**
 * The `mongo-ha` template config as the dashboard sends it back. Every member is
 * named after the root so two clusters in one project never collide.
 */
const conversionConfig = (input: {
  serviceId: string;
  config: TemplateConfig;
  rootName: string;
  shape: MongoHighAvailabilityOptions;
  major: number;
  series: string;
}) =>
  Effect.gen(function* () {
    const unsupported = (reason: MongoHighAvailabilityNotEligible["reason"], detail: string) =>
      new MongoHighAvailabilityNotEligible({ serviceId: input.serviceId, reason, detail });
    const serviceList = Object.values(input.config.services);
    const root = serviceList.find((service) => templateRoleOf(service) === "root");
    const edge = serviceList.find((service) => templateRoleOf(service) === "edge");
    const hasReplica = serviceList.some((service) => templateRoleOf(service) === "replica");
    if (root === undefined || edge === undefined || !hasReplica) {
      return yield* new MongoTemplateUnsupported({
        code: MONGO_CLUSTER_TEMPLATE_CODE,
        detail: "it no longer has a root, replica and edge service",
      });
    }
    const majors = root.haConversionConfig?.supportedImageMajorVersions ?? undefined;
    if (majors !== undefined && !majors.includes(input.major)) {
      return yield* unsupported(
        "image",
        `Railway's cluster supports MongoDB ${majors.join(", ")}, not ${input.major}`,
      );
    }

    const services = yield* withClusterMemberNames(input.config.services, {
      serviceId: input.serviceId,
      rootName: input.rootName,
      numberedRoles: ["replica"],
      restampOrder: "afterRename",
      replicas: input.shape.replicas ?? 2,
      proxies: input.shape.proxies ?? 2,
      onInvalidSize: ({ field, allowed, desired }) =>
        unsupported(
          "size",
          `Railway offers ${allowed.join(", ")} ${field === "proxies" ? "HAProxy instances" : field}, not ${desired}`,
        ),
    });

    const image = `${MONGO_CLUSTER_IMAGE_REPOSITORY}:${input.series}`;
    const replicaNames = Object.values(services)
      .filter((service) => templateRoleOf(service) === "replica")
      .map((service) => service.name ?? "")
      .filter((name) => name.length > 0)
      .sort((a, b) => a.localeCompare(b, "en", { numeric: true }));
    const nodes = [input.rootName, ...replicaNames]
      .map((name) => `\${{${name}.RAILWAY_PRIVATE_DOMAIN}}:\${{${input.rootName}.MONGO_PORT}}`)
      .join(",");

    const configured = Object.entries(services).map(([key, service]) => {
      const role = templateRoleOf(service);
      const variables =
        service.variables == null
          ? undefined
          : Object.fromEntries(
              Object.entries(service.variables).map(([name, variable]) => [
                name,
                (name === "RS_SEEDS" || name === "MONGO_NODES") && variable?.defaultValue != null
                  ? { ...variable, defaultValue: nodes }
                  : variable,
              ]),
            );
      return [
        key,
        {
          ...service,
          ...(role === "root" || role === "replica"
            ? { source: { ...service.source, image } }
            : {}),
          ...(role === "root" ? { deploy: { ...service.deploy, startCommand: null } } : {}),
          ...(variables !== undefined ? { variables } : {}),
        },
      ] as const;
    });
    return { ...input.config, services: Object.fromEntries(configured) } satisfies TemplateConfig;
  });

const failUnreadyMember = (
  unready: ReadonlyArray<{
    readonly id: string;
    readonly deploymentId: string | undefined;
    readonly status: string;
  }>,
) =>
  Effect.gen(function* () {
    const failed = unready[0]!;
    const reason = yield* databaseFailureReason(failed.deploymentId);
    return yield* new MongoDeployFailed({
      serviceId: failed.id,
      status: failed.status,
      deploymentId: failed.deploymentId,
      reason,
    });
  });

/**
 * Converts a standalone Mongo to Railway's HA replica set, as the dashboard's
 * Convert to HA does: back the volume up, stage the `mongo-ha` template on the
 * service, name its group, commit, wait for the commit to apply, and wait for
 * every cluster member to deploy.
 */
const enableCluster = (input: {
  /** The converting resource, whose claim marks the staged group as its own. */
  fqn: string;
  /** The name the staged group takes, by which a stopped run's group is found. */
  groupName: string;
  projectId: string;
  environmentId: string;
  serviceId: string;
  rootName: string;
  volumeId: string;
  volumeInstanceId: string;
  image: string | null | undefined;
  startCommand: string | null | undefined;
  rootDeploymentBefore: string | undefined;
  shape: MongoHighAvailabilityOptions;
}) => {
  const { environmentId, serviceId } = input;
  return enableHighAvailability({
    engine: "Mongo",
    fqn: input.fqn,
    projectId: input.projectId,
    environmentId,
    serviceId,
    groupName: input.groupName,
    templateCode: MONGO_CLUSTER_TEMPLATE_CODE,
    volumeId: input.volumeId,
    volumeInstanceId: input.volumeInstanceId,
    startCommand: input.startCommand,
    rootDeploymentBefore: input.rootDeploymentBefore,
    commitMessage: `Alchemy: convert ${input.rootName} to HA`,
    commitStep: "committing the HA conversion",
    pollStagedConversion: true,
    buildConfig: (serializedConfig) =>
      Effect.gen(function* () {
        const series = mongoClusterSeries(input.image);
        if (series === undefined) {
          return yield* new MongoHighAvailabilityNotEligible({
            serviceId,
            reason: "image",
            detail: `it runs ${input.image ?? "no image"}, and Railway pins a cluster to a mongo image's major.minor series.`,
          });
        }
        const parsedTemplate = yield* parseTemplateJson(
          serializedConfig,
          (detail) => new MongoTemplateUnsupported({ code: MONGO_CLUSTER_TEMPLATE_CODE, detail }),
        );
        return yield* conversionConfig({
          serviceId,
          config: parsedTemplate,
          rootName: input.rootName,
          shape: input.shape,
          major: series.major,
          series: series.series,
        });
      }),
    awaitWorkflow,
    onBackupWorkflowFailed: ({ workflowId, error }) =>
      new MongoWorkflowFailed({
        ...(workflowId !== undefined ? { workflowId } : {}),
        workflow: "backing the volume up before HA",
        error,
      }),
    onForeignStaged: () => new MongoStagedChangesPending({ environmentId, serviceId }),
    onNothingStaged: () =>
      new MongoHighAvailabilityConversionFailed({
        serviceId,
        direction: "convert",
        reason: "Railway did not stage the cluster within a minute of accepting the template",
      }),
    onClusterTimeout: () =>
      new MongoHighAvailabilityConversionFailed({
        serviceId,
        direction: "convert",
        reason:
          'after 60 seconds the committed environment config holds no HAProxy member (clusterRole "edge")',
      }),
    readCluster: readDatabaseCluster(environmentId, serviceId).pipe(
      Effect.map((cluster) =>
        cluster !== undefined && cluster.proxyServiceId !== undefined ? cluster : undefined,
      ),
    ),
    memberIdsOf: (cluster) => [
      ...(cluster.proxyServiceId !== undefined ? [cluster.proxyServiceId] : []),
      ...cluster.replicaServiceIds,
    ],
    onUnready: failUnreadyMember,
    customRollback: ({
      existingGroupIds,
      existingServiceIds,
      preserveVolumeIds,
      templateGroup,
      stagedNewServiceIds,
      stagedNewVolumeIds,
      stagedGroupIds,
    }) =>
      rollBackStagedConversion({
        fqn: input.fqn,
        rootName: input.rootName,
        groupName: input.groupName,
        projectId: input.projectId,
        environmentId,
        serviceId,
        templateGroup,
        existingGroupIds,
        existingServiceIds,
        preserveVolumeIds,
        stagedNewServiceIds,
        stagedNewVolumeIds,
        stagedGroupIds,
      }),
  });
};

/**
 * Reverts an HA Mongo to standalone, as Railway's Revert to Standalone and the
 * CLI do: stage `templateRevert`, commit, wait for the config to stop being a
 * cluster, then delete the members' services and their detached volumes by id
 * from a snapshot taken before the revert. The root keeps the cluster image and
 * its data.
 */
const disableCluster = (input: {
  fqn: string;
  projectId: string;
  environmentId: string;
  serviceId: string;
  rootName: string;
  cluster: ObservedCluster;
  config: EnvironmentConfig | undefined;
  groupName: string;
}) => {
  const { environmentId, serviceId, cluster } = input;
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
  return disableHighAvailability({
    resourceType: "Mongo",
    fqn: input.fqn,
    projectId: input.projectId,
    environmentId,
    serviceId,
    templateCode: MONGO_CLUSTER_TEMPLATE_CODE,
    memberIds,
    clusterVolumeIds: cluster.memberVolumeIds,
    step: "staging the HA revert",
    commitMessage: `Alchemy: revert ${input.rootName} to standalone`,
    commitStep: "committing the HA revert",
    verifyStaged: {
      onNothingStaged: () =>
        new MongoWorkflowFailed({
          workflow: "reverting HA",
          error: "Railway accepted the change but staged nothing",
        }),
    },
    applied: readDatabaseCluster(environmentId, serviceId).pipe(
      Effect.map((live) => live === undefined),
    ),
    awaitWorkflow,
    onForeignStaged: () => new MongoStagedChangesPending({ environmentId, serviceId }),
    onRevertTimeout: () =>
      new MongoHighAvailabilityConversionFailed({
        serviceId,
        direction: "revert",
        reason: "three minutes after the commit, the environment config still shows the cluster",
      }),
    volumeLabel: () => `volume of a reverted HA member of ${input.rootName}`,
    groupIds,
    awaitGroupWorkflow: (workflowId) => awaitWorkflow(workflowId, "deleting the HA group"),
  });
};

// A commit still applying, such as one an interrupted run sent, adds its cluster after
// a delete reads the environment.
const awaitPatchApplied = (projectId: string, environmentId: string) =>
  Effect.suspend(() => {
    let waited = false;
    return readOptionalStagedChanges(projectId, environmentId).pipe(
      Effect.repeat({
        schedule: Schedule.max([Schedule.spaced("2 seconds"), Schedule.during("2 minutes")]),
        while: (latest) => {
          const applying = latest?.status === "APPLYING";
          if (applying) waited = true;
          return applying;
        },
      }),
      Effect.map((staged) => ({ waited, staged })),
    );
  });

// The group outlives a staged patch that lost our members, so it is found by its name or
// our claim too.
const ownGroupsIn = (
  config: EnvironmentConfig | undefined,
  groupName: string | undefined,
  ownsGroup: (groupId: string) => boolean,
) =>
  Object.entries(config?.groups ?? {})
    .filter(
      ([groupId, group]) =>
        group?.isDeleted !== true &&
        ((groupName !== undefined && group?.name === groupName) || ownsGroup(groupId)),
    )
    .map(([groupId]) => groupId);

const emptyGroupIds = Effect.fn(function* (
  environmentId: string,
  projectId: string,
  candidateGroupIds: ReadonlyArray<string>,
  knownConfig?: EnvironmentConfig,
) {
  if (candidateGroupIds.length === 0) return [] as ReadonlyArray<string>;
  const config = knownConfig ?? (yield* readOptionalEnvironmentConfig(environmentId));
  const occupied = new Set<string>();
  for (const service of Object.values(config?.services ?? {})) {
    if (service != null && service.isDeleted !== true && service.groupId != null) {
      occupied.add(service.groupId);
    }
  }
  const remaining = candidateGroupIds.filter((groupId) => !occupied.has(groupId));
  if (remaining.length === 0 || projectId.length === 0) return remaining;
  const services = yield* projectServices(projectId, (service) => ({
    id: service.id,
    deletedAt: service.deletedAt,
    groupId: service.groupId,
  })).pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed([])));
  for (const service of services) {
    if (service.deletedAt != null) continue;
    if (service.groupId != null) occupied.add(service.groupId);
  }
  return remaining.filter((groupId) => !occupied.has(groupId));
});

// The staged members' services go with the discard; their volumes and any newly created
// empty group stay in the project unless deleted explicitly.
const rollBackStagedConversion = Effect.fn(function* (input: {
  fqn: string;
  rootName: string;
  groupName: string;
  projectId: string;
  environmentId: string;
  serviceId: string;
  templateGroup: ((groupId: string) => boolean) | undefined;
  existingGroupIds?: ReadonlySet<string>;
  existingServiceIds?: ReadonlySet<string>;
  preserveVolumeIds?: ReadonlySet<string>;
  stagedNewServiceIds?: ReadonlyArray<string>;
  stagedNewVolumeIds?: ReadonlyArray<string>;
  stagedGroupIds?: ReadonlyArray<string>;
}) {
  const { projectId, environmentId } = input;
  const discard = yield* discardStagedDatabaseChanges({
    engine: "Mongo",
    projectId,
    environmentId,
    serviceId: input.serviceId,
    groupName: input.groupName,
    extraServiceIds: input.stagedNewServiceIds,
    extraVolumeIds: input.stagedNewVolumeIds,
    extraGroupIds: input.stagedGroupIds,
    ownsGroup: input.templateGroup,
    deleteCreatedResources: false,
  });
  if (discard === "applying") {
    return;
  }
  const staged = typeof discard === "object" ? discard.discarded : undefined;
  const currentConfig = yield* readOptionalEnvironmentConfig(environmentId);
  if (currentConfig === undefined) {
    return;
  }
  // Never delete a live committed cluster if Railway already accepted the commit.
  if (observeCluster(currentConfig.services, input.serviceId) !== undefined) {
    return;
  }
  const memberNames = clusterMemberNames(input.rootName);
  const allServices =
    input.existingServiceIds !== undefined && projectId.length > 0
      ? yield* listLiveProjectServices(projectId)
      : [];
  const orphanServices =
    input.existingServiceIds !== undefined
      ? allServices.filter(
          (service) =>
            service.id !== input.serviceId &&
            !input.existingServiceIds!.has(service.id) &&
            (memberNames.has(service.name) ||
              currentConfig?.services?.[service.id]?.parentServiceId === input.serviceId),
        )
      : [];
  yield* Effect.forEach(
    orphanServices,
    (member) =>
      deleteServiceInEnvironment({
        serviceId: member.id,
        environmentId,
        projectId,
        resourceType: "Mongo",
        resourceName: member.name,
      }),
    { concurrency: 4 },
  );
  const orphanServiceIds = new Set(orphanServices.map((service) => service.id));
  const preserveVolumes = input.preserveVolumeIds ?? new Set<string>();
  const stagedVolumeSet = new Set(staged?.volumeIds ?? []);
  const liveOrphanVolumes =
    (orphanServiceIds.size > 0 || stagedVolumeSet.size > 0) && projectId.length > 0
      ? (yield* listVolumeInstances(environmentId, projectId)).filter(
          (row) =>
            !preserveVolumes.has(row.volumeId) &&
            ((row.serviceId != null && orphanServiceIds.has(row.serviceId)) ||
              stagedVolumeSet.has(row.volumeId)),
        )
      : [];
  const volumeIds = [
    ...new Set([...(staged?.volumeIds ?? []), ...liveOrphanVolumes.map((row) => row.volumeId)]),
  ].filter((volumeId) => !preserveVolumes.has(volumeId));
  yield* Effect.forEach(
    volumeIds,
    (volumeId) => {
      const live = liveOrphanVolumes.find((row) => row.volumeId === volumeId);
      return deleteVolumeInEnvironment({
        volumeId,
        volumeInstanceId: live?.id ?? "",
        environmentId,
        projectId,
        label: `staged HA volume ${volumeId}`,
      });
    },
    { concurrency: 4 },
  );
  const groupsFromProject =
    projectId.length > 0 &&
    (input.existingGroupIds !== undefined || (staged?.groupIds.length ?? 0) > 0)
      ? yield* projectGroups(projectId, (group) => ({
          id: group.id,
          name: group.name,
        })).pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed([])))
      : [];
  const committedGroups = Object.entries(currentConfig?.groups ?? {})
    .filter(([, group]) => group != null && group.isDeleted !== true)
    .map(([id, group]) => ({ id, name: group?.name ?? null }));
  const liveGroups = [...groupsFromProject, ...committedGroups];
  const createdEmptyGroupIds =
    input.stagedGroupIds !== undefined
      ? input.stagedGroupIds
      : input.existingGroupIds !== undefined
        ? liveGroups
            .filter(
              (group) =>
                !input.existingGroupIds!.has(group.id) &&
                (group.name === "Mongo HA" || group.name === input.groupName),
            )
            .map((group) => group.id)
        : [];
  const candidateGroupIds = [
    ...new Set([
      ...(staged?.groupIds ?? []).filter((id) => !input.existingGroupIds?.has(id)),
      ...createdEmptyGroupIds,
    ]),
  ];
  if (candidateGroupIds.length === 0) return;
  const removableGroupIds = yield* emptyGroupIds(
    environmentId,
    projectId,
    candidateGroupIds,
    orphanServices.length === 0 ? currentConfig : undefined,
  );
  const liveGroupIds = new Set(liveGroups.map((group) => group.id));
  const deletableGroupIds = yield* ownership.filterDeletableClusterGroups(
    { environmentId, fqn: input.fqn },
    removableGroupIds.filter((groupId) => liveGroupIds.has(groupId)),
  );
  yield* deleteDatabaseGroups({
    projectId,
    environmentId,
    groupIds: deletableGroupIds,
    commitMessage: "Alchemy: delete the Mongo HA group",
    skipPresentCheck: true,
    awaitWorkflow: (workflowId) => awaitWorkflow(workflowId, "deleting the HA group"),
  });
  yield* ownership.releaseCluster(
    { environmentId, fqn: input.fqn },
    {
      members: [],
      groupIds: [...new Set([...(staged?.groupIds ?? []), ...deletableGroupIds])],
    },
  );
});

export const MongoProvider = () =>
  Provider.succeed(Mongo, {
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

    lookup: lookupDatabase(readMongoAttributes),

    read: readMongoAttributes,

    list: () =>
      listDatabase({
        isImage: isMongoImage,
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
          const highAvailability =
            cluster?.proxyServiceId !== undefined
              ? {
                  groupId: cluster.groupId,
                  proxyServiceId: cluster.proxyServiceId,
                  proxyName:
                    serviceNamesById.get(cluster.proxyServiceId) ??
                    clipDatabaseName(service.name, "-ha"),
                  proxies: cluster.proxies,
                  replicaServiceIds: [...cluster.replicaServiceIds],
                  volumeIds: [...cluster.memberVolumeIds],
                }
              : undefined;
          return toAttrs({
            service,
            instance,
            imageUpdates: databaseImageUpdatesFromConfig(envConfig, service.id),
            projectId,
            environmentId,
            volume,
            backups: undefined,
            proxy: undefined,
            region: undefined,
            root: {},
            front: {},
            highAvailability,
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
        engine: "Mongo",
        project: props.project,
        environment: props.environment,
        name: props.name,
        output,
        onProjectRequired: (message) => new MongoProjectRequired({ message }),
      });

      const reconcile = { output, olds };
      const {
        service,
        instance: existingInstance,
        created,
        releasePreviousName,
      } = yield* reconcileDatabaseCreate({
        id,
        fqn,
        resourceType: "Railway.Mongo",
        projectId,
        environmentId,
        name,
        propsName: props.name,
        output,
        olds,
        onTemplateMismatch: (candidate) =>
          new MongoTemplateMismatch({ serviceId: candidate.id, resourceName: candidate.name }),
        beforeExisting: (existing) =>
          props.volumeSizeMB === undefined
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
                  desiredMB: props.volumeSizeMB!,
                  onShrink: (info) => new MongoVolumeSizeCannotShrink(info),
                });
              }),
        deployTemplate: () =>
          deployStandaloneDatabaseTemplate({
            resourceType: "Mongo",
            templateCode: MONGO_TEMPLATE_CODE,
            projectId,
            environmentId,
            name,
            region: props.region,
            requireSingleService: true,
            requireTemplateLink: "exact",
            customizeRoot: (root) => ({
              ...root,
              source: { ...root.source, image: MONGO_CLUSTER_IMAGE },
              deploy: { ...root.deploy, startCommand: null },
            }),
            onUnsupported: (detail) =>
              new MongoTemplateUnsupported({ code: MONGO_TEMPLATE_CODE, detail }),
            awaitWorkflow: (workflowId) =>
              awaitWorkflow(workflowId, "deploying the mongo template"),
          }),
        onNotCreated: () => new MongoNotCreated({ resourceName: name, projectId }),
      });
      const serviceId = service.id;

      // Sync region.
      let instance = created
        ? yield* waitForDeployed(environmentId, serviceId)
        : (existingInstance ?? (yield* waitForDatabaseInstance(environmentId, serviceId)));
      let volume = yield* waitForDatabaseVolume({
        environmentId,
        projectId,
        serviceId,
        times: 30,
        interval: "3 seconds",
        onNotCreated: () => new MongoVolumeNotCreated({ serviceId }),
      });
      yield* claimDatabaseVolume(environmentId, volume, fqn, reconcile);
      const moved = yield* syncDatabaseVolumeMove({
        resource: "Railway.Mongo",
        projectId,
        environmentId,
        serviceId,
        region: props.region,
        legacy: instance?.region,
        volume,
        onMoveFailed: (failure) => new MongoRegionMoveFailed(failure),
      });
      volume = moved.volume;
      instance = moved.instance ?? instance;

      // HA convert and revert.
      const wantCluster = desiredClusterShape(props.highAvailability);
      let serviceMutated = moved.patched && !moved.moved;
      let clusterConfig: EnvironmentConfig | undefined =
        moved.config ?? (yield* readOptionalEnvironmentConfig(environmentId));
      const cluster = observeCluster(clusterConfig?.services, serviceId);
      if (wantCluster !== undefined && cluster === undefined) {
        const rootDeploymentBefore = instance?.latestDeployment?.id;
        const groupName = yield* clusterGroupName(id);
        yield* enableCluster({
          fqn,
          groupName,
          projectId,
          environmentId,
          serviceId,
          rootName: service.name,
          volumeId: volume.volumeId,
          volumeInstanceId: volume.id,
          image: instance?.source?.image,
          startCommand: instance?.startCommand,
          rootDeploymentBefore,
          shape: wantCluster,
        });
        serviceMutated = true;
        clusterConfig = undefined;
      } else if (wantCluster !== undefined && cluster !== undefined) {
        if (
          wantCluster.replicas !== undefined &&
          cluster.replicaServiceIds.length !== wantCluster.replicas
        ) {
          return yield* new MongoHighAvailabilityReplicasImmutable({
            serviceId,
            observed: cluster.replicaServiceIds.length,
            desired: wantCluster.replicas,
          });
        }
        if (wantCluster.proxies !== undefined) {
          if (cluster.proxyServiceId === undefined) {
            return yield* new MongoHighAvailabilityNotEligible({
              serviceId,
              reason: "proxies",
              detail: "the cluster has no HAProxy service to scale",
            });
          }
          if (cluster.proxies !== wantCluster.proxies) {
            const proxyServiceId = cluster.proxyServiceId;
            const proxies = wantCluster.proxies;
            yield* scaleClusterProxies({
              engine: "Mongo",
              environmentId,
              serviceId,
              proxyServiceId,
              proxyRegions: cluster.proxyRegions,
              proxies,
              step: `scale HAProxy to ${proxies}`,
              commitMessage: `Alchemy: scale HAProxy to ${proxies}`,
              applied: readDatabaseCluster(environmentId, serviceId).pipe(
                Effect.map((live) => live?.proxies === proxies),
              ),
              awaitWorkflow,
              onNoRegion: () =>
                new MongoHighAvailabilityNotEligible({
                  serviceId,
                  reason: "proxies",
                  detail: `HAProxy service ${proxyServiceId} has no region to scale in`,
                }),
              onForeignStaged: () => new MongoStagedChangesPending({ environmentId, serviceId }),
              onTimeout: () =>
                new MongoWorkflowFailed({
                  workflow: `scale HAProxy to ${proxies}`,
                  error:
                    "Railway committed the change, but the environment does not show it applied",
                }),
            });
            serviceMutated = true;
            clusterConfig = undefined;
          }
        }
        // A retry after a failed conversion finds the cluster committed, and its
        // members may still be deploying.
        if (output?.highAvailability === undefined) {
          const unready = yield* waitForCluster({
            environmentId,
            rootId: serviceId,
            rootDeploymentBefore: undefined,
            memberIds: [
              ...(cluster.proxyServiceId !== undefined ? [cluster.proxyServiceId] : []),
              ...cluster.replicaServiceIds,
            ],
          });
          if (unready.length > 0) return yield* failUnreadyMember(unready);
        }
      } else if (
        wantCluster === undefined &&
        cluster !== undefined &&
        shouldDisableHighAvailability(props.highAvailability, olds?.highAvailability)
      ) {
        const before = (yield* getDatabaseInstance(environmentId, serviceId))?.latestDeployment?.id;
        const groupName = yield* clusterGroupName(id);
        yield* disableCluster({
          fqn,
          projectId,
          environmentId,
          serviceId,
          rootName: service.name,
          cluster,
          config: clusterConfig,
          groupName,
        });
        yield* requireRedeployed(environmentId, serviceId, before);
        serviceMutated = true;
        clusterConfig = undefined;
      } else if (
        wantCluster === undefined &&
        cluster === undefined &&
        shouldDisableHighAvailability(props.highAvailability, olds?.highAvailability) &&
        output?.highAvailability !== undefined
      ) {
        const groupName = yield* clusterGroupName(id);
        yield* cleanupRecordedHighAvailability({
          resourceType: "Mongo",
          fqn,
          projectId,
          environmentId,
          recorded: output.highAvailability,
          config: clusterConfig,
          groupName,
          volumeLabel: () => `volume of a reverted HA member of ${service.name}`,
          awaitGroupWorkflow: (workflowId) => awaitWorkflow(workflowId, "deleting the HA group"),
        });
        serviceMutated = true;
        clusterConfig = yield* readOptionalEnvironmentConfig(environmentId);
      }
      const { resolved: resolvedCluster, config: finalConfig } =
        wantCluster === undefined && cluster === undefined
          ? { resolved: undefined, config: clusterConfig }
          : yield* observeDatabaseCluster(environmentId, serviceId, clusterConfig);
      if (resolvedCluster !== undefined) {
        yield* ownership.claimCluster(
          { environmentId, fqn },
          {
            members: clusterMemberTargets(environmentId, projectId, [
              resolvedCluster.proxyServiceId,
              ...resolvedCluster.replicaServiceIds,
            ]),
            groupIds: resolvedCluster.groupId !== undefined ? [resolvedCluster.groupId] : [],
          },
          reconcile,
        );
      }

      // Extras: backups and volume size on every data node, then password rotation.
      const frontId = resolvedCluster?.proxyServiceId ?? serviceId;
      const dataNodeIds = [serviceId, ...(resolvedCluster?.replicaServiceIds ?? [])];
      const backups = props.backups ?? (olds?.backups !== undefined ? [] : undefined);
      const dataVolumes =
        backups !== undefined || props.volumeSizeMB !== undefined
          ? resolvedCluster === undefined
            ? [volume]
            : yield* dataNodeVolumes({ environmentId, projectId, serviceIds: dataNodeIds })
          : [];
      if (backups !== undefined) {
        yield* syncDatabaseBackups(
          dataVolumes.map((row) => row.id),
          backups,
        );
      }
      if (props.volumeSizeMB !== undefined) {
        const step = `grow the Mongo volumes to ${props.volumeSizeMB} MB`;
        const volumeGrew = yield* syncDatabaseVolumeSize({
          engine: "Mongo",
          environmentId,
          serviceId,
          volumes: dataVolumes,
          desiredMB: props.volumeSizeMB,
          step,
          commitMessage: `Alchemy: ${step}`,
          awaitWorkflow,
          onShrink: (info) => new MongoVolumeSizeCannotShrink(info),
          onForeignStaged: () => new MongoStagedChangesPending({ environmentId, serviceId }),
          onPending: ({ volumeId, observedMB, desiredMB }) =>
            new MongoWorkflowFailed({
              workflow: `growing Mongo volume ${volumeId} to ${desiredMB} MB`,
              error: `volume is still ${observedMB} MB after 2 minutes`,
            }),
        });
        if (volumeGrew) {
          serviceMutated = true;
          if (volume.id.length > 0) {
            volume = (yield* getVolumeByInstanceId(volume.id)) ?? volume;
          }
        }
      }
      const passwordRotated = yield* rotateDatabasePassword({
        databaseType: "mongo",
        projectId,
        environmentId,
        serviceId,
        frontServiceId: frontId,
        passwordRotation: props.passwordRotation,
        previousPasswordRotation: olds?.passwordRotation,
        hasOlds: !created && olds !== undefined,
        recordedConnectionUri: output?.connectionUri,
        extractLivePassword: (rootVars) =>
          rootVars.MONGOPASSWORD ?? rootVars.MONGO_INITDB_ROOT_PASSWORD,
        onDeployFailed: ({ serviceId: failedId, status, deploymentId, reason }) =>
          new MongoDeployFailed({
            serviceId: failedId,
            status: status ?? "none",
            deploymentId,
            reason,
          }),
      });
      if (passwordRotated) serviceMutated = true;

      // Public TCP proxy, on HAProxy when HA is on: Railway moves it there on convert.
      const proxy = yield* syncDatabasePublicProxy({
        environmentId,
        serviceId: frontId,
        applicationPort: MONGO_PORT,
        wantPublic: props.public === true,
        ownedId: ownedProxyId(olds, output),
        priorServiceId: output?.frontServiceId ?? output?.serviceId,
      });

      const settledConfig = yield* syncDatabaseImageUpdates({
        projectId,
        environmentId,
        serviceId,
        desired: desiredImageUpdates,
        knownConfig: finalConfig,
      });

      // Outputs from the template's variables.
      const root = yield* readDatabaseVariables(projectId, environmentId, serviceId);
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
      const front =
        frontId === serviceId
          ? root
          : yield* readDatabaseVariables(projectId, environmentId, frontId);
      const observedBackupSchedules =
        volume.id.length > 0 ? yield* observedDatabaseBackups(volume.id) : undefined;
      const attrs = toAttrs({
        service,
        instance: latestInstance,
        imageUpdates: databaseImageUpdatesFromConfig(settledConfig, serviceId),
        volume,
        backups: observedBackupSchedules,
        proxy,
        projectId,
        environmentId,
        region: resolvedRegion,
        root,
        front,
        highAvailability: resolvedCluster,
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
      const volumeId = output.volumeId || volume?.volumeId || "";
      const volumeInstanceId = output.volumeInstanceId || volume?.id || "";
      const cluster = { environmentId, fqn };
      const recordedMemberIds =
        output.highAvailability === undefined
          ? []
          : [output.highAvailability.proxyServiceId, ...output.highAvailability.replicaServiceIds];
      let environmentMissing = false;
      let ownsGroup: ((groupId: string) => boolean) | undefined;
      let inspectedCluster:
        | {
            readonly memberIds: ReadonlyArray<string>;
            readonly mountedVolumeIds: ReadonlyArray<string>;
            readonly groupIds: ReadonlyArray<string>;
          }
        | undefined;
      yield* deleteDatabaseLifecycle({
        id,
        fqn,
        force,
        resourceType: "Mongo",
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
          row !== undefined ? `volume of ${row.volume.name}` : `staged HA volume ${candidate}`,
        awaitGroupWorkflow: (workflowId) => awaitWorkflow(workflowId, "deleting the HA group"),
        inspectCluster: (groupName) =>
          Effect.gen(function* () {
            const existing = yield* readOptionalEnvironmentConfig(environmentId);
            if (existing === undefined) {
              environmentMissing = true;
              return { memberIds: [], mountedVolumeIds: [], groupIds: [] };
            }
            const liveCluster = observeCluster(existing.services, serviceId);
            if (force !== true) {
              ownsGroup = yield* ownership.ownsStagedGroup(cluster, { force });
            }
            const leftGroups = ownGroupsIn(existing, groupName, ownsGroup ?? (() => false));
            const inspected = {
              memberIds: [
                ...(liveCluster?.proxyServiceId !== undefined ? [liveCluster.proxyServiceId] : []),
                ...(liveCluster?.replicaServiceIds ?? []),
              ],
              mountedVolumeIds: liveCluster?.memberVolumeIds ?? [],
              groupIds: [
                ...(liveCluster?.groupId !== undefined ? [liveCluster.groupId] : []),
                ...leftGroups,
              ],
            };
            inspectedCluster = inspected;
            return inspected;
          }),
        discardStaged: (groupName) =>
          Effect.gen(function* () {
            if (environmentMissing) return undefined;
            const { waited, staged: latestStaged } = yield* awaitPatchApplied(
              projectId,
              environmentId,
            );
            if (latestStaged === undefined) return undefined;
            const resolvedOwnsGroup =
              ownsGroup ?? (yield* ownership.ownsStagedGroup(cluster, { force }));
            const discard = yield* discardStagedDatabaseChanges({
              engine: "Mongo",
              projectId,
              environmentId,
              serviceId,
              groupName,
              ownsGroup: resolvedOwnsGroup,
              extraServiceIds: [
                ...new Set([...recordedMemberIds, ...(inspectedCluster?.memberIds ?? [])]),
              ],
              extraVolumeIds: [
                ...new Set(
                  [
                    volumeId,
                    ...(output.highAvailability?.volumeIds ?? []),
                    ...(inspectedCluster?.mountedVolumeIds ?? []),
                  ].filter(Boolean),
                ),
              ],
              extraGroupIds: [
                ...new Set(
                  [
                    ...(output.highAvailability?.groupId !== undefined
                      ? [output.highAvailability.groupId]
                      : []),
                    ...(inspectedCluster?.groupIds ?? []),
                  ].filter(Boolean),
                ),
              ],
              deleteCreatedResources: false,
              initialStaged: latestStaged,
            });
            const staged = typeof discard === "object" ? discard.discarded : undefined;
            if (!waited && staged === undefined) return undefined;
            const afterConfig = waited
              ? yield* readOptionalEnvironmentConfig(environmentId)
              : undefined;
            const liveCluster = waited
              ? observeCluster(afterConfig?.services, serviceId)
              : undefined;
            const leftGroups = waited
              ? ownGroupsIn(
                  afterConfig,
                  groupName,
                  force === true ? () => false : resolvedOwnsGroup,
                )
              : [];
            return {
              memberIds: [
                ...(liveCluster?.proxyServiceId !== undefined ? [liveCluster.proxyServiceId] : []),
                ...(liveCluster?.replicaServiceIds ?? []),
                ...(staged?.serviceIds ?? []),
              ],
              mountedVolumeIds: liveCluster?.memberVolumeIds ?? [],
              detachedVolumeIds: staged?.volumeIds ?? [],
              groupIds: [
                ...(liveCluster?.groupId !== undefined ? [liveCluster.groupId] : []),
                ...(staged?.createdGroupIds ?? []),
                ...leftGroups,
              ],
            };
          }),
      });
    }),
  });

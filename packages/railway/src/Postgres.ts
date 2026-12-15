import {
  migrationAttributesOf,
  migrationsInputOf,
  type MigrationAttributes,
  type MigrationsInput,
} from "@alchemy.run/sql/Migrations";
import type { EnvironmentConfig } from "@distilled.cloud/railway";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import { unwrapRedacted } from "alchemy/Util/data";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import {
  DATABASE_PUBLIC_URL_SECRET,
  DATABASE_URL_SECRET,
  DIRECT_DATABASE_URL_SECRET,
} from "./ConnectPostgres.ts";
import { databaseFailureReason, ownedProxyId, projectGroups } from "./GraphQL.ts";
import {
  cleanupRecordedHighAvailability,
  clusterGroupName,
  type ClusterWiringConfig,
  countServiceReplicas,
  desiredClusterShape,
  disableHighAvailability,
  enableHighAvailability,
  mergeStagedChanges,
  scaleClusterProxies,
  settleDatabaseCondition,
  stageAndCommitDatabaseChange,
  syncDatabaseVolumeSize,
  templateRoleOf,
  waitForCluster,
  withClusterMemberNames,
  withTemplateVariable,
  waitForWorkflow,
} from "./internal/databaseCluster.ts";
import {
  clusterMemberTargets,
  deleteDatabaseLifecycle,
  discardStagedDatabaseChanges,
} from "./internal/databaseDelete.ts";
import {
  awaitRecoveryWorkflow,
  claimRecoveryBucket,
  deleteRecoveryBucket,
  disableClusterRecovery,
  enableClusterRecovery,
  liveBucketIds,
  prepareRecoveryBucketDelete,
  resolveRecoveryBucketId,
} from "./internal/databaseRecovery.ts";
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
  readTemplateByCode,
  reconcileDatabaseCreate,
  refuseDatabaseVolumeShrink,
  resolveDatabasePlacement,
  resolveDatabaseProps,
  rotateDatabasePassword,
  shouldDisableHighAvailability,
  shouldDisableRecovery,
  syncDatabaseBackups,
  syncDatabaseImageUpdates,
  syncDatabasePublicProxy,
  syncDatabaseVolumeMove,
  type TemplateConfig,
  templateDeployV2,
  templateRevertV2,
  waitForDatabaseDeployment,
  waitForDatabaseInstance,
  waitForDatabaseVolume,
} from "./internal/databaseService.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { listVariableMap } from "./internal/serviceInstance.ts";
import type { CloudService } from "./internal/serviceQueries.ts";
import {
  applySqlMigrationsAndImports,
  diffSqlMigrationsAndImports,
} from "./internal/sqlMigrations.ts";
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

export const POSTGRES_PORT = 5432;

const POSTGRES_TEMPLATE = "postgres";
const CLUSTER_TEMPLATE = "postgres-ha";
const POOLING_TEMPLATE = "postgres-with-pgbouncer";
const RECOVERY_TEMPLATE = "postgres-pitr";
const CLUSTER_SWITCH_VARIABLE = "PATRONI_ENABLED";
const RECOVERY_VARIABLE = "WAL_ARCHIVE_BUCKET";
const POOL_MODE_VARIABLE = "POOL_MODE";
const POOLER_IMAGE = "pgbouncer";

export { DATABASE_PUBLIC_URL_SECRET, DATABASE_URL_SECRET, DIRECT_DATABASE_URL_SECRET };

/**
 * Environment identity Postgres is deployed into. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`,
 * or an `{ environmentId }` stub.
 */
export type PostgresEnvironment = { readonly environmentId: string };

/** A scheduled backup Railway takes of every data node's volume. */
export type PostgresBackupSchedule = "daily" | "weekly" | "monthly";

/** How PgBouncer hands server connections to clients. */
export type PostgresPoolMode = "transaction" | "session" | "statement";

/** The size of a Patroni cluster. */
export interface PostgresHighAvailabilityOptions {
  /**
   * Replica data nodes beside the primary. Set only when converting: a change on
   * a running cluster fails with {@link PostgresHighAvailabilityReplicasImmutable}.
   *
   * @default Railway's template default
   */
  readonly replicas?: 2 | 3 | 4 | 5 | 6 | 7;
  /**
   * HAProxy instances clients connect through. A change scales them in place.
   *
   * @default Railway's template default
   */
  readonly proxies?: 2 | 3 | 4 | 5;
  /**
   * etcd members that hold the cluster's consensus. Set only when converting,
   * like `replicas`.
   *
   * @default Railway's template default
   */
  readonly coordinators?: 3 | 5 | 7 | 9;
}

/** The HA cluster around a Postgres service, as Railway's environment config shows it. */
export interface PostgresCluster {
  /** The Railway group holding the cluster, if any. */
  readonly groupId: string | undefined;
  /** The HAProxy entry service clients connect through. */
  readonly proxyServiceId: string;
  /** HAProxy instances of the entry service. */
  readonly proxies: number;
  /** The replica data-node services, sorted by id. */
  readonly replicaServiceIds: ReadonlyArray<string>;
  /** The etcd coordinator services, sorted by id. */
  readonly coordinatorServiceIds: ReadonlyArray<string>;
  /** The volumes of the HAProxy, coordinator, and replica services. */
  readonly volumeIds: ReadonlyArray<string>;
}

/** Railway's PgBouncer in front of the database. */
export interface PostgresPooling {
  /**
   * PgBouncer's pool mode. A change takes effect on PgBouncer's next
   * deployment and does not restart the database.
   *
   * @default Railway's template default
   */
  readonly mode?: PostgresPoolMode;
}

export interface PostgresProps {
  /**
   * Parent Railway Project: a `Railway.Project`, an Effect that produces one, or
   * a `{ projectId, environmentId }` ref for a project Alchemy does not manage.
   * Changing it replaces Postgres.
   */
  project: Ref<Project | ProjectRef>;
  /**
   * Environment to deploy into. Accepts a `Railway.Project` (primary
   * environment), a `Railway.Environment`, or `{ environmentId }`.
   * Changing it replaces Postgres and deletes the old instance with its data.
   *
   * @default the project's primary environment, or the supplied `ProjectRef.environmentId`
   */
  environment?: Ref<PostgresEnvironment>;
  /**
   * Service name. Unique per Project. Used as the private hostname
   * `{name}.railway.internal`. A rename keeps that hostname.
   *
   * @default generated from the stack, stage and logical ID
   */
  name?: string;
  /**
   * Region for the service and its volume (`us-west2`, `us-east4`, …).
   * Changing it migrates the volume, and the database is down while it moves.
   *
   * @default Railway's default region
   */
  region?: string;
  /**
   * Rotation trigger. Changing it regenerates the database password through
   * Railway's Regenerate, which redeploys every service that references it. On
   * create the value is only recorded. Services holding a copied connection
   * string keep the old password until they redeploy.
   *
   * @default no rotation
   */
  passwordRotation?: string | number;
  /**
   * Expose Postgres on a public TCP proxy (`*.proxy.rlwy.net`) for laptop and
   * external access (`publicConnectionUri`). The proxy sits on the service
   * clients connect through: PgBouncer with `pooling`, HAProxy with
   * `highAvailability`, otherwise the database itself. Deploy-time migrations
   * use `publicDirectConnectionUri`, which bypasses PgBouncer and is available
   * when `public: true` without `pooling: true`.
   *
   * @default false
   */
  public?: boolean;
  /**
   * Runs the database as a Patroni cluster with etcd and HAProxy. Turning it on
   * keeps your data: the service becomes the primary and replicas copy it.
   * Connections drop once and the URL moves to HAProxy. Turning it off reverts
   * to a standalone database and deletes the replicas and their volumes.
   *
   * @default unset: Railway's setting is left as it is, unless the previous props set it
   */
  highAvailability?: boolean | PostgresHighAvailabilityOptions;
  /**
   * Adds Railway's PgBouncer in front of the database. `connectionUri` then
   * goes through the pooler and `directConnectionUri` bypasses it.
   *
   * @default unset: Railway's setting is left as it is, unless the previous props set it
   */
  pooling?: boolean | PostgresPooling;
  /**
   * Archives WAL to a Railway bucket so the database can be restored to any
   * moment in roughly the last 4 weeks. Restores are not a prop: they fork a
   * new service. Turning it off deletes the archive bucket.
   *
   * @default unset: Railway's setting is left as it is, unless the previous props set it
   */
  pointInTimeRecovery?: boolean;
  /**
   * Scheduled backups of every data node's volume. `[]` clears them, and so
   * does removing a value the previous props set.
   *
   * @default the volume's schedules are left as they are
   */
  backups?: ReadonlyArray<PostgresBackupSchedule>;
  /**
   * Volume size in MB for every data node. It can only grow: a smaller value
   * fails with {@link PostgresVolumeSizeCannotShrink}.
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
  /**
   * SQL migrations to apply against the database. Accepts a directory path, a
   * `Drizzle.Schema` resource, or `{ dir, table? }`.
   *
   * Bookkeeping always lives in Alchemy's `__alchemy_migrations` table. A
   * database previously migrated by drizzle-kit or Prisma is adopted by a
   * one-way conversion on first deploy: the old tool's applied history is
   * copied into Alchemy's table and the old table is left frozen. No
   * baselining required.
   *
   * Applied on deploy over `publicDirectConnectionUri`, which bypasses
   * PgBouncer, so it needs `public: true`. Without it the deploy fails with
   * `Railway.PostgresMigrationsNeedPublic` before changing anything. When
   * Railway gives PgBouncer no public URL that bypasses it, the deploy fails
   * with `Railway.PostgresPublicDirectUriMissing` and no migration runs.
   * Railway's Postgres template serves a self-signed certificate, so the
   * connection uses TLS without verifying it.
   *
   * Each file runs in one transaction with its bookkeeping row. A file that
   * fails rolls back and is not recorded: the deploy fails, and the next
   * deploy runs it again.
   *
   * History is forward-only and linear. A new file must sort after every
   * applied one, or the deploy fails with `NonLinearMigrationHistoryError`;
   * an edited or deleted applied file fails with
   * `RewrittenMigrationHistoryError`. Renaming an applied file without
   * changing its contents keeps it applied. See
   * [Migrations](https://alchemy.run/sql/effect-sql/migrations#change-migration-history-safely).
   */
  migrations?: MigrationsInput;
  /**
   * Paths to additional `.sql` files, such as seed data, to apply after
   * migrations. Each file is hashed; only files whose contents change are
   * re-applied on subsequent deploys, so write each to run safely over what
   * an earlier version left.
   *
   * Applied over `publicDirectConnectionUri` like `migrations`, so it needs
   * `public: true`. Each file is sent as one query, which Postgres runs as
   * one transaction unless the file controls its own: a file that fails
   * rolls back and is not recorded, and the deploy fails.
   */
  importFiles?: string[];
}

export type Postgres = Resource<
  "Railway.Postgres",
  PostgresProps,
  {
    /** Railway service id of the database, the cluster's primary when `highAvailability` is on. */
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
    /** Volume id holding the database's data. */
    volumeId: string;
    /** Volume instance id in the target environment. */
    volumeInstanceId: string;
    /** Observed volume size in MiB, when a volume is attached. */
    volumeSizeMB: number | undefined;
    /** Observed volume backup schedules on the primary data volume. */
    backups: ReadonlyArray<PostgresBackupSchedule> | undefined;
    /** The high-availability cluster, when the database runs as one. */
    highAvailability: PostgresCluster | undefined;
    /** The PgBouncer pooler service and mode, when `pooling` is enabled. */
    pooler: { readonly serviceId: string; readonly mode: string | undefined } | undefined;
    /** The service holding the URL variables: PgBouncer, HAProxy or the database. */
    frontServiceId: string;
    /** TCP proxy id, when `public` is enabled. */
    tcpProxyId: string | undefined;
    /** Public proxy hostname (`*.proxy.rlwy.net`). */
    tcpProxyDomain: string | undefined;
    /** Public proxy port. Pair with `tcpProxyDomain`. */
    tcpProxyPort: number | undefined;
    /** Database user, from the template's `PGUSER`. */
    user: string;
    /** Database name, from the template's `PGDATABASE`. */
    database: string;
    /**
     * Private URI clients use, password included: through PgBouncer with
     * `pooling`, through HAProxy with `highAvailability`. Prefer {@link ConnectPostgres}
     * from a {@link Service}.
     */
    connectionUri: Redacted.Redacted<string>;
    /** Private URI that bypasses PgBouncer. The same as `connectionUri` without `pooling`. */
    directConnectionUri: Redacted.Redacted<string>;
    /** Public TCP-proxy URI, password included. Empty unless `public` is true. */
    publicConnectionUri: Redacted.Redacted<string>;
    /**
     * Public URI that bypasses PgBouncer. The same as `publicConnectionUri`
     * without `pooling`, and empty when Railway gives PgBouncer no public direct URL.
     */
    publicDirectConnectionUri: Redacted.Redacted<string>;
    /** Whether point-in-time recovery is enabled on Railway. */
    pointInTimeRecovery: boolean;
    /** The bucket `pointInTimeRecovery` archives WAL to, deleted with the database. */
    pointInTimeRecoveryBucketId: string | undefined;
    /** Directory of the applied SQL migrations. */
    migrationsDir: string | undefined;
    /** Migration bookkeeping table. */
    migrationsTable: string | undefined;
    /** Applied migration content hashes. */
    migrationsHashes: Record<string, string>;
    /** Content hashes of the applied `importFiles`, by path. */
    importHashes: Record<string, string>;
  },
  never,
  Providers,
  PostgresLookup
>;

/**
 * Props for {@link Postgres.lookup}: find a Postgres service this stack
 * doesn't manage by its project, environment and id.
 */
export interface PostgresLookup {
  /** Railway project id. */
  projectId: string;
  /** Railway environment id. */
  environmentId: string;
  /** Railway service id of the Postgres container. */
  serviceId: string;
}

const PostgresResource = Resource<Postgres>("Railway.Postgres");

/**
 * A Railway.Postgres is Railway's own Postgres template, deployed as shipped:
 * the same `postgres` template `railway add --database postgres` deploys, with
 * its image, volume, credentials and variables. Railway's dashboard and CLI
 * flows (backups, point-in-time recovery, high availability, connection pooling)
 * keep working on it, and Alchemy drives the same flows through props.
 *
 * Private hostname defaults to `{name}.railway.internal`. From a
 * {@link Service}, yield {@link ConnectPostgres}. From a laptop, use
 * `publicConnectionUri`.
 * See Railway's [PostgreSQL guide](https://docs.railway.com/databases/postgresql).
 *
 * ### Create Postgres
 * Pass a Project. Railway's template generates the user, password and
 * database, and Alchemy generates the name. The database is private unless
 * `public: true`.
 *
 * **Example:** Generated name
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const db = yield* Railway.Postgres("Db", { project: site });
 * ```
 *
 * :::caution[Changing `project` or `environment` replaces Postgres]
 * A new service and volume are created and the old ones are deleted. Data is
 * not copied.
 * :::
 *
 * ### Connect from a Service
 * Yield `ConnectPostgres` inside init. Provide
 * {@link ConnectPostgresHttp}. Pass `conn.connectionString` to
 * `Drizzle.Postgres` or `SQL.Postgres`, and `conn.directConnectionString` to a
 * migration tool that needs a session PgBouncer does not keep.
 *
 * **Example:** Bind and query
 * ```typescript
 * import * as Drizzle from "@alchemy.run/drizzle/Postgres";
 * import * as Railway from "@alchemy.run/railway";
 * import * as Effect from "effect/Effect";
 * import * as HttpServerResponse from "effect/http/HttpServerResponse";
 *
 * export const Site = Railway.Project("Site");
 * export const Db = Railway.Postgres("Db", { project: Site });
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url, build: { install: ["pg"] } },
 *   Effect.gen(function* () {
 *     const conn = yield* Railway.ConnectPostgres(Db);
 *     const db = yield* Drizzle.Postgres(conn.connectionString);
 *     return {
 *       fetch: Effect.gen(function* () {
 *         const rows = yield* db.execute("select 1 as ok");
 *         return yield* HttpServerResponse.json({ rows });
 *       }),
 *     };
 *   }).pipe(Effect.provide(Railway.ConnectPostgresHttp)),
 * ) {}
 * ```
 *
 * ### Public TCP
 * `public: true` creates a TCP proxy on 5432 of the service clients connect
 * through. `publicConnectionUri` is `{domain}:{proxyPort}` for laptop and
 * external access, while deploy-time migrations use
 * `publicDirectConnectionUri` (which bypasses PgBouncer and is available when
 * `public: true` without `pooling: true`).
 *
 * **Example:** Public TCP proxy
 * ```typescript
 * const db = yield* Railway.Postgres("Db", { project: site, public: true });
 * const url = Output.map(db.publicConnectionUri, Redacted.value);
 * ```
 *
 * ### Connection URIs are Redacted
 * `connectionUri`, `directConnectionUri`, `publicConnectionUri`, and
 * `publicDirectConnectionUri` are `Redacted<string>`, so state encryption
 * seals them and logs print `<redacted>`. Bound into a host's `env`, they
 * arrive as the plain URI. Anywhere else, unwrap them with `Redacted.value`.
 *
 * **Example:** Bind the URI into env
 * ```typescript
 * const ping = yield* Railway.Function("Ping", {
 *   project: site,
 *   main: "./src/ping.ts",
 *   env: { DATABASE_URL: db.connectionUri },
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
 * ### High availability
 * `highAvailability` converts the database to Railway's Patroni cluster, as the
 * dashboard's Convert to HA does: the service becomes the primary, replicas
 * copy its data, and etcd and HAProxy join it. The replicas and etcd nodes are
 * named `<name>-2`, `<name>-3` and so on, and HAProxy `<name>-ha`. Alchemy
 * first takes a backup named `alchemy-before-ha` when Railway allows it.
 * Connections drop once, and `connectionUri` and the public proxy move to the
 * HAProxy service.
 *
 * **Example:** A three-node cluster
 * ```typescript
 * const db = yield* Railway.Postgres("Db", {
 *   project: site,
 *   highAvailability: { replicas: 2, proxies: 2 },
 * });
 * ```
 *
 * `proxies` changes in place. `replicas` and `coordinators` are fixed once the
 * cluster runs, since Railway has no mutation that resizes it: a change fails
 * with `PostgresHighAvailabilityReplicasImmutable`. Change them in Railway's
 * dashboard, or turn `highAvailability` off and on again.
 *
 * Removing `highAvailability` reverts to a standalone database through
 * Railway's revert. Railway refuses unless the original service is the
 * cluster's leader. The service keeps the cluster image and its data. Alchemy
 * then deletes the replicas and their volumes, which only copied the primary
 * and would keep counting toward storage billing.
 *
 * ### Connection pooling
 * `pooling` adds Railway's PgBouncer in front of the database.
 * `connectionUri` then goes through PgBouncer and `directConnectionUri`
 * bypasses it.
 *
 * **Example:** Transaction pooling
 * ```typescript
 * const db = yield* Railway.Postgres("Db", {
 *   project: site,
 *   pooling: { mode: "transaction" },
 * });
 * ```
 *
 * ### Migrations
 * Pass a directory, `{ dir, table? }`, or a `Drizzle.Schema` resource, with
 * `public: true`. Alchemy applies pending files on deploy over
 * `publicDirectConnectionUri`, which bypasses PgBouncer.
 *
 * **Example:** Directory
 * ```typescript
 * const db = yield* Railway.Postgres("Db", {
 *   project: site,
 *   public: true,
 *   migrations: "./migrations",
 * });
 * ```
 *
 * **Example:** Drizzle.Schema
 * ```typescript
 * const schema = yield* Drizzle.Schema("app-schema", {
 *   schema: "./src/schema.ts",
 *   out: "./migrations",
 * });
 *
 * const db = yield* Railway.Postgres("Db", {
 *   project: site,
 *   public: true,
 *   migrations: schema,
 * });
 * ```
 *
 * A file that fails rolls back and is not recorded, so the deploy fails and
 * the database is as it was before that file.
 *
 * `importFiles` lists further `.sql` files, such as seed data, applied after
 * migrations and again whenever a file's contents change.
 *
 * ### Point-in-time recovery
 * `pointInTimeRecovery: true` archives WAL to a Railway bucket, so Railway can
 * restore the database to any moment in roughly the last four weeks. A restore
 * forks a new service in Railway's dashboard. Turning `pointInTimeRecovery` off
 * deletes the bucket and its archive.
 *
 * **Example:** Enable point-in-time recovery
 * ```typescript
 * const db = yield* Railway.Postgres("Db", {
 *   project: site,
 *   pointInTimeRecovery: true,
 * });
 * ```
 *
 * ### Backups and volume size
 * `backups` sets the scheduled backups of every data node's volume, and
 * `volumeSizeMB` grows every data node's volume. A volume cannot shrink.
 *
 * **Example:** Daily backups on a 100 GB volume
 * ```typescript
 * const db = yield* Railway.Postgres("Db", {
 *   project: site,
 *   backups: ["daily", "weekly"],
 *   volumeSizeMB: 100_000,
 * });
 * ```
 *
 * ### Region
 * `region` places the service and its volume. Changing it migrates the volume,
 * and the database is down while Railway copies it. If Railway does not finish
 * the move, the deploy fails with `PostgresRegionMoveFailed`.
 *
 * **Example:** Pin a region
 * ```typescript
 * const db = yield* Railway.Postgres("Db", {
 *   project: site,
 *   region: "europe-west4-drams3a",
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
 * const db = yield* Railway.Postgres("Db", {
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
 * Railway changes a database password only by generating a new one
 * ([Regenerate](https://docs.railway.com/databases/database-view)).
 * Change `passwordRotation` to any new value and the next deploy regenerates
 * it. Services and Functions given `db.connectionUri` redeploy with it.
 *
 * **Example:** Rotate
 * ```typescript
 * const db = yield* Railway.Postgres("Db", {
 *   project: site,
 *   passwordRotation: 2, // was 1
 * });
 * ```
 *
 * ### Migrating from an earlier alchemy Railway.Postgres <!-- api-prose -->
 * A database created by an earlier version of alchemy's provider, which
 * deployed a plain image instead of Railway's template, is not upgraded in
 * place: `reconcile` refuses it with `Railway.PostgresTemplateMismatch`
 * before making any cloud write, leaving data and existing proxies
 * untouched, while `read` and `lookup` keep working.
 *
 * **Recommended path (before upgrading):** Add `RemovalPolicy.retain()` to
 * the existing database and run `alchemy deploy` while still on the prior
 * release. Then upgrade, remove the old declaration (referencing it via
 * `Railway.Postgres.lookup({ projectId, environmentId, serviceId })` if
 * services still need its URI during cutover), deploy a new managed
 * `Railway.Postgres` under a new logical id, copy the data with `pg_dump`
 * and `pg_restore`, switch your bindings to the new database, and delete the
 * old service in Railway.
 *
 * **If you already upgraded first:** Add `RemovalPolicy.retain()` to the
 * existing database and run `alchemy deploy`. Alchemy persists the retain
 * policy before `reconcile` fails with `Railway.PostgresTemplateMismatch`
 * and makes no cloud writes. On the next deploy, remove the old declaration
 * (referencing it with `Railway.Postgres.lookup({ projectId, environmentId, serviceId })`
 * during cutover if needed) so Alchemy drops it from state without deleting
 * the database, then deploy the new `Railway.Postgres` under a new logical
 * id, copy data with `pg_dump` and `pg_restore`, switch bindings, and delete
 * the old service in Railway.
 *
 * ### Protecting the data
 * Moving a Postgres to another project or environment replaces it, and the old
 * one is deleted with its data. `RemovalPolicy.protect()` (from
 * `alchemy/RemovalPolicy`) fails any plan that would replace or delete it.
 * `RemovalPolicy.retain()` keeps the database on Railway when the stack stops
 * managing it.
 *
 * **Example:** Protect it in production
 * ```typescript
 * const db = yield* Railway.Postgres("Db", { project: site }).pipe(
 *   RemovalPolicy.protect(stack.stage === "prod"),
 * );
 * ```
 *
 * ### Module-scope declarations
 * Resource-valued props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope Postgres
 * ```typescript
 * // src/db.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Db = Railway.Postgres("Db", { project: Site });
 * ```
 *
 * ### Destroying needs project Admin <!-- api-prose -->
 * Only a project Admin can delete a Railway service. A "Can edit" member can
 * deploy and update this Postgres, but destroy fails with
 * `Railway.DeleteNeedsAdmin` and the Postgres stays in state. Destroy again with
 * an Admin token. Destroy deletes the cluster's replicas, PgBouncer, their
 * volumes and the PITR bucket with the database.
 *
 * ### Railway Infrastructure as Code ownership <!-- api-prose -->
 * Alchemy claims the Postgres's name, at `service.<name>` and
 * `database.<name>`, under this stage's named partial,
 * `alchemy-<stack>-<stage>-<hash>`, so `railway config apply` leaves it
 * alone. A name another partial claims fails with
 * `Railway.OwnershipConflict`. An existing Postgres with no state under a
 * foreign claim is taken over only with `--adopt`, which also moves the
 * claim to this stage. While it creates a Postgres under a `name` you give,
 * the stage also claims a placeholder address,
 * `service.alchemy-pending-<fqnHash>-<nameHash>`, so the next deploy after an interrupted
 * create finds the service it left. Both show in
 * `railway config partials list`. Destroy releases them. Releasing needs
 * environment `ADMIN`: without it the claims stay, and the destroy logs the
 * `railway config partials release` command an admin can run.
 *
 * ### Looking up an existing Postgres service
 * `Postgres.lookup` references a Postgres service Alchemy doesn't manage (created in
 * the Railway dashboard or by another stack). It is read during
 * plan/deploy, never created, updated or deleted.
 *
 * **Example:** Connect to an existing Postgres
 * ```typescript
 * const db = Railway.Postgres.lookup({
 *   projectId: "a1b2c3d4-…",
 *   environmentId: "e5f6a7b8-…",
 *   serviceId: "c9d0e1f2-…",
 * });
 * const url = db.connectionUri;
 * ```
 *
 * @resource
 * @product Postgres
 */
export const Postgres: typeof PostgresResource = Object.assign(
  (id: string, props: PostgresProps | Effect.Effect<PostgresProps, never, Providers>) =>
    PostgresResource(id, resolveDatabaseProps(props)),
  PostgresResource,
);

export class PostgresNotCreated extends Data.TaggedError("Railway.PostgresNotCreated")<{
  resourceName: string;
  projectId: string;
}> {
  override get message(): string {
    return `Railway did not return a Postgres service named "${this.resourceName}" in project ${this.projectId} after deploying its template.`;
  }
}

export class PostgresProjectRequired extends Data.TaggedError("Railway.PostgresProjectRequired")<{
  message: string;
}> {}

/** A Railway workflow behind one step of the Postgres lifecycle failed or did not finish. */
export class PostgresWorkflowFailed extends Data.TaggedError("Railway.PostgresWorkflowFailed")<{
  /** The workflow's step, such as `converting to HA` or `pitr`. */
  workflow: string;
  workflowId?: string;
  error: string;
  /** Groups that appeared in the project while the failed workflow ran, which it may have left. */
  leftGroupIds?: ReadonlyArray<string>;
}> {
  override get message(): string {
    const left =
      this.leftGroupIds !== undefined && this.leftGroupIds.length > 0
        ? ` Group ${this.leftGroupIds.join(", ")} appeared in the project while it ran and may be left over; delete it in Railway if nothing else made it.`
        : "";
    return `Railway workflow${this.workflowId !== undefined ? ` ${this.workflowId}` : ""} (${this.workflow}) failed: ${this.error}${left}`;
  }
}

/**
 * The environment holds staged changes that are not Alchemy's. Committing the
 * template Alchemy stages would deploy them too, so nothing was staged.
 */
export class PostgresStagedChangesPending extends Data.TaggedError(
  "Railway.PostgresStagedChangesPending",
)<{
  environmentId: string;
  serviceId: string;
}> {
  override get message(): string {
    return `Railway environment ${this.environmentId} holds staged changes, which committing Postgres service ${this.serviceId}'s template would deploy. Deploy or discard them in Railway, then deploy again.`;
  }
}

/** The `highAvailability` size is outside what Railway's `postgres-ha` template offers. Nothing was changed. */
export class PostgresHighAvailabilityNotEligible extends Data.TaggedError(
  "Railway.PostgresHighAvailabilityNotEligible",
)<{
  serviceId: string;
  reason: "size" | "proxies";
  detail: string;
}> {
  override get message(): string {
    return `Railway Postgres service ${this.serviceId} cannot become the high-availability cluster asked for (${this.reason}): ${this.detail}`;
  }
}

/**
 * The props ask a running Postgres cluster for another number of replicas or
 * coordinators. Railway has no mutation that resizes a cluster, so nothing was
 * changed.
 */
export class PostgresHighAvailabilityReplicasImmutable extends Data.TaggedError(
  "Railway.PostgresHighAvailabilityReplicasImmutable",
)<{
  serviceId: string;
  field: "replicas" | "coordinators";
  observed: number;
  desired: number;
}> {
  override get message(): string {
    return `Railway Postgres cluster ${this.serviceId} runs ${this.observed} ${this.field}, and the props ask for ${this.desired}. A running cluster's ${this.field} cannot change: restore ${this.observed}, change it in Railway's dashboard, or turn \`highAvailability\` off and on again.`;
  }
}

/** Railway did not finish the high-availability conversion or revert it accepted. */
export class PostgresHighAvailabilityConversionFailed extends Data.TaggedError(
  "Railway.PostgresHighAvailabilityConversionFailed",
)<{
  serviceId: string;
  direction: "convert" | "revert";
  reason: string;
}> {
  override get message(): string {
    return this.direction === "convert"
      ? `Railway Postgres service ${this.serviceId} did not finish converting to high availability: ${this.reason}`
      : `Railway Postgres service ${this.serviceId} did not finish reverting to standalone: ${this.reason}`;
  }
}

/** Railway's template no longer has the shape Alchemy deploys. Nothing was deployed. */
export class PostgresTemplateUnsupported extends Data.TaggedError(
  "Railway.PostgresTemplateUnsupported",
)<{
  code: string;
  detail: string;
}> {
  override get message(): string {
    return `Railway's "${this.code}" template cannot be deployed as Alchemy expects: ${this.detail}`;
  }
}

/** `volumeSizeMB` is smaller than a data node's volume. Railway volumes only grow, so nothing was changed. */
export class PostgresVolumeSizeCannotShrink extends Data.TaggedError(
  "Railway.PostgresVolumeSizeCannotShrink",
)<{
  serviceId: string;
  volumeId: string;
  sizeMB: number;
  desiredMB: number;
}> {
  override get message(): string {
    return `Railway Postgres volume ${this.volumeId} of service ${this.serviceId} is ${this.sizeMB} MB, and \`volumeSizeMB\` asks for ${this.desiredMB} MB. A Railway volume cannot shrink: set \`volumeSizeMB\` to ${this.sizeMB} or more.`;
  }
}

export class PostgresDeployFailed extends Data.TaggedError("Railway.PostgresDeployFailed")<{
  serviceId: string;
  status: string;
  deploymentId: string | undefined;
  /** The errors Railway recorded in the deployment's events, or else the last lines of its log. */
  reason?: string;
}> {
  override get message(): string {
    const summary = `Railway Postgres service ${this.serviceId} did not deploy successfully (deployment ${this.deploymentId ?? "none"}, status ${this.status})`;
    return this.reason === undefined ? `${summary}.` : `${summary}: ${this.reason}`;
  }
}

/**
 * Railway did not finish moving the Postgres volume to the requested region. The
 * database is not recreated.
 */
export class PostgresRegionMoveFailed extends Data.TaggedError("Railway.PostgresRegionMoveFailed")<{
  /** Railway service id of the Postgres container. */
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
    const summary = `Railway Postgres volume ${this.volumeId} did not move to ${this.region} (it is ${this.state ?? "unknown"} in ${this.observed ?? "no region"})`;
    return this.reason === undefined ? `${summary}.` : `${summary}: ${this.reason}`;
  }
}

export class PostgresVolumeNotCreated extends Data.TaggedError("Railway.PostgresVolumeNotCreated")<{
  serviceId: string;
}> {
  override get message(): string {
    return `Railway did not attach a volume to Postgres service ${this.serviceId} after deploying its template.`;
  }
}

/**
 * The service was created by an earlier version of alchemy's Railway.Postgres,
 * which deployed a plain image instead of Railway's Postgres template. Nothing
 * was changed.
 */
export class PostgresTemplateMismatch extends Data.TaggedError("Railway.PostgresTemplateMismatch")<{
  serviceId: string;
  resourceName: string;
}> {
  override get message(): string {
    return `Railway.Postgres "${this.resourceName}" (service ${this.serviceId}) was created by an earlier version of alchemy's Railway.Postgres, which deployed a plain image instead of Railway's Postgres template. Upgrading it in place could lose its data, so nothing was changed. Follow the migration steps in the changelog.`;
  }
}

/**
 * `migrations` or `importFiles` is set and `public` is not true. Alchemy
 * applies them over the public TCP proxy, so nothing was changed.
 */
export class PostgresMigrationsNeedPublic extends Data.TaggedError(
  "Railway.PostgresMigrationsNeedPublic",
)<{
  resourceName: string;
}> {
  override get message(): string {
    return `Railway.Postgres "${this.resourceName}" applies \`migrations\` and \`importFiles\` over its public TCP proxy, and \`public\` is not true, so nothing was changed. Set \`public: true\`, or remove them and run the SQL from a Service in the project over \`directConnectionUri\`.`;
  }
}

/**
 * Railway gives no public URL that bypasses PgBouncer, so no migration or
 * import file ran. The database and the rest of its props are deployed.
 */
export class PostgresPublicDirectUriMissing extends Data.TaggedError(
  "Railway.PostgresPublicDirectUriMissing",
)<{
  serviceId: string;
}> {
  override get message(): string {
    return `Railway gives Postgres service ${this.serviceId} no public URL that bypasses PgBouncer (\`publicDirectConnectionUri\` is empty), so no migration or import file ran. Turn \`pooling\` off, or remove \`migrations\` and \`importFiles\` and run the SQL from a Service in the project over \`directConnectionUri\`.`;
  }
}
const isPostgresImage = (image: string | null | undefined) =>
  image != null && /postgres/i.test(image);

/**
 * Private Postgres URI (`{name}.railway.internal:5432`), `Redacted`.
 *
 * @deprecated Read `connectionUri` from the resource instead.
 */
export const privateConnectionUri = (input: {
  user: string;
  password: string | Redacted.Redacted<string>;
  name: string;
  host?: string;
  database: string;
}): Redacted.Redacted<string> =>
  Redacted.make(
    `postgresql://${encodeURIComponent(input.user)}:${encodeURIComponent(unwrapRedacted(input.password))}@${input.host ?? `${input.name}.railway.internal`}:${POSTGRES_PORT}/${encodeURIComponent(input.database)}?sslmode=no-verify`,
  );

/**
 * Public TCP-proxy Postgres URI, `Redacted`.
 *
 * @deprecated Read `publicConnectionUri` from the resource instead.
 */
export const publicConnectionUri = (input: {
  user: string;
  password: string | Redacted.Redacted<string>;
  domain: string;
  port: number;
  database: string;
}): Redacted.Redacted<string> =>
  Redacted.make(
    `postgresql://${encodeURIComponent(input.user)}:${encodeURIComponent(unwrapRedacted(input.password))}@${input.domain}:${input.port}/${encodeURIComponent(input.database)}?sslmode=no-verify`,
  );

const parseTemplate = (code: string, serializedConfig: unknown) =>
  parseTemplateJson(
    serializedConfig,
    (detail) => new PostgresTemplateUnsupported({ code, detail }),
  );

// Clusters converted before templates declared `clusterWiring` use Patroni's names.
const PATRONI_DEFAULT_WIRING: ClusterWiringConfig = {
  replicaNodeNameVariable: "PATRONI_NAME",
  dataNodesVariable: "POSTGRES_NODES",
  dataNodesEntryFormat: "{host}:${{{rootName}.PGPORT}}:8008",
  internalNodeNameVariable: "ETCD_NAME",
  coordinatorHostsVariable: "PATRONI_ETCD3_HOSTS",
  coordinatorPort: 2379,
};

/**
 * The `postgres-ha` template at the size `options` asks for. Unset sizes keep the
 * template's. Every member is named after the root so two clusters in one
 * project never collide.
 */
const clusterTemplateConfig = (
  config: TemplateConfig,
  serviceId: string,
  rootName: string,
  options: PostgresHighAvailabilityOptions,
) =>
  // Node names follow the template's (etcd bootstraps from the node its `ETCD_INITIAL_CLUSTER`
  // names, "etcd-1"), so they are stamped before the services are renamed.
  withClusterMemberNames(config.services, {
    serviceId,
    rootName,
    numberedRoles: ["replica", "internal"],
    restampOrder: "beforeRename",
    defaultWiring: PATRONI_DEFAULT_WIRING,
    replicas: options.replicas,
    coordinators: options.coordinators,
    proxies: options.proxies,
    onInvalidSize: ({ field, allowed, desired }) =>
      new PostgresHighAvailabilityNotEligible({
        serviceId,
        reason: "size",
        detail: `Railway's Postgres cluster offers ${allowed.join(", ")} ${field}, not ${desired}`,
      }),
  }).pipe(Effect.map((services) => ({ ...config, services })));

const withPoolMode = (config: TemplateConfig, mode: PostgresPoolMode | undefined) =>
  mode === undefined
    ? config
    : {
        ...config,
        services: Object.fromEntries(
          Object.entries(config.services ?? {}).map(([key, service]) => [
            key,
            templateRoleOf(service) === "edge"
              ? withTemplateVariable(service, POOL_MODE_VARIABLE, mode)
              : service,
          ]),
        ),
      };

type ConfigService = NonNullable<NonNullable<EnvironmentConfig["services"]>[string]>;

interface Topology {
  /** The cluster's switch variable reads "true" on the root. */
  readonly clustered: boolean;
  /** The root carries the WAL archive variables. */
  readonly recovery: boolean;
  /** Every live service whose parent chain leads to the root. */
  readonly memberIds: ReadonlyArray<string>;
  /** The members the HA conversion made: everything but PgBouncer. */
  readonly clusterIds: ReadonlyArray<string>;
  /** The replica data nodes. */
  readonly replicaIds: ReadonlyArray<string>;
  readonly poolerId: string | undefined;
  readonly poolerGroupId: string | undefined;
  /** HAProxy, the cluster's entry service. */
  readonly entryId: string | undefined;
  readonly entryGroupId: string | undefined;
  readonly coordinatorIds: ReadonlyArray<string>;
  readonly clusterVolumeIds: ReadonlyArray<string>;
  readonly proxies: number;
  readonly poolMode: string | undefined;
  readonly recoveryUnrenderedVars: ReadonlyArray<Readonly<Record<string, string>>>;
  /** The volumes each member mounts. */
  readonly volumeIds: ReadonlyArray<string>;
  readonly groupIds: (name: string) => ReadonlyArray<string>;
  readonly config: EnvironmentConfig | undefined;
}

const topologyOf = (
  config: EnvironmentConfig | undefined,
  rootId: string,
): Omit<Topology, "clustered" | "poolMode" | "recoveryUnrenderedVars"> => {
  const services = config?.services ?? {};
  const root = services[rootId];
  const leadsToRoot = (id: string) => {
    const seen = new Set<string>();
    let parent = services[id]?.parentServiceId ?? undefined;
    while (parent !== undefined && !seen.has(parent)) {
      if (parent === rootId) return true;
      seen.add(parent);
      parent = services[parent]?.parentServiceId ?? undefined;
    }
    return false;
  };
  const members = Object.entries(services).filter(
    (entry): entry is [string, ConfigService] =>
      entry[0] !== rootId &&
      entry[1] != null &&
      entry[1].isDeleted !== true &&
      leadsToRoot(entry[0]),
  );
  const pooler = members.find(([, service]) =>
    (service.source?.image ?? "").toLowerCase().includes(POOLER_IMAGE),
  );
  const cluster = members.filter(([id]) => id !== pooler?.[0]);
  const entry = cluster.find(([, service]) => service.clusterRole === "edge");
  const grouped =
    (entry?.[1]?.groupId != null ? entry : undefined) ??
    cluster.find(([, service]) => service.groupId != null);
  const coordinatorIds = cluster
    .filter(([, service]) => service.clusterRole === "internal")
    .map(([id]) => id)
    .sort();
  return {
    config: config ?? undefined,
    recovery: root?.variables?.[RECOVERY_VARIABLE] != null,
    memberIds: members.map(([id]) => id),
    clusterIds: cluster.map(([id]) => id),
    replicaIds: cluster
      .filter(([, service]) => service.clusterRole === "replica")
      .map(([id]) => id)
      .sort(),
    poolerId: pooler?.[0],
    poolerGroupId: pooler?.[1].groupId ?? undefined,
    entryId: entry?.[0],
    entryGroupId: grouped?.[1].groupId ?? undefined,
    coordinatorIds,
    clusterVolumeIds: cluster.flatMap(([, service]) => Object.keys(service.volumeMounts ?? {})),
    proxies: entry === undefined ? 0 : countServiceReplicas(entry[1]),
    volumeIds: members.flatMap(([, service]) => Object.keys(service.volumeMounts ?? {})),
    groupIds: (name) => namedGroupIdsIn(config, name),
  };
};

const readRecoverySidecarVars = (
  projectId: string,
  environmentId: string,
  config: EnvironmentConfig | undefined,
  memberIds: ReadonlyArray<string>,
) => {
  const sidecarIds = memberIds.filter((id) =>
    /pgbackrest|pitr/i.test(config?.services?.[id]?.source?.image ?? ""),
  );
  return sidecarIds.length === 0
    ? Effect.succeed([] as ReadonlyArray<Record<string, string>>)
    : Effect.forEach(sidecarIds, (id) => listVariableMap(projectId, environmentId, id), {
        concurrency: 4,
      });
};

// The environment config lists variables without their values, so the switch and the pool
// mode are read from the services' variables.
const readTopology = Effect.fn(function* (
  projectId: string,
  environmentId: string,
  rootId: string,
  knownConfig?: EnvironmentConfig,
) {
  const config = knownConfig ?? (yield* readOptionalEnvironmentConfig(environmentId));
  const structure = topologyOf(config, rootId);
  const switchVariable = config?.services?.[rootId]?.haActiveVariable || CLUSTER_SWITCH_VARIABLE;
  const root = yield* listVariableMap(projectId, environmentId, rootId);
  const sidecarVars = yield* readRecoverySidecarVars(
    projectId,
    environmentId,
    config,
    structure.memberIds,
  );
  const pooler =
    structure.poolerId === undefined
      ? {}
      : yield* listVariableMap(projectId, environmentId, structure.poolerId);
  const hasSidecarRecovery = sidecarVars.some((vars) => vars[RECOVERY_VARIABLE] != null);
  return {
    ...structure,
    recovery: structure.recovery || hasSidecarRecovery,
    clustered: root[switchVariable] === "true",
    poolMode: pooler[POOL_MODE_VARIABLE],
    recoveryUnrenderedVars: [root, ...sidecarVars],
  } satisfies Topology;
});

const frontServiceOf = (topology: Topology, rootId: string) =>
  topology.poolerId ?? (topology.clustered ? topology.entryId : undefined) ?? rootId;

const awaitWorkflow = (workflowId: string | null | undefined, step: string) =>
  waitForWorkflow({
    workflowId,
    step,
    onFailed: ({ workflowId, step, status, error }) =>
      new PostgresWorkflowFailed({
        workflow: step,
        workflowId,
        error:
          status === "Error"
            ? (error ?? "Railway's workflow failed")
            : "Railway's workflow did not finish within six minutes",
      }),
  });

const settle = <E, R>(
  check: Effect.Effect<boolean, E, R>,
  input: {
    step: string;
    times: number;
    reason: string;
  },
) =>
  settleDatabaseCondition(check, {
    times: input.times,
    onTimeout: () =>
      new PostgresWorkflowFailed({
        workflow: input.step,
        error: input.reason,
      }),
  });

/**
 * Stages a change on the database, names its group, commits it and waits until
 * Railway has applied it. A change an interrupted run left staged is committed
 * first. Anything else staged in the environment stops it before any write. A
 * failure before the commit discards what was staged.
 */
const stageAndCommit = <E, R, E2, R2>(input: {
  resourceName: string;
  projectId: string;
  environmentId: string;
  serviceId: string;
  /** The name the staged groups take, by which delete finds them. */
  groupName: string;
  step: string;
  stage:
    | Effect.Effect<void, E, R>
    | ((context: { readonly groupsBefore: ReadonlySet<string> }) => Effect.Effect<void, E, R>);
  applied: Effect.Effect<boolean, E2, R2>;
  extraServiceIds?: ReadonlyArray<string>;
  extraGroupIds?: ReadonlyArray<string>;
  createsResources?: boolean;
}) =>
  Effect.gen(function* () {
    const createsResources = input.createsResources !== false;
    const done = yield* stageAndCommitDatabaseChange({
      environmentId: input.environmentId,
      projectId: input.projectId,
      snapshotBeforeStage: createsResources,
      ...(createsResources ? { groupName: input.groupName } : {}),
      serviceId: input.serviceId,
      resource: "Railway.Postgres",
      step: input.step,
      commitMessage: `Alchemy: ${input.step} ${input.resourceName}`,
      extraServiceIds: input.extraServiceIds,
      extraGroupIds: input.extraGroupIds,
      recoveryArchiveVars: ["WAL_ARCHIVE_BUCKET", "WAL_ARCHIVE_KEY"],
      verifyStaged: {
        onNothingStaged: () =>
          new PostgresWorkflowFailed({
            workflow: input.step,
            error: "Railway accepted the change but staged nothing",
          }),
      },
      rollback: (volumesBefore, groupsBefore) =>
        discardStagedDatabaseChanges({
          engine: "Postgres",
          projectId: input.projectId,
          environmentId: input.environmentId,
          serviceId: input.serviceId,
          groupName: createsResources ? input.groupName : undefined,
          extraServiceIds: input.extraServiceIds,
          extraGroupIds: input.extraGroupIds,
          recoveryArchiveVars: ["WAL_ARCHIVE_BUCKET", "WAL_ARCHIVE_KEY"],
          ...(createsResources
            ? { volumesBefore, preserveGroupIds: groupsBefore }
            : { deleteCreatedResources: false }),
        }),
      stage: input.stage,
      applied: input.applied,
      awaitWorkflow,
      onForeignStaged: () =>
        new PostgresStagedChangesPending({
          environmentId: input.environmentId,
          serviceId: input.serviceId,
        }),
    });
    if (done) return;
    yield* settle(input.applied, {
      step: input.step,
      times: 12,
      reason: "Railway committed the change, but the environment does not show it applied",
    });
  });

// A failed template workflow can make a group it never stages, which nothing ties to
// this database.
const awaitTemplateStageWorkflow = (
  projectId: string,
  groupsBefore: ReadonlySet<string>,
  workflowId: string | null,
  step: string,
) =>
  awaitWorkflow(workflowId, step).pipe(
    Effect.catchTag("Railway.PostgresWorkflowFailed", (failed) =>
      Effect.gen(function* () {
        const ids = yield* Effect.option(projectGroups(projectId, (group) => group.id));
        const leftGroupIds = Option.isSome(ids)
          ? ids.value.filter((id) => !groupsBefore.has(id))
          : [];
        if (leftGroupIds.length === 0) return yield* failed;
        return yield* new PostgresWorkflowFailed({
          workflow: failed.workflow,
          ...(failed.workflowId !== undefined ? { workflowId: failed.workflowId } : {}),
          error: failed.error,
          leftGroupIds,
        });
      }),
    ),
  );

const stageTemplate = (input: {
  code: string;
  projectId: string;
  environmentId: string;
  serviceId: string;
  groupsBefore: ReadonlySet<string>;
  adjust?: (config: TemplateConfig) => TemplateConfig;
}) =>
  Effect.gen(function* () {
    const step = `staging Railway's ${input.code} template`;
    const template = yield* readTemplateByCode(input.code);
    const parsed = yield* parseTemplate(input.code, template.serializedConfig);
    const serializedConfig = input.adjust !== undefined ? input.adjust(parsed) : parsed;
    const deployed = yield* templateDeployV2({
      templateId: template.id,
      projectId: input.projectId,
      environmentId: input.environmentId,
      existingRootServiceId: input.serviceId,
      serializedConfig,
      stageOnly: true,
    });
    yield* awaitTemplateStageWorkflow(
      input.projectId,
      input.groupsBefore,
      deployed.workflowId,
      step,
    );
  });

const stageRevert = (input: {
  code: string;
  projectId: string;
  environmentId: string;
  serviceId: string;
}) =>
  Effect.gen(function* () {
    const step = `staging the revert of Railway's ${input.code} template`;
    const { workflowId } = yield* templateRevertV2({
      templateCode: input.code,
      projectId: input.projectId,
      environmentId: input.environmentId,
      rootServiceId: input.serviceId,
      stageOnly: true,
    });
    yield* awaitWorkflow(workflowId, step);
  });

interface Placed {
  readonly resourceName: string;
  readonly projectId: string;
  readonly environmentId: string;
  readonly serviceId: string;
  readonly groupName: string;
}

// The template's first deployment boots the fresh volume; the wait never deploys again.
const waitForFirstBoot = Effect.fn(function* (environmentId: string, serviceId: string) {
  const deployed = yield* waitForDatabaseDeployment(
    "Railway.Postgres",
    environmentId,
    serviceId,
    undefined,
    { times: 35 },
  );
  if (!deployReady(deployed.status)) {
    const reason = yield* databaseFailureReason(deployed.deploymentId);
    return yield* new PostgresDeployFailed({
      serviceId,
      status: deployed.status ?? "pending",
      deploymentId: deployed.deploymentId,
      reason,
    });
  }
  return deployed;
});

/** Waits for the deployment a committed change starts, after the one before it. */
const requireRedeployed = Effect.fn(function* (
  environmentId: string,
  serviceId: string,
  previousId: string | undefined,
) {
  const redeployed = yield* awaitDatabaseRedeployment(
    "Railway.Postgres",
    environmentId,
    serviceId,
    previousId,
    { times: 30, interval: "2 seconds", waitTimes: 35 },
  );
  if (redeployed === undefined) {
    return yield* waitForFirstBoot(environmentId, serviceId);
  }
  if (!deployReady(redeployed.status)) {
    const reason = yield* databaseFailureReason(redeployed.deploymentId);
    return yield* new PostgresDeployFailed({
      serviceId,
      status: redeployed.status ?? "pending",
      deploymentId: redeployed.deploymentId,
      reason,
    });
  }
  return redeployed;
});

const followRecoveryWorkflow = (placed: Placed, direction: "enabling" | "disabling") =>
  awaitRecoveryWorkflow({
    environmentId: placed.environmentId,
    rootServiceId: placed.serviceId,
    times: 60,
    interval: "10 seconds",
    onFailed: (progress) =>
      new PostgresWorkflowFailed({
        workflow: "pitr",
        error:
          progress?.phase === "FAILED"
            ? `${progress.errorMessage ?? `Railway's workflow ${direction} PITR failed`} (phase ${progress.failedAtPhase ?? "unknown"})`
            : `Railway's workflow ${direction} PITR did not finish within ten minutes`,
      }),
  });

const recoveryApplied = (placed: Placed, on: boolean) =>
  readTopology(placed.projectId, placed.environmentId, placed.serviceId).pipe(
    Effect.map((t) => t.recovery === on),
  );

const enableRecovery = Effect.fn(function* (
  placed: Placed,
  topology: Topology,
  fqn: string,
  reconcile: ownership.ReconcileState,
) {
  let claimedBucketId: string | undefined;
  let claimedGroupIds: ReadonlyArray<string> = [];
  if (topology.clustered) {
    yield* enableClusterRecovery({
      environmentId: placed.environmentId,
      projectId: placed.projectId,
      rootServiceId: placed.serviceId,
    });
    yield* followRecoveryWorkflow(placed, "enabling");
    yield* settle(recoveryApplied(placed, true), {
      step: "enabling PITR",
      times: 12,
      reason: "the cluster does not show the WAL archive variables",
    });
  } else {
    const before = (yield* getDatabaseInstance(placed.environmentId, placed.serviceId))
      ?.latestDeployment?.id;
    yield* stageAndCommit({
      ...placed,
      step: "enabling PITR",
      stage: ({ groupsBefore }) =>
        stageTemplate({ ...placed, code: RECOVERY_TEMPLATE, groupsBefore }),
      applied: recoveryApplied(placed, true),
    });
    const committed = yield* readTopology(placed.projectId, placed.environmentId, placed.serviceId);
    claimedBucketId = yield* resolveRecoveryBucketId({
      projectId: placed.projectId,
      environmentId: placed.environmentId,
      config: committed.config,
      candidateUnrenderedVars: committed.recoveryUnrenderedVars,
      renderedVars: readDatabaseVariables(placed.projectId, placed.environmentId, placed.serviceId),
      archivePrefix: "WAL",
    });
    if (claimedBucketId !== undefined) {
      yield* claimRecoveryBucket({
        projectId: placed.projectId,
        environmentId: placed.environmentId,
        bucketId: claimedBucketId,
        reconcile,
        fqn,
      });
    }
    const groupIds = committed.groupIds(placed.groupName);
    if (groupIds.length > 0) {
      yield* ownership.claimCluster(
        { environmentId: placed.environmentId, fqn },
        { members: Effect.succeed([]), groupIds },
        reconcile,
      );
      claimedGroupIds = groupIds;
    }
    yield* requireRedeployed(placed.environmentId, placed.serviceId, before);
  }
  const after = yield* readTopology(placed.projectId, placed.environmentId, placed.serviceId);
  const bucketId =
    claimedBucketId ??
    (yield* resolveRecoveryBucketId({
      projectId: placed.projectId,
      environmentId: placed.environmentId,
      config: after.config,
      candidateUnrenderedVars: after.recoveryUnrenderedVars,
      renderedVars: readDatabaseVariables(placed.projectId, placed.environmentId, placed.serviceId),
      archivePrefix: "WAL",
    }));
  return { bucketId, topology: after, claimedBucketId, claimedGroupIds };
});

const disableRecovery = Effect.fn(function* (
  placed: Placed,
  topology: Topology,
  bucketId: string | undefined,
  fqn: string,
) {
  const resolvedBucketId =
    bucketId ??
    (yield* resolveRecoveryBucketId({
      projectId: placed.projectId,
      environmentId: placed.environmentId,
      config: topology.config,
      candidateUnrenderedVars: topology.recoveryUnrenderedVars,
      renderedVars: readDatabaseVariables(placed.projectId, placed.environmentId, placed.serviceId),
      archivePrefix: "WAL",
    }));
  const preparedBucket =
    resolvedBucketId !== undefined && resolvedBucketId.length > 0
      ? yield* prepareRecoveryBucketDelete({
          projectId: placed.projectId,
          environmentId: placed.environmentId,
          bucketId: resolvedBucketId,
          force: false,
        })
      : undefined;
  let after: Topology | undefined;
  if (topology.clustered) {
    yield* disableClusterRecovery({
      environmentId: placed.environmentId,
      projectId: placed.projectId,
      rootServiceId: placed.serviceId,
    });
    yield* followRecoveryWorkflow(placed, "disabling");
    yield* settle(recoveryApplied(placed, false), {
      step: "disabling PITR",
      times: 12,
      reason: "the cluster still shows the WAL archive variables",
    });
  } else {
    const before = (yield* getDatabaseInstance(placed.environmentId, placed.serviceId))
      ?.latestDeployment?.id;
    const candidateGroupIds = topology
      .groupIds(placed.groupName)
      .filter(
        (g) =>
          g !== topology.entryGroupId &&
          (topology.poolerId === undefined || g !== topology.poolerGroupId),
      );
    if (candidateGroupIds.length > 0) {
      yield* ownership.beforeDeleteCluster(
        { environmentId: placed.environmentId, fqn },
        { members: [], groupIds: candidateGroupIds },
        { force: undefined },
      );
    }
    yield* stageAndCommit({
      ...placed,
      step: "disabling point-in-time recovery",
      createsResources: false,
      extraGroupIds: candidateGroupIds,
      stage: stageRevert({ ...placed, code: RECOVERY_TEMPLATE }),
      applied: recoveryApplied(placed, false),
    });
    yield* requireRedeployed(placed.environmentId, placed.serviceId, before);
    if (candidateGroupIds.length > 0) {
      after = yield* readTopology(placed.projectId, placed.environmentId, placed.serviceId);
      const removedGroupIds = candidateGroupIds.filter(
        (g) => after!.config?.groups?.[g] == null || after!.config.groups[g]?.isDeleted === true,
      );
      if (removedGroupIds.length > 0) {
        yield* ownership.releaseCluster(
          { environmentId: placed.environmentId, fqn },
          { members: [], groupIds: removedGroupIds },
        );
      }
    }
  }
  if (resolvedBucketId !== undefined) {
    yield* deleteRecoveryBucket({
      projectId: placed.projectId,
      environmentId: placed.environmentId,
      bucketId: resolvedBucketId,
      commitMessage: "Alchemy: delete the Postgres point-in-time recovery bucket",
      force: false,
      ...(preparedBucket !== undefined ? { prepared: preparedBucket } : {}),
    });
  }
  return after;
});

const enablePooling = Effect.fn(function* (
  placed: Placed,
  mode: PostgresPoolMode | undefined,
  fqn: string,
  reconcile: ownership.ReconcileState,
) {
  yield* stageAndCommit({
    ...placed,
    step: "adding PgBouncer",
    stage: ({ groupsBefore }) =>
      stageTemplate({
        ...placed,
        code: POOLING_TEMPLATE,
        groupsBefore,
        adjust: (config) => withPoolMode(config, mode),
      }),
    applied: readOptionalEnvironmentConfig(placed.environmentId).pipe(
      Effect.map((config) => topologyOf(config, placed.serviceId).poolerId !== undefined),
    ),
  });
  const config = yield* readOptionalEnvironmentConfig(placed.environmentId);
  const structure = topologyOf(config, placed.serviceId);
  if (structure.poolerId !== undefined) {
    yield* ownership.claimCluster(
      { environmentId: placed.environmentId, fqn },
      {
        members: clusterMemberTargets(placed.environmentId, placed.projectId, [structure.poolerId]),
        groupIds: structure.poolerGroupId !== undefined ? [structure.poolerGroupId] : [],
      },
      reconcile,
    );
    yield* waitForFirstBoot(placed.environmentId, structure.poolerId);
  }
});

const disablePooling = Effect.fn(function* (placed: Placed, topology: Topology, fqn: string) {
  const poolerTargets = yield* clusterMemberTargets(
    placed.environmentId,
    placed.projectId,
    topology.poolerId !== undefined ? [topology.poolerId] : [],
  );
  const candidateGroupIds = [
    ...new Set([
      ...(topology.poolerGroupId !== undefined ? [topology.poolerGroupId] : []),
      ...topology.groupIds(placed.groupName),
    ]),
  ].filter((g) => !topology.clustered || g !== topology.entryGroupId);
  yield* ownership.beforeDeleteCluster(
    { environmentId: placed.environmentId, fqn },
    { members: poolerTargets, groupIds: candidateGroupIds },
    { force: undefined },
  );
  yield* stageAndCommit({
    ...placed,
    step: "removing PgBouncer",
    createsResources: false,
    extraServiceIds: topology.poolerId !== undefined ? [topology.poolerId] : undefined,
    extraGroupIds: candidateGroupIds,
    stage: stageRevert({ ...placed, code: POOLING_TEMPLATE }),
    applied: readOptionalEnvironmentConfig(placed.environmentId).pipe(
      Effect.map((config) => topologyOf(config, placed.serviceId).poolerId === undefined),
    ),
  });
  const after = yield* readTopology(placed.projectId, placed.environmentId, placed.serviceId);
  const removedGroupIds = candidateGroupIds.filter(
    (g) => after.config?.groups?.[g] == null || after.config.groups[g]?.isDeleted === true,
  );
  yield* ownership.releaseCluster(
    { environmentId: placed.environmentId, fqn },
    { members: poolerTargets, groupIds: removedGroupIds },
  );
  return after;
});

const setPoolMode = Effect.fn(function* (placed: Placed, poolerId: string, mode: PostgresPoolMode) {
  const before = (yield* getDatabaseInstance(placed.environmentId, poolerId))?.latestDeployment?.id;
  yield* stageAndCommit({
    ...placed,
    step: "changing PgBouncer's pool mode",
    createsResources: false,
    extraServiceIds: [poolerId],
    stage: mergeStagedChanges(placed.environmentId, {
      services: { [poolerId]: { variables: { [POOL_MODE_VARIABLE]: { value: mode } } } },
    }).pipe(Effect.asVoid),
    applied: listVariableMap(placed.projectId, placed.environmentId, poolerId).pipe(
      Effect.map((vars) => vars[POOL_MODE_VARIABLE] === mode),
    ),
  });
  yield* requireRedeployed(placed.environmentId, poolerId, before);
});

const enableCluster = Effect.fn(function* (
  placed: Placed,
  options: PostgresHighAvailabilityOptions,
  volume: Pick<CloudInstance, "id" | "volumeId">,
  fqn: string,
) {
  const rootDeploymentBefore = (yield* getDatabaseInstance(placed.environmentId, placed.serviceId))
    ?.latestDeployment?.id;
  yield* enableHighAvailability({
    engine: "Postgres",
    fqn,
    projectId: placed.projectId,
    environmentId: placed.environmentId,
    serviceId: placed.serviceId,
    groupName: placed.groupName,
    templateCode: CLUSTER_TEMPLATE,
    volumeId: volume.volumeId,
    volumeInstanceId: volume.id,
    rootDeploymentBefore,
    commitMessage: `Alchemy: converting to HA ${placed.resourceName}`,
    commitStep: "converting to HA",
    archiveVars: ["WAL_ARCHIVE_BUCKET", "WAL_ARCHIVE_KEY"],
    buildConfig: (serializedConfig) =>
      parseTemplate(CLUSTER_TEMPLATE, serializedConfig).pipe(
        Effect.flatMap((config) =>
          clusterTemplateConfig(config, placed.serviceId, placed.resourceName, options),
        ),
      ),
    awaitWorkflow,
    awaitStageWorkflow: (workflowId, step, groupsBefore) =>
      awaitTemplateStageWorkflow(placed.projectId, groupsBefore, workflowId ?? null, step),
    onBackupWorkflowFailed: ({ workflowId, error }) =>
      new PostgresWorkflowFailed({
        ...(workflowId !== undefined ? { workflowId } : {}),
        workflow: "backing the volume up before HA",
        error,
      }),
    onForeignStaged: () =>
      new PostgresStagedChangesPending({
        environmentId: placed.environmentId,
        serviceId: placed.serviceId,
      }),
    onNothingStaged: () =>
      new PostgresWorkflowFailed({
        workflow: "converting to HA",
        error: "Railway accepted the change but staged nothing",
      }),
    onClusterTimeout: () =>
      new PostgresHighAvailabilityConversionFailed({
        serviceId: placed.serviceId,
        direction: "convert",
        reason: "Railway committed the change, but the environment does not show it applied",
      }),
    readCluster: readTopology(placed.projectId, placed.environmentId, placed.serviceId).pipe(
      Effect.map((topology) =>
        topology.clustered && topology.entryId !== undefined ? topology : undefined,
      ),
    ),
    memberIdsOf: (topology) => topology.clusterIds,
    onUnready: (unready) =>
      new PostgresHighAvailabilityConversionFailed({
        serviceId: placed.serviceId,
        direction: "convert",
        reason: `these members did not deploy: ${unready.map((row) => `${row.id} (${row.status})`).join(", ")}`,
      }),
  });
});

/**
 * Reverts to standalone, then deletes the members Railway's revert leaves: their
 * services, and their volumes, which the revert detaches.
 */
const disableCluster = Effect.fn(function* (placed: Placed, topology: Topology, fqn: string) {
  const before = (yield* getDatabaseInstance(placed.environmentId, placed.serviceId))
    ?.latestDeployment?.id;
  const initialGroupIds = [
    ...new Set([
      ...topology.groupIds(placed.groupName),
      ...(topology.entryGroupId !== undefined ? [topology.entryGroupId] : []),
    ]),
  ];
  yield* disableHighAvailability({
    resourceType: "Postgres",
    fqn,
    projectId: placed.projectId,
    environmentId: placed.environmentId,
    serviceId: placed.serviceId,
    templateCode: CLUSTER_TEMPLATE,
    memberIds: topology.clusterIds,
    clusterVolumeIds: topology.clusterVolumeIds,
    initialGroupIds,
    step: `staging the revert of Railway's ${CLUSTER_TEMPLATE} template`,
    commitMessage: `Alchemy: reverting HA ${placed.resourceName}`,
    commitStep: "reverting HA",
    verifyStaged: {
      onNothingStaged: () =>
        new PostgresWorkflowFailed({
          workflow: "reverting HA",
          error: "Railway accepted the change but staged nothing",
        }),
    },
    applied: readTopology(placed.projectId, placed.environmentId, placed.serviceId).pipe(
      Effect.map((t) => !t.clustered),
    ),
    awaitWorkflow,
    onForeignStaged: () =>
      new PostgresStagedChangesPending({
        environmentId: placed.environmentId,
        serviceId: placed.serviceId,
      }),
    onRevertTimeout: () =>
      new PostgresHighAvailabilityConversionFailed({
        serviceId: placed.serviceId,
        direction: "revert",
        reason: "Railway committed the change, but the environment does not show it applied",
      }),
    volumeLabel: () => `volume of a reverted ${placed.resourceName} member`,
    groupIds: readOptionalEnvironmentConfig(placed.environmentId).pipe(
      Effect.map((config) => {
        const after = topologyOf(config, placed.serviceId);
        const livePoolerGroupId =
          after.poolerId !== undefined &&
          after.poolerGroupId !== undefined &&
          config?.groups?.[after.poolerGroupId] != null &&
          config.groups[after.poolerGroupId]?.isDeleted !== true
            ? after.poolerGroupId
            : undefined;
        return [...new Set([...initialGroupIds, ...after.groupIds(placed.groupName)])].filter(
          (groupId) => groupId !== livePoolerGroupId,
        );
      }),
    ),
  });
  yield* requireRedeployed(placed.environmentId, placed.serviceId, before);
});

const poolingShape = (pooling: PostgresProps["pooling"]): PostgresPooling | undefined =>
  pooling === undefined || pooling === false ? undefined : pooling === true ? {} : pooling;

const clusterOf = (
  structure: Pick<
    Topology,
    "entryId" | "entryGroupId" | "proxies" | "replicaIds" | "coordinatorIds" | "clusterVolumeIds"
  >,
): PostgresCluster | undefined =>
  structure.entryId !== undefined
    ? {
        groupId: structure.entryGroupId,
        proxyServiceId: structure.entryId,
        proxies: structure.proxies,
        replicaServiceIds: structure.replicaIds,
        coordinatorServiceIds: structure.coordinatorIds,
        volumeIds: structure.clusterVolumeIds,
      }
    : undefined;

const toAttrs = (input: {
  service: CloudService;
  instance: CloudAttributeInstance | undefined;
  imageUpdates: ObservedImageUpdates | undefined;
  volume: CloudInstance | undefined;
  backups: ReadonlyArray<PostgresBackupSchedule> | undefined;
  proxy: CloudProxy | undefined;
  projectId: string;
  environmentId: string;
  region: string | undefined;
  highAvailability: PostgresCluster | undefined;
  pooler: { readonly serviceId: string; readonly mode: string | undefined } | undefined;
  frontServiceId: string;
  pooled: boolean;
  rootVars: Readonly<Record<string, string>>;
  frontVars: Readonly<Record<string, string>>;
  pointInTimeRecovery: boolean;
  pointInTimeRecoveryBucketId: string | undefined;
  prior?: Partial<MigrationAttributes> & { importHashes?: Record<string, string> };
}): Postgres["Attributes"] => {
  const { rootVars, frontVars, proxy } = input;
  const user = rootVars.PGUSER ?? rootVars.POSTGRES_USER ?? "";
  const password = rootVars.PGPASSWORD ?? rootVars.POSTGRES_PASSWORD ?? "";
  const database = rootVars.PGDATABASE ?? rootVars.POSTGRES_DB ?? "";
  const domain = proxy !== undefined ? normalizeDomain(proxy.domain) : undefined;
  const connectionUri = Redacted.make(frontVars[DATABASE_URL_SECRET] ?? "");
  const publicUri =
    proxy === undefined || domain === undefined || domain.length === 0
      ? Redacted.make("")
      : (frontVars[DATABASE_PUBLIC_URL_SECRET] ?? "").length > 0
        ? Redacted.make(frontVars[DATABASE_PUBLIC_URL_SECRET]!)
        : password.length > 0
          ? publicConnectionUri({ user, password, domain, port: proxy.proxyPort, database })
          : Redacted.make("");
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
    highAvailability: input.highAvailability,
    pooler: input.pooler,
    frontServiceId: input.frontServiceId,
    tcpProxyId: proxy?.id,
    tcpProxyDomain: domain,
    tcpProxyPort: proxy?.proxyPort,
    user,
    database,
    connectionUri,
    directConnectionUri: input.pooled
      ? Redacted.make(frontVars.DATABASE_UNPOOLED_URL ?? "")
      : connectionUri,
    publicConnectionUri: publicUri,
    publicDirectConnectionUri: input.pooled
      ? proxy === undefined
        ? Redacted.make("")
        : Redacted.make(frontVars.DATABASE_PUBLIC_UNPOOLED_URL ?? "")
      : publicUri,
    pointInTimeRecovery: input.pointInTimeRecovery,
    pointInTimeRecoveryBucketId: input.pointInTimeRecoveryBucketId,
    ...migrationAttributesOf(input.prior),
    importHashes: input.prior?.importHashes ?? {},
  };
};

const observeOutputs = Effect.fn(function* (input: {
  service: CloudService;
  projectId: string;
  environmentId: string;
  volume: CloudInstance | undefined;
  instance: CloudAttributeInstance | undefined;
  region: string | undefined;
  pickProxy: (found: CloudProxy | undefined) => CloudProxy | undefined;
  pointInTimeRecoveryBucketId: string | undefined;
  observedTopology?: Topology;
  observedProxy?: CloudProxy | null;
  prior?: Partial<MigrationAttributes> & { importHashes?: Record<string, string> };
}) {
  const topology =
    input.observedTopology ??
    (yield* readTopology(input.projectId, input.environmentId, input.service.id));
  const frontServiceId = frontServiceOf(topology, input.service.id);
  const rootVars = yield* readDatabaseVariables(
    input.projectId,
    input.environmentId,
    input.service.id,
  );
  const frontVars =
    frontServiceId === input.service.id
      ? rootVars
      : yield* readDatabaseVariables(input.projectId, input.environmentId, frontServiceId);
  const observedProxy =
    input.observedProxy !== undefined
      ? (input.observedProxy ?? undefined)
      : yield* findProxy(input.environmentId, frontServiceId, POSTGRES_PORT);
  const backups =
    input.volume !== undefined && input.volume.id.length > 0
      ? yield* observedDatabaseBackups(input.volume.id)
      : undefined;
  const priorRecoveryBucketEntry =
    input.pointInTimeRecoveryBucketId !== undefined
      ? topology.config?.buckets?.[input.pointInTimeRecoveryBucketId]
      : undefined;
  const priorRecoveryBucketLive =
    priorRecoveryBucketEntry != null && priorRecoveryBucketEntry.isDeleted !== true;
  const pointInTimeRecoveryBucketId = topology.recovery
    ? priorRecoveryBucketLive
      ? input.pointInTimeRecoveryBucketId
      : ((yield* resolveRecoveryBucketId({
          projectId: input.projectId,
          environmentId: input.environmentId,
          config: topology.config,
          candidateUnrenderedVars: topology.recoveryUnrenderedVars,
          renderedVars: rootVars,
          archivePrefix: "WAL",
        })) ?? (topology.config === undefined ? input.pointInTimeRecoveryBucketId : undefined))
    : priorRecoveryBucketLive
      ? input.pointInTimeRecoveryBucketId
      : undefined;
  return toAttrs({
    ...input,
    imageUpdates: databaseImageUpdatesFromConfig(topology.config, input.service.id),
    backups,
    pointInTimeRecovery: topology.recovery,
    pointInTimeRecoveryBucketId,
    proxy: input.pickProxy(observedProxy),
    highAvailability: topology.clustered ? clusterOf(topology) : undefined,
    pooler:
      topology.poolerId !== undefined
        ? { serviceId: topology.poolerId, mode: topology.poolMode }
        : undefined,
    frontServiceId,
    pooled: topology.poolerId !== undefined,
    rootVars,
    frontVars,
  });
});

/**
 * Observe a Postgres from its last known attributes or its props. `lookup`
 * passes the ids it was given as a partial `output`, as a refresh would.
 */
const readPostgresAttributes = Effect.fn(function* ({
  id,
  fqn,
  olds,
  output,
  previous,
}: {
  id: string;
  fqn?: string;
  olds?: PostgresProps;
  output?: Partial<Postgres["Attributes"]>;
  previous?: Partial<Postgres["Attributes"]>;
}) {
  const target = yield* readDatabaseTarget({ id, olds, output });
  if (target === undefined) return undefined;
  const { projectId, environmentId, service: found, instance } = target;
  const volume = yield* findDatabaseVolume({
    environmentId,
    projectId,
    serviceId: found.id,
    volumeInstanceId: output?.volumeInstanceId,
  });
  const observedTopology = yield* readTopology(projectId, environmentId, found.id);
  const placement = yield* readServicePlacement({
    environmentId,
    projectId,
    serviceId: found.id,
    legacy: instance.region,
    config: observedTopology.config,
  });
  const wantProxy =
    olds === undefined || olds.public === true || ownedProxyId(olds, output) !== undefined;
  const attrs = yield* observeOutputs({
    service: found,
    projectId,
    environmentId,
    volume,
    instance,
    region: placement.region,
    pointInTimeRecoveryBucketId: output?.pointInTimeRecoveryBucketId,
    observedTopology,
    ...(wantProxy ? {} : { observedProxy: null }),
    prior: output,
    pickProxy: (proxy) =>
      proxy !== undefined &&
      (olds === undefined || olds.public === true || proxy.id === ownedProxyId(olds, output))
        ? proxy
        : undefined,
  });
  if (output !== undefined) return attrs;
  return yield* judgeFoundDatabase(attrs, fqn, previous);
});

const shouldDisablePooling = (pooling: unknown, oldsPooling: PostgresProps["pooling"]): boolean => {
  if (!isResolved(pooling)) return false;
  return pooling === false || (pooling === undefined && poolingShape(oldsPooling) !== undefined);
};

export const PostgresProvider = () =>
  Provider.succeed(Postgres, {
    stables: ["serviceId", "projectId", "environmentId", "volumeId"],
    nuke: { dependsOn: ["Railway.Project", "Railway.Environment", "Railway.Group"] },

    diff: Effect.fn(function* ({ id, news, olds, output }) {
      const newsPooling = news !== undefined && "pooling" in news ? news.pooling : undefined;
      const extraDeletes =
        output?.pooler !== undefined && shouldDisablePooling(newsPooling, olds?.pooling)
          ? [{ name: `PgBouncer ${output.pooler.serviceId}`, type: "Railway.Service" }]
          : [];
      const common = yield* diffDatabaseCommonProps({
        id,
        news,
        olds,
        output,
        redactedFields:
          output === undefined
            ? []
            : [
                output.connectionUri,
                output.directConnectionUri,
                output.publicConnectionUri,
                output.publicDirectConnectionUri,
              ],
        resolveCluster: (resolved) => ({
          desired: desiredClusterShape(resolved.highAvailability),
          disable: shouldDisableHighAvailability(resolved.highAvailability, olds?.highAvailability),
        }),
        checkRecovery: true,
        recoveryArchiveLabel: "WAL archive bucket",
        extraDeletes,
      });
      if (common === undefined || common.action === "replace") return common;
      if (news === undefined || output === undefined || !isResolved(news)) {
        return common.action === "update" ? common : undefined;
      }
      const migrationsDiff = yield* diffSqlMigrationsAndImports({ news, output });
      if (common.action !== "noop") return common;
      const wantPooling = poolingShape(news.pooling);
      if (wantPooling !== undefined) {
        if (output.pooler === undefined) return { action: "update" as const };
        if (wantPooling.mode !== undefined && output.pooler.mode !== wantPooling.mode) {
          return { action: "update" as const };
        }
      }
      return migrationsDiff;
    }),

    lookup: lookupDatabase(readPostgresAttributes),

    read: readPostgresAttributes,

    list: () =>
      listDatabase({
        isImage: isPostgresImage,
        toAttrs: ({ service, instance, volume, envConfig, projectId, environmentId }) => {
          const structure = topologyOf(envConfig, service.id);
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
            highAvailability: clusterOf(structure),
            pooler:
              structure.poolerId !== undefined
                ? { serviceId: structure.poolerId, mode: undefined }
                : undefined,
            frontServiceId: structure.poolerId ?? structure.entryId ?? service.id,
            pooled: structure.poolerId !== undefined,
            rootVars: {},
            frontVars: {},
            pointInTimeRecovery: false,
            pointInTimeRecoveryBucketId: undefined,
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
        engine: "Postgres",
        project: props.project,
        environment: props.environment,
        name: props.name,
        output,
        onProjectRequired: (message) => new PostgresProjectRequired({ message }),
      });
      const migrationsInput = migrationsInputOf(props);
      const runsSql = migrationsInput !== undefined || (props.importFiles?.length ?? 0) > 0;
      if (runsSql && props.public !== true) {
        return yield* new PostgresMigrationsNeedPublic({ resourceName: name });
      }

      const reconcile = { output, olds };
      const {
        service: current,
        instance: existingInstance,
        created,
        releasePreviousName,
      } = yield* reconcileDatabaseCreate({
        id,
        fqn,
        resourceType: "Railway.Postgres",
        projectId,
        environmentId,
        name,
        propsName: props.name,
        olds,
        output,
        onTemplateMismatch: (service) =>
          new PostgresTemplateMismatch({ serviceId: service.id, resourceName: service.name }),
        beforeExisting: (existing) =>
          props.volumeSizeMB === undefined
            ? Effect.void
            : Effect.gen(function* () {
                const existingConfig = yield* readOptionalEnvironmentConfig(environmentId);
                const existingVolumes = yield* dataNodeVolumes({
                  environmentId,
                  projectId,
                  serviceIds: [existing.id, ...topologyOf(existingConfig, existing.id).replicaIds],
                });
                yield* refuseDatabaseVolumeShrink({
                  serviceId: existing.id,
                  volumes: existingVolumes,
                  desiredMB: props.volumeSizeMB!,
                  onShrink: (info) => new PostgresVolumeSizeCannotShrink(info),
                });
              }),
        deployTemplate: () =>
          deployStandaloneDatabaseTemplate({
            resourceType: "Postgres",
            templateCode: POSTGRES_TEMPLATE,
            projectId,
            environmentId,
            name,
            region: props.region,
            requireTemplateLink: "any",
            onUnsupported: (detail) =>
              new PostgresTemplateUnsupported({ code: POSTGRES_TEMPLATE, detail }),
            awaitWorkflow: (workflowId) =>
              awaitWorkflow(workflowId, "deploying Railway's postgres template"),
          }),
        onNotCreated: () => new PostgresNotCreated({ resourceName: name, projectId }),
      });
      const serviceId = current.id;
      let instance = created
        ? (yield* waitForFirstBoot(environmentId, serviceId)).instance
        : (existingInstance ?? (yield* waitForDatabaseInstance(environmentId, serviceId)));

      let volume = yield* waitForDatabaseVolume({
        environmentId,
        projectId,
        serviceId,
        times: 18,
        interval: "5 seconds",
        onNotCreated: () => new PostgresVolumeNotCreated({ serviceId }),
      });
      yield* claimDatabaseVolume(environmentId, volume, fqn, reconcile);
      const moved = yield* syncDatabaseVolumeMove({
        resource: "Railway.Postgres",
        projectId,
        environmentId,
        serviceId,
        region: props.region,
        legacy: instance?.region,
        volume,
        onMoveFailed: (failure) => new PostgresRegionMoveFailed(failure),
      });
      volume = moved.volume;
      instance = moved.instance ?? instance;
      const pinnedRegion =
        props.region !== undefined && !moved.patched && !moved.moved ? moved.region : undefined;

      // HA, PITR, pooling, backups and disk size
      const placed: Placed = {
        resourceName: name,
        projectId,
        environmentId,
        serviceId,
        groupName: yield* clusterGroupName(id),
      };
      const observe = (knownConfig?: EnvironmentConfig) =>
        readTopology(projectId, environmentId, serviceId, knownConfig);
      const desiredCluster = desiredClusterShape(props.highAvailability);
      const wantDisableRecovery = shouldDisableRecovery(
        props.pointInTimeRecovery,
        olds?.pointInTimeRecovery,
      );
      let pointInTimeRecoveryBucketId =
        !created || wantDisableRecovery ? output?.pointInTimeRecoveryBucketId : undefined;
      let serviceMutated = moved.patched && !moved.moved;
      let topology: Topology = yield* observe(moved.config);
      if (
        desiredCluster === undefined &&
        topology.clustered &&
        shouldDisableHighAvailability(props.highAvailability, olds?.highAvailability) &&
        topology.recovery &&
        wantDisableRecovery
      ) {
        const disabledTopology = yield* disableRecovery(
          placed,
          topology,
          pointInTimeRecoveryBucketId,
          fqn,
        );
        pointInTimeRecoveryBucketId = undefined;
        serviceMutated = true;
        topology = disabledTopology ?? (yield* observe());
      }
      if (desiredCluster !== undefined && !topology.clustered) {
        yield* enableCluster(placed, desiredCluster, volume, fqn);
        serviceMutated = true;
        topology = yield* observe();
      } else if (
        desiredCluster === undefined &&
        topology.clustered &&
        shouldDisableHighAvailability(props.highAvailability, olds?.highAvailability)
      ) {
        yield* disableCluster(placed, topology, fqn);
        serviceMutated = true;
        topology = yield* observe();
      } else if (
        desiredCluster === undefined &&
        !topology.clustered &&
        shouldDisableHighAvailability(props.highAvailability, olds?.highAvailability) &&
        output?.highAvailability !== undefined
      ) {
        const livePoolerGroupId =
          topology.poolerId !== undefined &&
          topology.poolerGroupId !== undefined &&
          topology.config?.groups?.[topology.poolerGroupId] != null &&
          topology.config.groups[topology.poolerGroupId]?.isDeleted !== true
            ? topology.poolerGroupId
            : undefined;
        yield* cleanupRecordedHighAvailability({
          resourceType: "Postgres",
          fqn,
          projectId,
          environmentId,
          recorded: output.highAvailability,
          config: topology.config,
          groupName: placed.groupName,
          excludeGroupId: livePoolerGroupId,
          volumeLabel: () => `volume of a reverted ${name} member`,
        });
        serviceMutated = true;
        topology = yield* observe();
      } else if (desiredCluster !== undefined) {
        for (const [field, observed, desired] of [
          ["replicas", topology.replicaIds.length, desiredCluster.replicas],
          ["coordinators", topology.coordinatorIds.length, desiredCluster.coordinators],
        ] as const) {
          if (desired !== undefined && desired !== observed) {
            return yield* new PostgresHighAvailabilityReplicasImmutable({
              serviceId,
              field,
              observed,
              desired,
            });
          }
        }
        if (desiredCluster.proxies !== undefined) {
          if (topology.entryId === undefined) {
            return yield* new PostgresHighAvailabilityNotEligible({
              serviceId,
              reason: "proxies",
              detail: "the cluster has no HAProxy service to scale",
            });
          }
          if (topology.proxies !== desiredCluster.proxies) {
            yield* scaleClusterProxies({
              engine: "Postgres",
              environmentId,
              serviceId,
              proxyServiceId: topology.entryId,
              proxies: desiredCluster.proxies,
              proxyRegions:
                topology.config !== undefined
                  ? (topology.config.services?.[topology.entryId]?.deploy?.multiRegionConfig ?? {})
                  : undefined,
              step: "scaling HAProxy",
              commitMessage: `Alchemy: scaling HAProxy ${name}`,
              applied: readOptionalEnvironmentConfig(environmentId).pipe(
                Effect.map(
                  (config) => topologyOf(config, serviceId).proxies === desiredCluster.proxies,
                ),
              ),
              awaitWorkflow,
              onNoRegion: () =>
                new PostgresHighAvailabilityNotEligible({
                  serviceId,
                  reason: "proxies",
                  detail: "the HAProxy service has no region to scale",
                }),
              onForeignStaged: () => new PostgresStagedChangesPending({ environmentId, serviceId }),
              onTimeout: () =>
                new PostgresWorkflowFailed({
                  workflow: "scaling HAProxy",
                  error:
                    "Railway committed the change, but the environment does not show it applied",
                }),
            });
            serviceMutated = true;
            topology = yield* observe();
          }
        }
        // A retry after a failed conversion finds the cluster committed, and its
        // members may still be deploying.
        if (output?.highAvailability === undefined) {
          const unready = yield* waitForCluster({
            environmentId,
            rootId: serviceId,
            rootDeploymentBefore: undefined,
            memberIds: topology.clusterIds,
          });
          if (unready.length > 0) {
            return yield* new PostgresHighAvailabilityConversionFailed({
              serviceId,
              direction: "convert",
              reason: `these members did not deploy: ${unready.map((row) => `${row.id} (${row.status})`).join(", ")}`,
            });
          }
        }
      }
      let claimedRecoveryBucketId: string | undefined;
      let claimedRecoveryGroupIds: ReadonlyArray<string> = [];
      if (props.pointInTimeRecovery === true && !topology.recovery) {
        const enabled = yield* enableRecovery(placed, topology, fqn, reconcile);
        pointInTimeRecoveryBucketId = enabled.bucketId;
        claimedRecoveryBucketId = enabled.claimedBucketId;
        claimedRecoveryGroupIds = enabled.claimedGroupIds;
        serviceMutated = true;
        topology = enabled.topology;
      } else if (topology.recovery && wantDisableRecovery) {
        const disabledTopology = yield* disableRecovery(
          placed,
          topology,
          pointInTimeRecoveryBucketId,
          fqn,
        );
        pointInTimeRecoveryBucketId = undefined;
        serviceMutated = true;
        topology = disabledTopology ?? (yield* observe());
      } else if (
        wantDisableRecovery &&
        !topology.recovery &&
        pointInTimeRecoveryBucketId !== undefined
      ) {
        yield* deleteRecoveryBucket({
          projectId,
          environmentId,
          bucketId: pointInTimeRecoveryBucketId,
          commitMessage: "Alchemy: delete the Postgres point-in-time recovery bucket",
          force: false,
        });
        pointInTimeRecoveryBucketId = undefined;
      } else if (topology.recovery && pointInTimeRecoveryBucketId === undefined) {
        pointInTimeRecoveryBucketId = yield* resolveRecoveryBucketId({
          projectId,
          environmentId,
          config: topology.config,
          candidateUnrenderedVars: topology.recoveryUnrenderedVars,
          renderedVars: readDatabaseVariables(projectId, environmentId, serviceId),
          archivePrefix: "WAL",
        });
      }
      if (
        topology.recovery &&
        pointInTimeRecoveryBucketId !== undefined &&
        claimedRecoveryBucketId !== pointInTimeRecoveryBucketId
      ) {
        yield* claimRecoveryBucket({
          projectId,
          environmentId,
          bucketId: pointInTimeRecoveryBucketId,
          reconcile,
          fqn,
        });
      }
      const pooling = poolingShape(props.pooling);
      if (pooling !== undefined && topology.poolerId === undefined) {
        yield* enablePooling(placed, pooling.mode, fqn, reconcile);
        serviceMutated = true;
        topology = yield* observe();
      } else if (
        pooling === undefined &&
        topology.poolerId !== undefined &&
        shouldDisablePooling(props.pooling, olds?.pooling)
      ) {
        topology = yield* disablePooling(placed, topology, fqn);
        serviceMutated = true;
      } else if (
        pooling !== undefined &&
        topology.poolerId !== undefined &&
        output?.pooler === undefined
      ) {
        // A retry after a failed pooling enable finds PgBouncer committed, and
        // its first deployment may still be running.
        yield* waitForFirstBoot(placed.environmentId, topology.poolerId);
      }
      if (
        pooling?.mode !== undefined &&
        topology.poolerId !== undefined &&
        topology.poolMode !== pooling.mode
      ) {
        yield* setPoolMode(placed, topology.poolerId, pooling.mode);
        serviceMutated = true;
        topology = yield* observe();
      }
      const claimedGroupSet = new Set(claimedRecoveryGroupIds);
      const clusterGroupIds = [
        ...new Set([
          ...topology.groupIds(placed.groupName),
          ...(topology.entryGroupId !== undefined ? [topology.entryGroupId] : []),
          ...(topology.poolerGroupId !== undefined ? [topology.poolerGroupId] : []),
        ]),
      ].filter((id) => !claimedGroupSet.has(id));
      if (topology.memberIds.length > 0 || clusterGroupIds.length > 0) {
        yield* ownership.claimCluster(
          { environmentId, fqn },
          {
            members: clusterMemberTargets(environmentId, projectId, topology.memberIds),
            groupIds: clusterGroupIds,
          },
          reconcile,
        );
      }
      const backups = props.backups ?? (olds?.backups !== undefined ? [] : undefined);
      const dataVolumes =
        backups !== undefined || props.volumeSizeMB !== undefined
          ? topology.replicaIds.length === 0
            ? [volume]
            : yield* dataNodeVolumes({
                environmentId,
                projectId,
                serviceIds: [serviceId, ...topology.replicaIds],
              })
          : [];
      if (backups !== undefined) {
        yield* syncDatabaseBackups(
          dataVolumes.map((row) => row.id),
          backups,
        );
      }
      if (props.volumeSizeMB !== undefined) {
        const volumeGrew = yield* syncDatabaseVolumeSize({
          engine: "Postgres",
          environmentId,
          serviceId,
          volumes: dataVolumes,
          desiredMB: props.volumeSizeMB,
          step: "growing the volume",
          commitMessage: `Alchemy: growing the volume ${name}`,
          waitTimes: 12,
          awaitWorkflow,
          onShrink: (info) => new PostgresVolumeSizeCannotShrink(info),
          onForeignStaged: () => new PostgresStagedChangesPending({ environmentId, serviceId }),
          onPending: () =>
            new PostgresWorkflowFailed({
              workflow: "growing the volume",
              error: "Railway committed the change, but the environment does not show it applied",
            }),
        });
        if (volumeGrew) {
          serviceMutated = true;
          if (volume.id.length > 0) {
            volume = (yield* getVolumeByInstanceId(volume.id)) ?? volume;
          }
        }
      }

      // Password rotation
      const passwordRotated = yield* rotateDatabasePassword({
        databaseType: "postgres",
        projectId,
        environmentId,
        serviceId,
        frontServiceId: frontServiceOf(topology, serviceId),
        passwordRotation: props.passwordRotation,
        previousPasswordRotation: olds?.passwordRotation,
        hasOlds: !created && olds !== undefined,
        recordedConnectionUri: output?.connectionUri,
        extractLivePassword: (vars) => vars.PGPASSWORD ?? vars.POSTGRES_PASSWORD,
        onDeployFailed: ({ serviceId: failedId, status, deploymentId, reason }) =>
          new PostgresDeployFailed({
            serviceId: failedId,
            status: status ?? "pending",
            deploymentId,
            reason,
          }),
      });
      if (passwordRotated) serviceMutated = true;

      // Public, on the service clients connect through
      const front = frontServiceOf(topology, serviceId);
      const settledProxy = yield* syncDatabasePublicProxy({
        environmentId,
        serviceId: front,
        applicationPort: POSTGRES_PORT,
        wantPublic: props.public === true,
        ownedId: ownedProxyId(olds, output),
        priorServiceId: output?.frontServiceId ?? output?.serviceId,
      });

      const nextConfig = yield* syncDatabaseImageUpdates({
        projectId,
        environmentId,
        serviceId,
        desired: desiredImageUpdates,
        knownConfig: topology.config,
      });
      if (nextConfig !== topology.config) {
        topology = { ...topology, config: nextConfig };
      }

      // Outputs
      const latestInstance =
        serviceMutated || instance === undefined
          ? ((yield* getDatabaseInstance(environmentId, serviceId)) ?? instance)
          : instance;
      const resolvedRegion =
        pinnedRegion ??
        (yield* readServicePlacement({
          environmentId,
          projectId,
          serviceId,
          legacy: latestInstance?.region,
          config: topology.config,
        })).region;
      const previousSql = current.id === output?.serviceId ? output : undefined;
      const attrs = yield* observeOutputs({
        service: current,
        projectId,
        environmentId,
        volume,
        instance: latestInstance,
        region: resolvedRegion,
        pointInTimeRecoveryBucketId,
        observedTopology: topology,
        observedProxy: settledProxy ?? null,
        prior: previousSql,
        pickProxy: () => settledProxy,
      });
      if (
        attrs.pointInTimeRecoveryBucketId !== undefined &&
        attrs.pointInTimeRecoveryBucketId !== pointInTimeRecoveryBucketId
      ) {
        yield* claimRecoveryBucket({
          projectId,
          environmentId,
          bucketId: attrs.pointInTimeRecoveryBucketId,
          reconcile,
          fqn,
        });
      }
      const sql = yield* applySqlMigrationsAndImports({
        engine: "postgres",
        migrationsInput,
        importFiles: props.importFiles,
        connectionUri: attrs.publicDirectConnectionUri,
        output: previousSql,
        onMissingUri: () => new PostgresPublicDirectUriMissing({ serviceId: attrs.serviceId }),
      });
      yield* releasePreviousName;
      return { ...attrs, ...sql };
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
      const volumeId = output.volumeId.length > 0 ? output.volumeId : (volume?.volumeId ?? "");
      const volumeInstanceId =
        output.volumeInstanceId.length > 0 ? output.volumeInstanceId : (volume?.id ?? "");
      const recordedMemberIds = [
        ...(output.highAvailability === undefined
          ? []
          : [
              output.highAvailability.proxyServiceId,
              ...output.highAvailability.replicaServiceIds,
              ...output.highAvailability.coordinatorServiceIds,
            ]),
        ...(output.pooler?.serviceId !== undefined ? [output.pooler.serviceId] : []),
      ];
      yield* deleteDatabaseLifecycle({
        id,
        fqn,
        force,
        resourceType: "Postgres",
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
        recordedRecoveryBucketId: output.pointInTimeRecoveryBucketId,
        recoveryArchiveVars: ["WAL_ARCHIVE_BUCKET", "WAL_ARCHIVE_KEY"],
        memberVolumeLabel: () => `volume of a ${output.name} member`,
        inspectCluster: (clusterGroup) =>
          Effect.gen(function* () {
            const liveConfig = yield* readOptionalEnvironmentConfig(environmentId);
            const structure = topologyOf(liveConfig, serviceId);
            let recoveryBucketId = output.pointInTimeRecoveryBucketId;
            if (
              recoveryBucketId === undefined &&
              projectId.length > 0 &&
              liveBucketIds(liveConfig).length > 0
            ) {
              const rootVars = yield* listVariableMap(projectId, environmentId, serviceId);
              const sidecarVars = yield* readRecoverySidecarVars(
                projectId,
                environmentId,
                liveConfig,
                structure.memberIds,
              );
              const candidateVars = [rootVars, ...sidecarVars];
              if (
                structure.recovery ||
                candidateVars.some((vars) => vars[RECOVERY_VARIABLE] != null)
              ) {
                recoveryBucketId = yield* resolveRecoveryBucketId({
                  projectId,
                  environmentId,
                  config: liveConfig,
                  candidateUnrenderedVars: candidateVars,
                  renderedVars: readDatabaseVariables(projectId, environmentId, serviceId),
                  archivePrefix: "WAL",
                });
              }
            }
            return {
              memberIds: structure.memberIds,
              mountedVolumeIds: structure.volumeIds,
              groupIds: [
                ...(clusterGroup !== undefined ? structure.groupIds(clusterGroup) : []),
                ...(structure.entryGroupId !== undefined ? [structure.entryGroupId] : []),
                ...(structure.poolerGroupId !== undefined ? [structure.poolerGroupId] : []),
              ],
              recoveryBucketId,
            };
          }),
      });
    }),
  });

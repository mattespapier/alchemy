import {
  migrationAttributesOf,
  migrationsInputOf,
  type MigrationAttributes,
  type MigrationsInput,
} from "@alchemy.run/sql/Migrations";
import { Query } from "@distilled.cloud/core/query";
import { Railway, type EnvironmentConfig } from "@distilled.cloud/railway";
import { isResolved } from "alchemy/Diff";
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
  mergeStagedChanges,
  observeCluster,
  scaleClusterProxies,
  settleDatabaseCondition,
  stageAndCommitDatabaseChange,
  syncDatabaseVolumeSize,
  waitForCluster,
  withClusterMemberNames,
  waitForWorkflow,
} from "./internal/databaseCluster.ts";
import {
  clusterMemberTargets,
  deleteDatabaseGroups,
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
  recoveryGroupIds,
  resolveRecoveryBucketId,
  unusedRecoveryGroupIds,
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

export const MYSQL_PORT = 3306;
export const MYSQL_URL_SECRET = "MYSQL_URL";
export const MYSQL_PUBLIC_URL_SECRET = "MYSQL_PUBLIC_URL";

/** Railway's MySQL template, the one `railway add --database mysql` deploys. */
const MYSQL_TEMPLATE_CODE = "mysql";
const MYSQL_CLUSTER_TEMPLATE_CODE = "mysql-ha";
const MYSQL_RECOVERY_TEMPLATE_CODE = "mysql-pitr";
/** The variable Railway's `mysql-pitr` template adds, by which the CLI tells PITR is on. */
const RECOVERY_GATE_VARIABLE = "BINLOG_ARCHIVE_BUCKET";

/** A volume backup schedule, as Railway's dashboard names it. */
export type MySQLBackupSchedule = "daily" | "weekly" | "monthly";

/**
 * Size of Railway's MySQL high-availability cluster: Group Replication data
 * nodes beside the primary, and the HAProxy instances clients connect through.
 */
export interface MySQLHighAvailabilityOptions {
  /**
   * Replica data nodes beside the primary. Fixed once converted: a change fails
   * with {@link MySQLHighAvailabilityReplicasImmutable}.
   *
   * @default 2
   */
  readonly replicas?: 2 | 4 | 6 | 8;
  /**
   * HAProxy instances clients connect through. A change applies in place.
   *
   * @default 2
   */
  readonly proxies?: 1 | 2;
}

/**
 * Environment identity MySQL is deployed into. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`,
 * or an `{ environmentId }` stub.
 */
export type MySQLEnvironment = { readonly environmentId: string };

export interface MySQLProps {
  /**
   * Parent Railway Project: a `Railway.Project`, an Effect that produces one, or
   * a `{ projectId, environmentId }` ref for a project Alchemy does not manage.
   * Changing it replaces MySQL.
   */
  project: Ref<Project | ProjectRef>;
  /**
   * Environment to deploy into. Accepts a `Railway.Project` (primary
   * environment), a `Railway.Environment`, or `{ environmentId }`.
   * Defaults to the project's primary environment, or the supplied
   * `ProjectRef.environmentId`. Changing it replaces MySQL and deletes the old
   * instance with its data.
   *
   * @default the project's primary environment, or the supplied `ProjectRef.environmentId`
   */
  environment?: Ref<MySQLEnvironment>;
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
   * which causes downtime, and keeps the data. Take a backup first.
   *
   * @default Railway's default region
   */
  region?: string;
  /**
   * Rotation trigger. Changing it regenerates the password through Railway's
   * Regenerate, which redeploys the database and the services that reference
   * it. On an HA cluster Railway rotates every member. On create and on
   * adoption the value is only recorded. Services holding a copied connection
   * string keep the old password until they redeploy.
   *
   * @default no rotation
   */
  passwordRotation?: string | number;
  /**
   * Expose MySQL on a public TCP proxy (`*.proxy.rlwy.net`) for
   * laptop access and deploy-time migrations. In-service connections
   * always use the private hostname in `connectionUri`. On an HA cluster the
   * proxy sits on the HAProxy entry service.
   *
   * When unset the database is private, and a proxy MySQL made is deleted.
   * A separate `Railway.TcpProxy` on the port is left alone.
   *
   * @default false
   */
  public?: boolean;
  /**
   * Runs the database as Railway's MySQL HA cluster: Group Replication data
   * nodes behind HAProxy. Railway offers 2, 4, 6 or 8 `replicas` beside the
   * primary and 1 or 2 HAProxy `proxies`. There is no read endpoint over the
   * secondaries.
   *
   * Converting keeps the data and the service. Railway pins a cluster to its
   * image's exact major.minor version and the template ships `mysql:8`, so
   * Alchemy first retags the image to the minor the database runs, as read from
   * mysqld's start log; that redeploy is one moment of downtime. When the
   * version cannot be read it fails with `Railway.MySQLHighAvailabilityNotEligible`
   * (reason `image`) before changing anything. Members are named after the
   * service (`<name>-2`, … and `<name>-ha`). On a cluster, `proxies` changes in
   * place, `replicas` cannot change (`Railway.MySQLHighAvailabilityReplicasImmutable`),
   * and `highAvailability: false` reverts it to a standalone database.
   *
   * @default unset: Railway's setting is left as it is, unless the last deploy set it
   */
  highAvailability?: boolean | MySQLHighAvailabilityOptions;
  /**
   * Volume backup schedules Railway runs on every data node. `[]` clears them.
   * Railway picks the times and the retention.
   *
   * @default unset: Railway's schedules are left as they are, unless the last deploy set them
   */
  backups?: ReadonlyArray<MySQLBackupSchedule>;
  /**
   * Volume size in MB on every data node. Railway can only grow a volume, so a
   * smaller size fails with `Railway.MySQLVolumeSizeCannotShrink` before any
   * write.
   *
   * @default Railway's plan default
   */
  volumeSizeMB?: number;
  /**
   * Point-in-time recovery: Railway archives the binlog to a bucket, so the
   * database can be restored to any moment in the last 7 days. Turning it on
   * moves the service onto Railway's `mysql-ha/mysql` image at the same
   * version. Railway needs that version as major.minor and the template ships
   * `mysql:8`, so Alchemy first retags the image to the minor the database runs,
   * as for `highAvailability`; that retag and the move are the moments of
   * downtime. When the version cannot be read it fails with
   * `Railway.MySQLPointInTimeRecoveryNotEligible` before changing anything.
   * Turning it off deletes the archive bucket. Restores are not a prop: they
   * fork a new service.
   *
   * @default unset: Railway's setting is left as it is, unless the last deploy set it
   */
  pointInTimeRecovery?: boolean;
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
   * Applied on deploy over `publicConnectionUri`, so it needs `public: true`.
   * Without it the deploy fails with `Railway.MySQLMigrationsNeedPublic`
   * before changing anything. Railway's MySQL template serves a self-signed
   * certificate over its public TCP proxy, so the connection uses TLS
   * (`ssl: { rejectUnauthorized: false }`) without verifying the certificate.
   *
   * MySQL commits every DDL statement as it runs, so a file is not applied as
   * a unit. A file that fails stops at the failing statement: what MySQL
   * committed before it stays, including every earlier DDL statement, and
   * the file is not recorded. The deploy fails, and the next deploy runs the
   * file again from its first statement, so fix it to run over what stayed.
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
   * Applied over `publicConnectionUri` with TLS (`ssl: { rejectUnauthorized: false }`
   * over Railway's public proxy) like `migrations`, so it needs `public: true`.
   * A file that fails stops at the failing statement: what ran before it stays,
   * the file is not recorded, and the deploy fails.
   */
  importFiles?: string[];
}

/** The HA cluster around a MySQL service, as Railway's environment config shows it. */
export interface MySQLCluster {
  /** The Railway group the template put the cluster in, if any. */
  readonly groupId: string | undefined;
  /** The HAProxy entry service clients connect through. */
  readonly proxyServiceId: string;
  /** HAProxy instances of the entry service. */
  readonly proxies: number;
  /** The replica data-node services, sorted by id. */
  readonly replicaServiceIds: ReadonlyArray<string>;
  /** The volumes of the HAProxy and replica services. */
  readonly volumeIds: ReadonlyArray<string>;
}

export type MySQL = Resource<
  "Railway.MySQL",
  MySQLProps,
  {
    /** Railway service id for the MySQL container, the cluster's primary on HA. */
    serviceId: string;
    /** Physical service name. Private hostname defaults to `{name}.railway.internal`. */
    name: string;
    /** Parent Railway project id. */
    projectId: string;
    /** Environment the instance is deployed in. */
    environmentId: string;
    /** Observed `source.image`, which Railway's templates set. */
    image: string | undefined;
    /**
     * Observed image update policy (`source.autoUpdates`), schedule sorted
     * by day and hour. `undefined` when Railway has none or when the
     * environment config could not be read.
     */
    imageUpdates: ObservedImageUpdates | undefined;
    /** Observed region, if Railway reported one. */
    region: string | undefined;
    /** Volume id holding `/var/lib/mysql`. */
    volumeId: string;
    /** Volume instance id in the target environment. */
    volumeInstanceId: string;
    /** Observed volume size in MiB, when a volume is attached. */
    volumeSizeMB: number | undefined;
    /** Observed volume backup schedules on the primary data volume. */
    backups: ReadonlyArray<MySQLBackupSchedule> | undefined;
    /** Whether point-in-time recovery is enabled on Railway. */
    pointInTimeRecovery: boolean;
    /** The bucket Railway's point-in-time recovery template created, which Alchemy deletes with it. */
    pointInTimeRecoveryBucketId: string | undefined;
    /** The high-availability cluster, when the database runs as one. */
    highAvailability: MySQLCluster | undefined;
    /** The service holding the connection variables: HAProxy on HA, otherwise the database. */
    frontServiceId: string;
    /** TCP proxy id, when `public` is enabled. */
    tcpProxyId: string | undefined;
    /** Public proxy hostname (`*.proxy.rlwy.net`). */
    tcpProxyDomain: string | undefined;
    /** Public proxy port. Pair with `tcpProxyDomain`. */
    tcpProxyPort: number | undefined;
    /** Superuser name, `MYSQLUSER`. */
    user: string;
    /** Database name, `MYSQLDATABASE`. */
    database: string;
    /**
     * Private MySQL URI, `MYSQL_URL` of the front service, password included.
     * Prefer {@link ConnectMySQL} from a {@link Service}.
     */
    connectionUri: Redacted.Redacted<string>;
    /** Public TCP-proxy URI, password included. Empty unless `public` is true. */
    publicConnectionUri: Redacted.Redacted<string>;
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
  MySQLLookup
>;

/**
 * Props for {@link MySQL.lookup}: find a MySQL service this stack
 * doesn't manage by its project, environment and id.
 */
export interface MySQLLookup {
  /** Railway project id. */
  projectId: string;
  /** Railway environment id. */
  environmentId: string;
  /** Railway service id of the MySQL container. */
  serviceId: string;
}

const MySQLResource = Resource<MySQL>("Railway.MySQL");

/**
 * A Railway.MySQL is Railway's own MySQL template, deployed as shipped: the
 * same deploy `railway add --database mysql` makes. Railway owns the image,
 * the start command, the credentials and the variables, so its dashboard and
 * CLI flows (backups, point-in-time recovery, high availability) keep working
 * on it. Alchemy adds the name, the region, a public TCP proxy, and the
 * `highAvailability`, `pointInTimeRecovery`, `backups` and `volumeSizeMB`
 * settings, each through Railway's own
 * flow.
 *
 * Private hostname defaults to `{name}.railway.internal`. From a
 * {@link Service}, yield {@link ConnectMySQL}. From a laptop, use
 * `publicConnectionUri`.
 * See Railway's [MySQL guide](https://docs.railway.com/databases/mysql).
 *
 * ### Create MySQL
 * Pass a Project. Railway's template generates the password and the volume.
 * The database is private unless `public: true`.
 *
 * **Example:** Generated name
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const db = yield* Railway.MySQL("Db", { project: site });
 * ```
 *
 * :::caution[Changing `project` or `environment` replaces MySQL]
 * A new service and volume are created and the old ones are deleted. Data is
 * not copied.
 * :::
 *
 * ### Connect from a Service
 * Yield `ConnectMySQL` inside init. Provide
 * {@link ConnectMySQLHttp}. Pass `conn.connectionString` to
 * `Drizzle.MySQL` or `SQL.MySQL`. The binding packs the private
 * URI (`{name}.railway.internal` by default).
 *
 * **Example:** Bind and query
 * ```typescript
 * import * as Drizzle from "@alchemy.run/drizzle/MySQL";
 * import * as Railway from "@alchemy.run/railway";
 * import * as Effect from "effect/Effect";
 * import * as HttpServerResponse from "effect/http/HttpServerResponse";
 *
 * export const Site = Railway.Project("Site");
 * export const Db = Railway.MySQL("Db", { project: Site });
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url, build: { install: ["mysql2"] } },
 *   Effect.gen(function* () {
 *     const conn = yield* Railway.ConnectMySQL(Db);
 *     const db = yield* Drizzle.MySQL(conn.connectionString);
 *     return {
 *       fetch: Effect.gen(function* () {
 *         const rows = yield* db.execute("select 1 as ok", "objects");
 *         return yield* HttpServerResponse.json({ rows });
 *       }),
 *     };
 *   }).pipe(Effect.provide(Railway.ConnectMySQLHttp)),
 * ) {}
 * ```
 *
 * ### Public TCP
 * `public: true` creates a TCP proxy on 3306.
 * `publicConnectionUri` is `{domain}:{proxyPort}` for laptop access
 * and deploy-time migrations.
 *
 * **Example:** Public TCP proxy
 * ```typescript
 * const db = yield* Railway.MySQL("Db", {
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
 *   env: { MYSQL_URL: db.connectionUri },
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
 * ### Migrations
 * Pass a directory, `{ dir, table? }`, or a `Drizzle.Schema` resource, with
 * `public: true`. Alchemy applies pending files on deploy over
 * `publicConnectionUri`.
 *
 * **Example:** Directory
 * ```typescript
 * const db = yield* Railway.MySQL("Db", {
 *   project: site,
 *   public: true,
 *   migrations: "./migrations",
 * });
 * ```
 *
 * **Example:** Drizzle.Schema
 * ```typescript
 * const schema = yield* Drizzle.Schema("app-schema", {
 *   dialect: "mysql",
 *   schema: "./src/schema.ts",
 *   out: "./migrations",
 * });
 *
 * const db = yield* Railway.MySQL("Db", {
 *   project: site,
 *   public: true,
 *   migrations: schema,
 * });
 * ```
 *
 * MySQL commits every DDL statement as it runs. A file that fails stops at the
 * failing statement and is not recorded, and what MySQL committed before that
 * statement stays, including every earlier DDL statement.
 *
 * `importFiles` lists further `.sql` files, such as seed data, applied after
 * migrations and again whenever a file's contents change.
 *
 * ### Region
 * `region` places the service and its volume. Changing it moves the database
 * in place. If Railway does not finish the move, the deploy fails with
 * `MySQLRegionMoveFailed` and the database is not recreated.
 *
 * **Example:** Pin a region
 * ```typescript
 * const db = yield* Railway.MySQL("Db", {
 *   project: site,
 *   region: "europe-west4-drams3a",
 * });
 * ```
 *
 * :::caution[A region move restarts MySQL]
 * The database is down while Railway copies the volume. Take a
 * `Railway.VolumeBackup` of `volumeId` first.
 * :::
 *
 * ### Backups, volume size and point-in-time recovery
 * `backups` sets Railway's volume backup schedules, `volumeSizeMB` grows the
 * volume, and `pointInTimeRecovery` archives the binlog so the database can be
 * restored to any moment in the last 7 days. A setting left unset is left as
 * Railway has it; one the last deploy set and this deploy drops is undone. A
 * volume cannot shrink. `Railway.VolumeBackup` stays the way to take a one-off
 * backup.
 *
 * **Example:** Daily backups, a bigger volume and point-in-time recovery
 * ```typescript
 * const db = yield* Railway.MySQL("Db", {
 *   project: site,
 *   backups: ["daily", "weekly"],
 *   volumeSizeMB: 100_000,
 *   pointInTimeRecovery: true,
 * });
 * ```
 *
 * :::caution[Turning point-in-time recovery on redeploys MySQL]
 * Railway moves the service onto its `mysql-ha/mysql` image at the same
 * version. That redeploy drops connections once.
 * :::
 *
 * ### High availability
 * `highAvailability: true` or `highAvailability: { replicas?, proxies? }`
 * converts a standalone MySQL to Railway's HA cluster in place through the
 * `mysql-ha` template, taking an `alchemy-before-ha` backup first when Railway
 * allows it. Railway pins a cluster to an exact `major.minor` image tag; when
 * the standalone service runs a bare major tag such as `mysql:8`, Alchemy reads
 * the running minor version from `mysqld`'s startup log and retags the image
 * before staging the cluster (failing with `Railway.MySQLHighAvailabilityNotEligible`
 * if no `major.minor` version can be determined).
 *
 * `connectionUri` and the TCP proxy move onto the cluster's HAProxy entry
 * service. `highAvailability.proxies` changes in place.
 * `highAvailability.replicas` cannot change once the cluster exists, because
 * Railway has no mutation that scales a cluster. `highAvailability: false`
 * reverts to a standalone database: the primary keeps its data and the cluster
 * image, and Alchemy deletes the replica and HAProxy services and their volumes
 * by id, since replicas only copy the primary and kept ones would go on
 * billing. Railway refuses a revert while the primary is not the cluster's
 * leader.
 *
 * **Example:** A three-node HA cluster
 * ```typescript
 * const db = yield* Railway.MySQL("Db", {
 *   project: site,
 *   highAvailability: { replicas: 2, proxies: 2 },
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
 * const db = yield* Railway.MySQL("Db", {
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
 * Change `passwordRotation` to any new value to have Railway generate a new
 * root password and redeploy the services that reference it.
 *
 * **Example:** Rotate
 * ```typescript
 * const db = yield* Railway.MySQL("Db", {
 *   project: site,
 *   passwordRotation: 2, // was 1
 * });
 * ```
 *
 * ### Protecting the data
 * Moving a MySQL to another project or environment replaces it, and the old
 * one is deleted with its data. `RemovalPolicy.protect()` (from
 * `alchemy/RemovalPolicy`) fails any plan that would replace or delete it.
 * `RemovalPolicy.retain()` keeps the database on Railway when the stack stops
 * managing it.
 *
 * **Example:** Protect it in production
 * ```typescript
 * const db = yield* Railway.MySQL("Db", { project: site }).pipe(
 *   RemovalPolicy.protect(stack.stage === "prod"),
 * );
 * ```
 *
 * **Example:** Keep it when it leaves the stack
 * ```typescript
 * const db = yield* Railway.MySQL("Db", { project: site }).pipe(
 *   RemovalPolicy.retain(),
 * );
 * ```
 *
 * ### Migrating from an earlier alchemy Railway.MySQL <!-- api-prose -->
 * A database created by an earlier version of alchemy's Railway.MySQL ran a
 * plain image instead of Railway's MySQL template. `reconcile` refuses
 * raw-image services with `Railway.MySQLTemplateMismatch` before making any
 * cloud write, leaving data and existing proxies untouched, while `read` and
 * `lookup` keep working.
 *
 * **Recommended path (before upgrading):** Add `RemovalPolicy.retain()` to
 * the existing database and run `alchemy deploy` while still on the prior
 * release. Then upgrade, remove the old declaration (referencing it via
 * `Railway.MySQL.lookup({ projectId, environmentId, serviceId })` if
 * services still need its URI during cutover), deploy a new managed
 * `Railway.MySQL` under a new logical id, copy the data with `mysqldump`
 * and `mysql`, switch your bindings to the new database, and delete the old
 * service in Railway.
 *
 * **If you already upgraded first:** Add `RemovalPolicy.retain()` to the
 * existing database and run `alchemy deploy`. Alchemy persists the retain
 * policy before `reconcile` fails with `Railway.MySQLTemplateMismatch` and
 * makes no cloud writes. On the next deploy, remove the old declaration
 * (referencing it with `Railway.MySQL.lookup({ projectId, environmentId, serviceId })`
 * during cutover if needed) so Alchemy drops it from state without deleting
 * the database, then deploy the new `Railway.MySQL` under a new logical id,
 * copy data with `mysqldump` and `mysql`, switch bindings, and delete the
 * old service in Railway.
 *
 * ### Module-scope declarations
 * Resource-valued props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope MySQL
 * ```typescript
 * // src/db.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Db = Railway.MySQL("Db", { project: Site });
 * ```
 *
 * ### Destroying needs project Admin <!-- api-prose -->
 * Only a project Admin can delete a Railway service. A "Can edit" member can
 * deploy and update this MySQL, but destroy fails with
 * `Railway.DeleteNeedsAdmin` and the MySQL stays in state. Destroy again with
 * an Admin token.
 *
 * ### Railway Infrastructure as Code ownership <!-- api-prose -->
 * Alchemy claims the MySQL's name, at `service.<name>` and
 * `database.<name>`, under this stage's named partial,
 * `alchemy-<stack>-<stage>-<hash>`, so `railway config apply` leaves it
 * alone. A name another partial claims fails with
 * `Railway.OwnershipConflict`. An existing MySQL with no state under a
 * foreign claim is taken over only with `--adopt`, which also moves the
 * claim to this stage. While it creates a MySQL under a `name` you give,
 * the stage also claims a placeholder address,
 * `service.alchemy-pending-<fqnHash>-<nameHash>`, so the next deploy after an interrupted
 * create finds the service it left. Both show in
 * `railway config partials list`. Destroy releases them. Releasing needs
 * environment `ADMIN`: without it the claims stay, and the destroy logs the
 * `railway config partials release` command an admin can run.
 *
 * ### Looking up an existing MySQL service
 * `MySQL.lookup` references a MySQL service Alchemy doesn't manage (created in
 * the Railway dashboard or by another stack). It is read during
 * plan/deploy, never created, updated or deleted.
 *
 * **Example:** Connect to an existing MySQL
 * ```typescript
 * const db = Railway.MySQL.lookup({
 *   projectId: "a1b2c3d4-…",
 *   environmentId: "e5f6a7b8-…",
 *   serviceId: "c9d0e1f2-…",
 * });
 * const url = db.connectionUri;
 * ```
 *
 * @resource
 * @product MySQL
 */
export const MySQL: typeof MySQLResource = Object.assign(
  (id: string, props: MySQLProps | Effect.Effect<MySQLProps, never, Providers>) =>
    MySQLResource(id, resolveDatabaseProps(props)),
  MySQLResource,
);

/** Alias of {@link MySQL}, matching Railway's `mysql()` helper. */
export const mysql = MySQL;

export class MySQLNotCreated extends Data.TaggedError("Railway.MySQLNotCreated")<{
  resourceName: string;
  projectId: string;
}> {
  override get message(): string {
    return `Railway did not return a MySQL service named "${this.resourceName}" in project ${this.projectId} after deploying its template.`;
  }
}

export class MySQLProjectRequired extends Data.TaggedError("Railway.MySQLProjectRequired")<{
  message: string;
}> {}

/**
 * The service Alchemy found was created by an earlier version of alchemy's
 * Railway.MySQL, which deployed a plain image instead of Railway's template.
 * Nothing was changed.
 */
export class MySQLTemplateMismatch extends Data.TaggedError("Railway.MySQLTemplateMismatch")<{
  serviceId: string;
  resourceName: string;
}> {
  override get message(): string {
    return `Railway.MySQL "${this.resourceName}" (service ${this.serviceId}) was created by an earlier version of alchemy's Railway.MySQL, which deployed a plain image instead of Railway's MySQL template. Upgrading it in place could lose its data, so nothing was changed. Follow the migration steps in the changelog.`;
  }
}

/**
 * `migrations` or `importFiles` is set and `public` is not true. Alchemy
 * applies them over the public TCP proxy, so nothing was changed.
 */
export class MySQLMigrationsNeedPublic extends Data.TaggedError(
  "Railway.MySQLMigrationsNeedPublic",
)<{
  resourceName: string;
}> {
  override get message(): string {
    return `Railway.MySQL "${this.resourceName}" applies \`migrations\` and \`importFiles\` over its public TCP proxy, and \`public\` is not true, so nothing was changed. Set \`public: true\`, or remove them and run the SQL from a Service in the project over \`connectionUri\`.`;
  }
}

/**
 * `migrations` or `importFiles` is set, `public` is true, and Railway gave the
 * database no public connection URI yet. Nothing was run.
 */
export class MySQLPublicUriMissing extends Data.TaggedError("Railway.MySQLPublicUriMissing")<{
  serviceId: string;
}> {
  override get message(): string {
    return `Railway.MySQL ${this.serviceId} has no public connection URI yet. Ensure \`public: true\` and that the TCP proxy is active before running \`migrations\` or \`importFiles\`.`;
  }
}

/** Railway's template no longer has the shape Alchemy deploys. Nothing was deployed. */
export class MySQLTemplateUnsupported extends Data.TaggedError("Railway.MySQLTemplateUnsupported")<{
  code: string;
  detail: string;
}> {
  override get message(): string {
    return `Railway's "${this.code}" template cannot be deployed as Alchemy expects: ${this.detail}`;
  }
}

/** A Railway workflow Alchemy started ended in an error or did not finish. */
export class MySQLWorkflowFailed extends Data.TaggedError("Railway.MySQLWorkflowFailed")<{
  /** What the workflow was doing, such as `enable PITR` or `pitr`. */
  workflow: string;
  workflowId?: string;
  error: string;
}> {
  override get message(): string {
    return `Railway workflow${this.workflowId !== undefined ? ` ${this.workflowId}` : ""} (${this.workflow}) failed: ${this.error}`;
  }
}

/**
 * The environment holds changes someone else staged, which committing
 * Alchemy's change would deploy with it. Nothing was staged.
 */
export class MySQLStagedChangesPending extends Data.TaggedError(
  "Railway.MySQLStagedChangesPending",
)<{
  environmentId: string;
  serviceId: string;
}> {
  override get message(): string {
    return `Railway environment ${this.environmentId} holds staged changes, which committing Alchemy's change to MySQL service ${this.serviceId} would deploy. Deploy or discard them in Railway, then deploy again.`;
  }
}

export class MySQLDeployFailed extends Data.TaggedError("Railway.MySQLDeployFailed")<{
  serviceId: string;
  status: string;
  deploymentId: string | undefined;
  /** The errors Railway recorded in the deployment's events, or else the last lines of its log. */
  reason?: string;
}> {
  override get message(): string {
    const summary = `Railway MySQL service ${this.serviceId} did not deploy successfully (deployment ${this.deploymentId ?? "none"}, status ${this.status})`;
    return this.reason === undefined ? `${summary}.` : `${summary}: ${this.reason}`;
  }
}

export class MySQLVolumeNotCreated extends Data.TaggedError("Railway.MySQLVolumeNotCreated")<{
  serviceId: string;
}> {
  override get message(): string {
    return `Railway did not attach a volume to MySQL service ${this.serviceId} after deploying its template.`;
  }
}

/**
 * Railway did not finish moving the MySQL volume to the requested region. The
 * database is not recreated.
 */
export class MySQLRegionMoveFailed extends Data.TaggedError("Railway.MySQLRegionMoveFailed")<{
  /** Railway service id of the MySQL container. */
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
    const summary = `Railway MySQL volume ${this.volumeId} did not move to ${this.region} (it is ${this.state ?? "unknown"} in ${this.observed ?? "no region"})`;
    return this.reason === undefined ? `${summary}.` : `${summary}: ${this.reason}`;
  }
}

/** `volumeSizeMB` is below the volume's size, and Railway can only grow a volume. Nothing was changed. */
export class MySQLVolumeSizeCannotShrink extends Data.TaggedError(
  "Railway.MySQLVolumeSizeCannotShrink",
)<{
  serviceId: string;
  volumeId: string;
  sizeMB: number;
  desiredMB: number;
}> {
  override get message(): string {
    return `Railway MySQL volume ${this.volumeId} of service ${this.serviceId} holds ${this.sizeMB} MB, and Railway cannot shrink a volume to ${this.desiredMB} MB. Set volumeSizeMB to ${this.sizeMB} or more.`;
  }
}

/**
 * A MySQL cannot become or stay the high-availability cluster asked for.
 * `image` means its image names no MySQL version Railway can pin a cluster to,
 * and Alchemy could not read the version it runs; `proxies` means the
 * cluster's HAProxy service has no region placement, so its instance count
 * cannot be set. Nothing was changed.
 */
export class MySQLHighAvailabilityNotEligible extends Data.TaggedError(
  "Railway.MySQLHighAvailabilityNotEligible",
)<{
  serviceId: string;
  reason: "image" | "proxies" | "size";
  detail: string;
}> {
  override get message(): string {
    return `Railway MySQL service ${this.serviceId} cannot become the high-availability cluster asked for (${this.reason}): ${this.detail}`;
  }
}

/**
 * Point-in-time recovery cannot be turned on: the image names no MySQL version
 * Railway can pin point-in-time recovery to, and Alchemy could not read the
 * version it runs. Nothing was changed.
 */
export class MySQLPointInTimeRecoveryNotEligible extends Data.TaggedError(
  "Railway.MySQLPointInTimeRecoveryNotEligible",
)<{
  serviceId: string;
  detail: string;
}> {
  override get message(): string {
    return `Railway MySQL service ${this.serviceId} cannot turn on point-in-time recovery: ${this.detail}`;
  }
}

/** Railway did not finish the high-availability conversion or revert it accepted. */
export class MySQLHighAvailabilityConversionFailed extends Data.TaggedError(
  "Railway.MySQLHighAvailabilityConversionFailed",
)<{
  serviceId: string;
  direction: "convert" | "revert";
  reason: string;
}> {
  override get message(): string {
    return this.direction === "convert"
      ? `Railway MySQL service ${this.serviceId} did not finish converting to high availability: ${this.reason}`
      : `Railway MySQL service ${this.serviceId} did not finish reverting to standalone: ${this.reason}`;
  }
}

/** The props ask a high-availability cluster for another number of replicas, which Railway cannot change in place. */
export class MySQLHighAvailabilityReplicasImmutable extends Data.TaggedError(
  "Railway.MySQLHighAvailabilityReplicasImmutable",
)<{
  serviceId: string;
  observed: number;
  desired: number;
}> {
  override get message(): string {
    return `Railway MySQL cluster ${this.serviceId} runs ${this.observed} replicas, and the props ask for ${this.desired}. Railway has no mutation that scales a cluster, so Alchemy does not change it: restore ${this.observed}, or scale it with Railway's CLI.`;
  }
}

const readReadyLogs = Query.fn((deploymentId: string) =>
  Railway.deploymentLogs({ deploymentId, filter: "ready for connections", limit: 50 }).pipe(
    Query.map((row) => ({ message: row.message })),
  ),
);

const awaitWorkflow = (workflowId: string | null | undefined, step: string) =>
  waitForWorkflow({
    workflowId,
    step,
    onFailed: ({ workflowId, step, status, error }) =>
      new MySQLWorkflowFailed({
        workflow: step,
        workflowId,
        error: status === "Error" ? (error ?? "failed") : `still ${status} after 6 minutes`,
      }),
  });

const requireDeployed = Effect.fn(function* (
  environmentId: string,
  serviceId: string,
  deploymentId?: string,
) {
  const deployed = yield* waitForDatabaseDeployment(
    "Railway.MySQL",
    environmentId,
    serviceId,
    deploymentId,
    { times: 47 },
  );
  if (!deployReady(deployed.status)) {
    const reason = yield* databaseFailureReason(deployed.deploymentId);
    return yield* new MySQLDeployFailed({
      serviceId,
      status: deployed.status ?? "failed",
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
    "Railway.MySQL",
    environmentId,
    serviceId,
    previousId,
    { times: 30, interval: "2 seconds", waitTimes: 47 },
  );
  if (redeployed === undefined) {
    return yield* requireDeployed(environmentId, serviceId);
  }
  if (!deployReady(redeployed.status)) {
    const reason = yield* databaseFailureReason(redeployed.deploymentId);
    return yield* new MySQLDeployFailed({
      serviceId,
      status: redeployed.status ?? "failed",
      deploymentId: redeployed.deploymentId,
      reason,
    });
  }
  return redeployed;
});

const clusterIn = (
  services: EnvironmentConfig["services"] | undefined,
  rootId: string,
): MySQLCluster | undefined => {
  const cluster = observeCluster(services, rootId);
  if (cluster?.proxyServiceId === undefined) return undefined;
  return {
    groupId: cluster.groupId,
    proxyServiceId: cluster.proxyServiceId,
    proxies: cluster.proxies,
    replicaServiceIds: [...cluster.replicaServiceIds],
    volumeIds: [...cluster.memberVolumeIds],
  };
};

const recoveryCandidateVars = Effect.fn(function* (
  projectId: string,
  environmentId: string,
  serviceId: string,
  config: EnvironmentConfig | undefined,
  rootVars: Readonly<Record<string, string>>,
) {
  const sidecarIds = Object.entries(config?.services ?? {})
    .filter(
      ([id, service]) =>
        id !== serviceId &&
        service?.isDeleted !== true &&
        service?.parentServiceId === serviceId &&
        /xtrabackup|pitr/i.test(service?.source?.image ?? ""),
    )
    .map(([id]) => id);
  const sidecarVars =
    sidecarIds.length === 0
      ? []
      : yield* Effect.forEach(sidecarIds, (id) => listVariableMap(projectId, environmentId, id), {
          concurrency: 4,
        });
  return [rootVars, ...sidecarVars];
});

const readRecoveryEnabled = Effect.fn(function* (
  projectId: string,
  environmentId: string,
  serviceId: string,
  knownConfig?: EnvironmentConfig,
) {
  const config = knownConfig ?? (yield* readOptionalEnvironmentConfig(environmentId));
  const rootVars = yield* listVariableMap(projectId, environmentId, serviceId);
  const candidateVars = yield* recoveryCandidateVars(
    projectId,
    environmentId,
    serviceId,
    config,
    rootVars,
  );
  return {
    enabled: candidateVars.some((vars) => RECOVERY_GATE_VARIABLE in vars),
    rootVars,
  };
});

const toAttrs = (input: {
  service: CloudService;
  instance: CloudAttributeInstance | undefined;
  imageUpdates: ObservedImageUpdates | undefined;
  volume: CloudInstance | undefined;
  backups: ReadonlyArray<MySQLBackupSchedule> | undefined;
  pointInTimeRecovery: boolean;
  pointInTimeRecoveryBucketId: string | undefined;
  highAvailability: MySQLCluster | undefined;
  proxy: CloudProxy | undefined;
  projectId: string;
  environmentId: string;
  region: string | undefined;
  root: Record<string, string>;
  front: Record<string, string>;
  prior?: Partial<MigrationAttributes> & { importHashes?: Record<string, string> };
}): MySQL["Attributes"] => {
  const user = input.root.MYSQLUSER ?? "";
  const password = input.root.MYSQLPASSWORD ?? input.root.MYSQL_ROOT_PASSWORD ?? "";
  const database = input.root.MYSQLDATABASE ?? "";
  const domain = input.proxy !== undefined ? normalizeDomain(input.proxy.domain) : undefined;
  const proxyPort = input.proxy?.proxyPort;
  const published = input.front[MYSQL_PUBLIC_URL_SECRET] ?? "";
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
    pointInTimeRecovery: input.pointInTimeRecovery,
    pointInTimeRecoveryBucketId: input.pointInTimeRecoveryBucketId,
    highAvailability: input.highAvailability,
    frontServiceId: input.highAvailability?.proxyServiceId ?? input.service.id,
    tcpProxyId: input.proxy?.id,
    tcpProxyDomain: domain,
    tcpProxyPort: proxyPort,
    user,
    database,
    connectionUri: Redacted.make(input.front[MYSQL_URL_SECRET] ?? ""),
    publicConnectionUri: Redacted.make(
      input.proxy !== undefined && published.length > 0
        ? published
        : password.length > 0 &&
            domain !== undefined &&
            domain.length > 0 &&
            proxyPort !== undefined
          ? `mysql://${encodeURIComponent(user)}:${encodeURIComponent(password)}@${domain}:${proxyPort}/${encodeURIComponent(database)}`
          : "",
    ),
    ...migrationAttributesOf(input.prior),
    importHashes: input.prior?.importHashes ?? {},
  };
};

/**
 * Observes a MySQL service: its instance, volume and settings, the TCP proxy
 * and the variables of the front service, which is HAProxy on a cluster.
 */
const observeMySQL = Effect.fn(function* (input: {
  service: CloudService;
  projectId: string;
  environmentId: string;
  olds: MySQLProps | undefined;
  output: Partial<MySQL["Attributes"]> | undefined;
  prior?: Partial<MySQL["Attributes"]> | undefined;
  observedProxy?: CloudProxy | null;
  knownConfig?: EnvironmentConfig;
  knownInstance?: CloudAttributeInstance;
  knownVolume?: CloudInstance;
  knownRootVars?: Readonly<Record<string, string>>;
}) {
  const { service, projectId, environmentId, olds, output } = input;
  const instance = input.knownInstance ?? (yield* getDatabaseInstance(environmentId, service.id));
  if (instance === undefined) return undefined;
  const config = input.knownConfig ?? (yield* readOptionalEnvironmentConfig(environmentId));
  const cluster = clusterIn(config?.services, service.id);
  const frontServiceId = cluster?.proxyServiceId ?? service.id;
  const volume =
    input.knownVolume ??
    (yield* findDatabaseVolume({
      environmentId,
      projectId,
      serviceId: service.id,
      volumeInstanceId: output?.volumeInstanceId,
    }));
  const backups =
    volume !== undefined && volume.id.length > 0
      ? yield* observedDatabaseBackups(volume.id)
      : undefined;
  const wantProxy =
    olds === undefined || olds.public === true || ownedProxyId(olds, output) !== undefined;
  const portProxy =
    input.observedProxy !== undefined
      ? (input.observedProxy ?? undefined)
      : wantProxy
        ? yield* findProxy(environmentId, frontServiceId, MYSQL_PORT)
        : undefined;
  const proxy =
    portProxy !== undefined &&
    (olds === undefined || olds.public === true || portProxy.id === ownedProxyId(olds, output))
      ? portProxy
      : undefined;
  const rootVariables =
    input.knownRootVars ?? (yield* listVariableMap(projectId, environmentId, service.id));
  const candidateVars = yield* recoveryCandidateVars(
    projectId,
    environmentId,
    service.id,
    config,
    rootVariables,
  );
  const placement = yield* readServicePlacement({
    environmentId,
    projectId,
    serviceId: service.id,
    legacy: instance.region,
    config,
  });
  const pointInTimeRecovery = candidateVars.some((vars) => RECOVERY_GATE_VARIABLE in vars);
  const priorRecoveryBucketEntry =
    output?.pointInTimeRecoveryBucketId !== undefined
      ? config?.buckets?.[output.pointInTimeRecoveryBucketId]
      : undefined;
  const priorRecoveryBucketLive =
    priorRecoveryBucketEntry != null && priorRecoveryBucketEntry.isDeleted !== true;
  const root = yield* readDatabaseVariables(projectId, environmentId, service.id);
  const front =
    frontServiceId === service.id
      ? root
      : yield* readDatabaseVariables(projectId, environmentId, frontServiceId);
  const pointInTimeRecoveryBucketId = pointInTimeRecovery
    ? priorRecoveryBucketLive
      ? output?.pointInTimeRecoveryBucketId
      : ((yield* resolveRecoveryBucketId({
          projectId,
          environmentId,
          config,
          candidateUnrenderedVars: candidateVars,
          renderedVars: root,
          archivePrefix: "BINLOG",
        })) ?? (config === undefined ? output?.pointInTimeRecoveryBucketId : undefined))
    : priorRecoveryBucketLive
      ? output?.pointInTimeRecoveryBucketId
      : undefined;
  return toAttrs({
    service,
    instance,
    imageUpdates: databaseImageUpdatesFromConfig(config, service.id),
    volume,
    backups,
    pointInTimeRecovery,
    pointInTimeRecoveryBucketId,
    highAvailability: cluster,
    proxy,
    projectId,
    environmentId,
    region: placement.region,
    root,
    front,
    prior: "prior" in input ? input.prior : output,
  });
});

/**
 * Observe a MySQL from its last known attributes or its props. `lookup`
 * passes the ids it was given as a partial `output`, as a refresh would.
 */
const readMySQLAttributes = Effect.fn(function* ({
  id,
  fqn,
  olds,
  output,
  previous,
}: {
  id: string;
  fqn?: string;
  olds?: MySQLProps;
  output?: Partial<MySQL["Attributes"]>;
  previous?: Partial<MySQL["Attributes"]>;
}) {
  const target = yield* readDatabaseTarget({ id, olds, output });
  if (target === undefined) return undefined;
  const { projectId, environmentId, service: found, instance } = target;
  const attrs = yield* observeMySQL({
    service: found,
    projectId,
    environmentId,
    olds,
    output,
    knownInstance: instance,
  });
  if (attrs === undefined) return undefined;
  if (output !== undefined) return attrs;
  return yield* judgeFoundDatabase(attrs, fqn, previous);
});

const isMysqlImage = (image: string | null | undefined) =>
  image != null && /(^|\/)mysql(:|$)/i.test(image);

/**
 * Stages a change, waits for the workflow that stages it, commits, and waits
 * for the commit's workflow. A change an interrupted run left staged on the
 * database is committed first. Railway has no partial commit, so it refuses to
 * start when someone else staged a change.
 */
const stageAndCommit = <E, R, E2, R2>(input: {
  projectId: string;
  environmentId: string;
  serviceId: string;
  groupName?: string;
  extraGroupIds?: ReadonlyArray<string>;
  step: string;
  verifyStaged?: boolean;
  createsResources?: boolean;
  stage: Effect.Effect<string | null | undefined, E, R>;
  applied: Effect.Effect<boolean, E2, R2>;
}) =>
  Effect.gen(function* () {
    const createsResources = input.createsResources !== false;
    const done = yield* stageAndCommitDatabaseChange({
      environmentId: input.environmentId,
      projectId: input.projectId,
      snapshotBeforeStage: createsResources,
      ...(createsResources && input.groupName !== undefined ? { groupName: input.groupName } : {}),
      extraGroupIds: input.extraGroupIds,
      serviceId: input.serviceId,
      resource: "Railway.MySQL",
      step: input.step,
      commitMessage: `Alchemy: ${input.step}`,
      commitStep: `commit: ${input.step}`,
      recoveryArchiveVars: ["BINLOG_ARCHIVE_BUCKET", "BINLOG_ARCHIVE_KEY"],
      ...(input.verifyStaged === true
        ? {
            verifyStaged: {
              onNothingStaged: () =>
                new MySQLWorkflowFailed({
                  workflow: input.step,
                  error: "Railway accepted the change but staged nothing",
                }),
            },
          }
        : {}),
      rollback: (volumesBefore, groupsBefore) =>
        discardStagedDatabaseChanges({
          engine: "MySQL",
          projectId: input.projectId,
          environmentId: input.environmentId,
          serviceId: input.serviceId,
          ...(createsResources && input.groupName !== undefined
            ? { groupName: input.groupName }
            : {}),
          extraGroupIds: input.extraGroupIds,
          recoveryArchiveVars: ["BINLOG_ARCHIVE_BUCKET", "BINLOG_ARCHIVE_KEY"],
          waitGroupGone: true,
          ...(createsResources
            ? { volumesBefore, preserveGroupIds: groupsBefore }
            : { deleteCreatedResources: false }),
        }),
      stage: input.stage,
      applied: input.applied,
      awaitWorkflow,
      onForeignStaged: () =>
        new MySQLStagedChangesPending({
          environmentId: input.environmentId,
          serviceId: input.serviceId,
        }),
    });
    if (done) return;
    yield* settleDatabaseCondition(input.applied, {
      times: 12,
      onTimeout: () =>
        new MySQLWorkflowFailed({
          workflow: input.step,
          error: "Railway committed the change, but the environment does not show it applied",
        }),
    });
  });

/** The cluster's members to delete with their volumes: HAProxy, then the replicas. */
const clusterMembers = (cluster: MySQLCluster) => [
  cluster.proxyServiceId,
  ...cluster.replicaServiceIds,
];

/**
 * Reverts a cluster to a standalone MySQL with Railway's `templateRevert`, as
 * Revert to Standalone does. The primary keeps its data and the cluster image.
 * Railway's dashboard keeps the members' volumes; replicas only copy the
 * primary, so they are deleted by id and stop billing.
 */
const disableCluster = Effect.fn(function* (input: {
  fqn: string;
  projectId: string;
  environmentId: string;
  service: CloudService;
  cluster: MySQLCluster;
  config?: EnvironmentConfig;
  groupName: string;
}) {
  const { projectId, environmentId, service, cluster } = input;
  const liveConfig = input.config ?? (yield* readOptionalEnvironmentConfig(environmentId));
  const groupIds = [
    ...new Set([
      ...(cluster.groupId !== undefined ? [cluster.groupId] : []),
      ...namedGroupIdsIn(liveConfig, input.groupName),
    ]),
  ];
  const before = (yield* getDatabaseInstance(environmentId, service.id))?.latestDeployment?.id;
  yield* disableHighAvailability({
    resourceType: "MySQL",
    fqn: input.fqn,
    projectId,
    environmentId,
    serviceId: service.id,
    templateCode: MYSQL_CLUSTER_TEMPLATE_CODE,
    memberIds: clusterMembers(cluster),
    clusterVolumeIds: cluster.volumeIds,
    step: "revert MySQL HA to standalone",
    commitMessage: "Alchemy: revert MySQL HA to standalone",
    commitStep: "commit: revert MySQL HA to standalone",
    verifyStaged: {
      onNothingStaged: () =>
        new MySQLWorkflowFailed({
          workflow: "revert MySQL HA to standalone",
          error: "Railway accepted the change but staged nothing",
        }),
    },
    applied: readOptionalEnvironmentConfig(environmentId).pipe(
      Effect.map((config) => clusterIn(config?.services, service.id) === undefined),
    ),
    awaitWorkflow,
    onForeignStaged: () => new MySQLStagedChangesPending({ environmentId, serviceId: service.id }),
    onRevertTimeout: () =>
      new MySQLHighAvailabilityConversionFailed({
        serviceId: service.id,
        direction: "revert",
        reason: "three minutes after the commit, the environment config still shows the cluster",
      }),
    volumeLabel: (volumeId) => `MySQL HA volume ${volumeId}`,
    groupIds,
  });
  yield* requireRedeployed(environmentId, service.id, before);
});

/**
 * Retags a bare-major image (`mysql:8`) to the major.minor the database runs,
 * which Railway requires before it converts or turns on PITR. Railway's API does
 * not report the version, so it is read from mysqld's "ready for connections" log line.
 */
const pinMinorVersion = Effect.fn(function* (input: {
  projectId: string;
  environmentId: string;
  service: CloudService;
  image: string | undefined;
  feature: "cluster" | "recovery";
}) {
  const { projectId, environmentId, service } = input;
  if (input.image !== undefined && /:\d+\.\d+/.test(input.image)) return false;
  const bare = input.image === undefined ? null : /^(.+):(\d+)$/.exec(input.image);
  const deploymentId =
    bare === null ? undefined : (yield* requireDeployed(environmentId, service.id)).deploymentId;
  // A first boot logs "ready for connections" after its data directory is initialized, which
  // can come after Railway reports the deployment up.
  const running =
    bare === null || deploymentId === undefined
      ? undefined
      : yield* readReadyLogs(deploymentId).pipe(
          Effect.map((rows) =>
            rows
              .map((row) => /Version: '(\d+)\.(\d+)\./.exec(row.message))
              .find((match) => match !== null && match[1] === bare[2]),
          ),
          Effect.repeat({
            until: (match) => match != null,
            schedule: Schedule.spaced("3 seconds"),
            times: 20,
          }),
        );
  if (bare === null || running == null) {
    const propName = input.feature === "cluster" ? "highAvailability" : "pointInTimeRecovery";
    const detail = `it runs ${input.image ?? "no image"}, and Railway pins ${input.feature === "cluster" ? "a cluster" : "point-in-time recovery"} to an exact major.minor version, which Alchemy could not read from mysqld's start log. Set the image's tag to the minor it runs, or remove \`${propName}\`.`;
    return yield* input.feature === "cluster"
      ? new MySQLHighAvailabilityNotEligible({ serviceId: service.id, reason: "image", detail })
      : new MySQLPointInTimeRecoveryNotEligible({ serviceId: service.id, detail });
  }
  const image = `${bare[1]}:${running[1]}.${running[2]}`;
  yield* stageAndCommit({
    projectId,
    environmentId,
    serviceId: service.id,
    step: `retag the MySQL image to ${image}`,
    createsResources: false,
    stage: mergeStagedChanges(environmentId, {
      services: { [service.id]: { source: { image } } },
    }).pipe(Effect.as(undefined)),
    applied: getDatabaseInstance(environmentId, service.id).pipe(
      Effect.map((inst) => inst?.source?.image === image),
    ),
  });
  yield* requireRedeployed(environmentId, service.id, deploymentId);
  return true;
});

const enableCluster = Effect.fn(function* (input: {
  fqn: string;
  projectId: string;
  environmentId: string;
  service: CloudService;
  volumeId: string;
  volumeInstanceId: string;
  groupName: string;
  shape: MySQLHighAvailabilityOptions;
}) {
  const { projectId, environmentId, service } = input;
  const beforeInstance = yield* getDatabaseInstance(environmentId, service.id);
  yield* enableHighAvailability({
    engine: "MySQL",
    fqn: input.fqn,
    projectId,
    environmentId,
    serviceId: service.id,
    groupName: input.groupName,
    templateCode: MYSQL_CLUSTER_TEMPLATE_CODE,
    volumeId: input.volumeId,
    volumeInstanceId: input.volumeInstanceId,
    rootDeploymentBefore: beforeInstance?.latestDeployment?.id,
    commitMessage: "Alchemy: convert MySQL to HA",
    commitStep: "commit: convert MySQL to HA",
    clusterSettleTimes: 36,
    archiveVars: ["BINLOG_ARCHIVE_BUCKET", "BINLOG_ARCHIVE_KEY"],
    waitGroupGoneOnRollback: true,
    prepare: () =>
      Effect.gen(function* () {
        const retagged = yield* pinMinorVersion({
          ...input,
          image: beforeInstance?.source?.image ?? undefined,
          feature: "cluster",
        });
        if (!retagged) return undefined;
        return {
          rootDeploymentBefore: (yield* getDatabaseInstance(environmentId, service.id))
            ?.latestDeployment?.id,
        };
      }),
    buildConfig: (serializedConfig) =>
      parseTemplateJson(
        serializedConfig,
        (detail) => new MySQLTemplateUnsupported({ code: MYSQL_CLUSTER_TEMPLATE_CODE, detail }),
      ).pipe(
        Effect.flatMap((parsed) =>
          withClusterMemberNames(parsed.services, {
            serviceId: service.id,
            rootName: service.name,
            numberedRoles: ["replica"],
            restampOrder: "afterRename",
            replicas: input.shape.replicas,
            proxies: input.shape.proxies,
            onInvalidSize: ({ field, allowed, desired }) =>
              new MySQLHighAvailabilityNotEligible({
                serviceId: service.id,
                reason: "size",
                detail: `Railway's MySQL cluster offers ${allowed.join(", ")} ${field}, not ${desired}`,
              }),
          }).pipe(Effect.map((services) => ({ ...parsed, services }))),
        ),
      ),
    awaitWorkflow,
    onBackupWorkflowFailed: ({ workflowId, error }) =>
      new MySQLWorkflowFailed({
        ...(workflowId !== undefined ? { workflowId } : {}),
        workflow: "backing the volume up before HA",
        error,
      }),
    onForeignStaged: () => new MySQLStagedChangesPending({ environmentId, serviceId: service.id }),
    onNothingStaged: () =>
      new MySQLWorkflowFailed({
        workflow: "convert MySQL to HA",
        error: "Railway accepted the change but staged nothing",
      }),
    onClusterTimeout: () =>
      new MySQLHighAvailabilityConversionFailed({
        serviceId: service.id,
        direction: "convert",
        reason: "three minutes after the commit, the environment config shows no cluster",
      }),
    readCluster: readOptionalEnvironmentConfig(environmentId).pipe(
      Effect.map((config) => clusterIn(config?.services, service.id)),
    ),
    memberIdsOf: clusterMembers,
    onUnready: (unready) =>
      new MySQLHighAvailabilityConversionFailed({
        serviceId: service.id,
        direction: "convert",
        reason: `these members did not deploy: ${unready.map((row) => `${row.id} (${row.status})`).join(", ")}`,
      }),
  });
});

/** Follows Railway's rolling PITR rollout on a cluster until it is done. */
const awaitClusterRecovery = (environmentId: string, service: CloudService) =>
  awaitRecoveryWorkflow({
    environmentId,
    rootServiceId: service.id,
    times: 60,
    interval: "5 seconds",
    allowNullDone: true,
    onFailed: (progress) =>
      new MySQLWorkflowFailed({
        workflow: "pitr",
        error:
          progress?.phase === "FAILED"
            ? `${progress.errorMessage ?? "the rollout failed"} (phase ${progress.failedAtPhase ?? "unknown"})`
            : `the rollout did not finish in 5 minutes (phase ${progress?.phase ?? "unknown"})`,
      }),
  });

// Railway's PITR flow makes a group by this name, which turning PITR off leaves behind.
const RECOVERY_GROUP_NAME = "MySQL PITR";

const deleteUnusedRecoveryGroups = Effect.fn(function* (
  projectId: string,
  environmentId: string,
  fqn: string,
  knownGroupIds: ReadonlyArray<string>,
) {
  const removable = yield* unusedRecoveryGroupIds({
    projectId,
    environmentId,
    fqn,
    groupName: RECOVERY_GROUP_NAME,
    knownGroupIds,
  });
  if (removable.length > 0 && environmentId.length > 0) {
    yield* ownership.beforeDeleteCluster(
      { environmentId, fqn },
      { members: [], groupIds: removable },
      { force: undefined },
    );
  }
  yield* deleteDatabaseGroups({
    environmentId,
    groupIds: removable,
    commitMessage: "Alchemy: delete the MySQL point-in-time recovery group",
  });
  return removable;
});

/**
 * Turns PITR on or off through Railway's own flow: the `mysql-pitr` template
 * staged on a standalone service, or the rolling rollout on a cluster. Railway
 * keeps the archive bucket and its group when PITR goes off, so Alchemy
 * deletes both. Returns the bucket PITR archives to, when enabled.
 */
const syncRecovery = Effect.fn(function* (input: {
  fqn: string;
  reconcile: ownership.ReconcileState;
  projectId: string;
  environmentId: string;
  service: CloudService;
  cluster: MySQLCluster | undefined;
  config?: EnvironmentConfig;
  enabled: boolean;
  desired: boolean | undefined;
  bucketId: string | undefined;
}) {
  const { projectId, environmentId, service, cluster } = input;
  const resolveLiveBucketId = (knownConfig?: EnvironmentConfig) =>
    Effect.gen(function* () {
      const config = knownConfig ?? (yield* readOptionalEnvironmentConfig(environmentId));
      const rootVars = yield* listVariableMap(projectId, environmentId, service.id);
      const candidateVars = yield* recoveryCandidateVars(
        projectId,
        environmentId,
        service.id,
        config,
        rootVars,
      );
      const bucketId = yield* resolveRecoveryBucketId({
        projectId,
        environmentId,
        config,
        candidateUnrenderedVars: candidateVars,
        renderedVars: readDatabaseVariables(projectId, environmentId, service.id),
        archivePrefix: "BINLOG",
      });
      return { bucketId, config };
    });
  if (input.desired === undefined || (input.desired && input.enabled)) {
    if (!input.enabled) {
      return {
        bucketId: undefined,
        config: input.config,
        mutated: false,
        claimedBucketId: undefined,
        claimedGroupIds: [] as ReadonlyArray<string>,
      };
    }
    const priorEntry =
      input.bucketId !== undefined ? input.config?.buckets?.[input.bucketId] : undefined;
    if (priorEntry != null && priorEntry.isDeleted !== true) {
      return {
        bucketId: input.bucketId,
        config: input.config,
        mutated: false,
        claimedBucketId: undefined,
        claimedGroupIds: [] as ReadonlyArray<string>,
      };
    }
    const resolved = yield* resolveLiveBucketId(input.config);
    return {
      bucketId: resolved.bucketId ?? (resolved.config === undefined ? input.bucketId : undefined),
      config: resolved.config,
      mutated: false,
      claimedBucketId: undefined,
      claimedGroupIds: [] as ReadonlyArray<string>,
    };
  }
  const target = { environmentId, projectId, rootServiceId: service.id };
  if (input.desired) {
    let claimedBucketId: string | undefined;
    let claimedGroupIds: ReadonlyArray<string> = [];
    let resolved:
      | { readonly bucketId: string | undefined; readonly config: EnvironmentConfig | undefined }
      | undefined;
    if (cluster !== undefined) {
      yield* enableClusterRecovery(target);
      yield* awaitClusterRecovery(environmentId, service);
      yield* settleDatabaseCondition(
        readRecoveryEnabled(projectId, environmentId, service.id).pipe(
          Effect.map(({ enabled }) => enabled),
        ),
        {
          times: 12,
          onTimeout: () =>
            new MySQLWorkflowFailed({
              workflow: "enable MySQL PITR",
              error: "Railway committed the change, but the environment does not show it applied",
            }),
        },
      );
    } else {
      const beforeInstance = yield* getDatabaseInstance(environmentId, service.id);
      const retagged = yield* pinMinorVersion({
        projectId,
        environmentId,
        service,
        image: beforeInstance?.source?.image ?? undefined,
        feature: "recovery",
      });
      const pinned = retagged
        ? (yield* getDatabaseInstance(environmentId, service.id))?.latestDeployment?.id
        : beforeInstance?.latestDeployment?.id;
      const template = yield* readTemplateByCode(MYSQL_RECOVERY_TEMPLATE_CODE);
      yield* stageAndCommit({
        projectId,
        environmentId,
        serviceId: service.id,
        groupName: RECOVERY_GROUP_NAME,
        step: "enable MySQL PITR",
        verifyStaged: true,
        stage: templateDeployV2({
          templateId: template.id,
          projectId,
          environmentId,
          existingRootServiceId: service.id,
          serializedConfig: template.serializedConfig,
          stageOnly: true,
        }).pipe(Effect.map(({ workflowId }) => workflowId)),
        applied: readRecoveryEnabled(projectId, environmentId, service.id).pipe(
          Effect.map(({ enabled }) => enabled),
        ),
      });
      const committed = yield* resolveLiveBucketId();
      const projectBucketRows =
        committed.bucketId !== undefined
          ? yield* claimRecoveryBucket({
              projectId,
              environmentId,
              bucketId: committed.bucketId,
              reconcile: input.reconcile,
              fqn: input.fqn,
            })
          : undefined;
      claimedBucketId = committed.bucketId;
      const groupIds = yield* recoveryGroupIds({
        projectId,
        config: committed.config,
        serviceId: service.id,
        bucketId: committed.bucketId,
        groupName: RECOVERY_GROUP_NAME,
        ...(projectBucketRows !== undefined ? { knownBuckets: projectBucketRows } : {}),
      });
      if (groupIds.length > 0) {
        yield* ownership.claimCluster(
          { environmentId, fqn: input.fqn },
          { members: Effect.succeed([]), groupIds },
          input.reconcile,
        );
        claimedGroupIds = groupIds;
      }
      yield* requireRedeployed(environmentId, service.id, pinned);
      if (committed.bucketId !== undefined) {
        resolved = committed;
      }
    }
    const enabled = resolved ?? (yield* resolveLiveBucketId());
    return { ...enabled, mutated: true, claimedBucketId, claimedGroupIds };
  }
  if (!input.enabled && input.bucketId === undefined) {
    return {
      bucketId: undefined,
      config: input.config,
      mutated: false,
      claimedBucketId: undefined,
      claimedGroupIds: [] as ReadonlyArray<string>,
    };
  }
  const configBefore = input.config ?? (yield* readOptionalEnvironmentConfig(environmentId));
  const resolvedBucketId = input.bucketId ?? (yield* resolveLiveBucketId(configBefore)).bucketId;
  const ownedGroups = yield* recoveryGroupIds({
    projectId,
    config: configBefore,
    serviceId: service.id,
    bucketId: resolvedBucketId,
    groupName: RECOVERY_GROUP_NAME,
  });
  const preparedBucket =
    resolvedBucketId !== undefined && resolvedBucketId.length > 0
      ? yield* prepareRecoveryBucketDelete({
          projectId,
          environmentId,
          bucketId: resolvedBucketId,
          force: false,
        })
      : undefined;
  if (ownedGroups.length > 0) {
    yield* ownership.beforeDeleteCluster(
      { environmentId, fqn: input.fqn },
      { members: [], groupIds: ownedGroups },
      { force: undefined },
    );
  }
  if (input.enabled) {
    if (cluster !== undefined) {
      yield* disableClusterRecovery(target);
      yield* awaitClusterRecovery(environmentId, service);
      yield* settleDatabaseCondition(
        readRecoveryEnabled(projectId, environmentId, service.id).pipe(
          Effect.map(({ enabled }) => !enabled),
        ),
        {
          times: 12,
          onTimeout: () =>
            new MySQLWorkflowFailed({
              workflow: "disable MySQL PITR",
              error: "Railway committed the change, but the environment does not show it applied",
            }),
        },
      );
    } else {
      const before = (yield* getDatabaseInstance(environmentId, service.id))?.latestDeployment?.id;
      yield* stageAndCommit({
        projectId,
        environmentId,
        serviceId: service.id,
        extraGroupIds: ownedGroups,
        step: "disable MySQL PITR",
        verifyStaged: true,
        createsResources: false,
        stage: templateRevertV2({
          templateCode: MYSQL_RECOVERY_TEMPLATE_CODE,
          projectId,
          environmentId,
          rootServiceId: service.id,
          stageOnly: true,
        }).pipe(Effect.map(({ workflowId }) => workflowId)),
        applied: readRecoveryEnabled(projectId, environmentId, service.id).pipe(
          Effect.map(({ enabled }) => !enabled),
        ),
      });
      yield* requireRedeployed(environmentId, service.id, before);
    }
  }
  if (resolvedBucketId !== undefined) {
    yield* deleteRecoveryBucket({
      projectId,
      environmentId,
      bucketId: resolvedBucketId,
      commitMessage: "Alchemy: delete the MySQL point-in-time recovery bucket",
      force: false,
      ...(preparedBucket !== undefined ? { prepared: preparedBucket } : {}),
    });
  }
  const removed = yield* deleteUnusedRecoveryGroups(
    projectId,
    environmentId,
    input.fqn,
    ownedGroups,
  );
  const releasedGroupIds = [...new Set([...ownedGroups, ...removed])];
  if (releasedGroupIds.length > 0) {
    yield* ownership.releaseCluster(
      { environmentId, fqn: input.fqn },
      { members: [], groupIds: releasedGroupIds },
    );
  }
  return {
    bucketId: undefined,
    config: undefined,
    mutated: input.enabled,
    claimedBucketId: undefined,
    claimedGroupIds: [] as ReadonlyArray<string>,
  };
});

export const MySQLProvider = () =>
  Provider.succeed(MySQL, {
    stables: ["serviceId", "projectId", "environmentId", "volumeId"],
    nuke: { dependsOn: ["Railway.Project", "Railway.Environment", "Railway.Group"] },

    diff: Effect.fn(function* ({ id, news, olds, output }) {
      const common = yield* diffDatabaseCommonProps({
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
        checkRecovery: true,
        recoveryArchiveLabel: "binlog archive bucket",
      });
      if (common === undefined || common.action === "replace") return common;
      if (news === undefined || output === undefined || !isResolved(news)) {
        return common.action === "update" ? common : undefined;
      }
      const migrationsDiff = yield* diffSqlMigrationsAndImports({ news, output });
      if (common.action !== "noop") return common;
      return migrationsDiff;
    }),

    lookup: lookupDatabase(readMySQLAttributes),

    read: readMySQLAttributes,

    list: () =>
      listDatabase({
        isImage: isMysqlImage,
        toAttrs: ({ service, instance, volume, envConfig, projectId, environmentId }) =>
          toAttrs({
            service,
            instance,
            imageUpdates: databaseImageUpdatesFromConfig(envConfig, service.id),
            projectId,
            environmentId,
            volume,
            backups: undefined,
            pointInTimeRecovery: false,
            pointInTimeRecoveryBucketId: undefined,
            highAvailability: clusterIn(envConfig?.services, service.id),
            proxy: undefined,
            region: undefined,
            root: {},
            front: {},
          }),
      }),

    reconcile: Effect.fn(function* ({ id, fqn, news, olds, output }) {
      const props = news;
      const desiredImageUpdates =
        props.imageUpdates !== undefined
          ? yield* validateImageUpdates(props.imageUpdates)
          : undefined;
      const { projectId, environmentId, name } = yield* resolveDatabasePlacement({
        id,
        engine: "MySQL",
        project: props.project,
        environment: props.environment,
        name: props.name,
        output,
        onProjectRequired: (message) => new MySQLProjectRequired({ message }),
      });
      const migrationsInput = migrationsInputOf(props);
      const runsSql = migrationsInput !== undefined || (props.importFiles?.length ?? 0) > 0;
      if (runsSql && props.public !== true) {
        return yield* new MySQLMigrationsNeedPublic({ resourceName: name });
      }

      const reconcile = { output, olds };
      const {
        service,
        instance: existingInstance,
        created,
        releasePreviousName,
      } = yield* reconcileDatabaseCreate({
        id,
        fqn,
        resourceType: "Railway.MySQL",
        projectId,
        environmentId,
        name,
        propsName: props.name,
        olds,
        output,
        onTemplateMismatch: (candidate) =>
          new MySQLTemplateMismatch({ serviceId: candidate.id, resourceName: candidate.name }),
        beforeExisting: (existing) =>
          props.volumeSizeMB === undefined
            ? Effect.void
            : Effect.gen(function* () {
                const existingConfig = yield* readOptionalEnvironmentConfig(environmentId);
                const existingCluster = observeCluster(existingConfig?.services, existing.id);
                const existingVolumes = yield* dataNodeVolumes({
                  environmentId,
                  projectId,
                  serviceIds: [existing.id, ...(existingCluster?.replicaServiceIds ?? [])],
                });
                yield* refuseDatabaseVolumeShrink({
                  serviceId: existing.id,
                  volumes: existingVolumes,
                  desiredMB: props.volumeSizeMB!,
                  onShrink: (info) => new MySQLVolumeSizeCannotShrink(info),
                });
              }),
        deployTemplate: () =>
          deployStandaloneDatabaseTemplate({
            resourceType: "MySQL",
            templateCode: MYSQL_TEMPLATE_CODE,
            projectId,
            environmentId,
            name,
            region: props.region,
            requireSingleService: true,
            requireTemplateLink: "any",
            findTimes: 30,
            onUnsupported: (detail) =>
              new MySQLTemplateUnsupported({ code: MYSQL_TEMPLATE_CODE, detail }),
            awaitWorkflow: (workflowId) => awaitWorkflow(workflowId, "deploy the MySQL template"),
          }),
        onNotCreated: () => new MySQLNotCreated({ resourceName: name, projectId }),
      });
      const serviceId = service.id;

      // Railway's template deploy boots the fresh volume itself; a second deploy beside it would race it.
      const instance = created
        ? (yield* requireDeployed(environmentId, serviceId)).instance
        : (existingInstance ?? (yield* waitForDatabaseInstance(environmentId, serviceId)));

      const recorded =
        !created && output?.volumeInstanceId !== undefined && output.volumeInstanceId.length > 0
          ? yield* getVolumeByInstanceId(output.volumeInstanceId)
          : undefined;
      const attached =
        (recorded?.serviceId === serviceId ? recorded : undefined) ??
        (yield* waitForDatabaseVolume({
          environmentId,
          projectId,
          serviceId,
          times: 18,
          interval: "5 seconds",
          requireSettled: false,
          onNotCreated: () => new MySQLVolumeNotCreated({ serviceId }),
        }));
      yield* claimDatabaseVolume(environmentId, attached, fqn, reconcile);
      const regionSynced = yield* syncDatabaseVolumeMove({
        resource: "Railway.MySQL",
        projectId,
        environmentId,
        serviceId,
        region: props.region,
        legacy: instance?.region,
        volume: attached,
        onMoveFailed: (failure) => new MySQLRegionMoveFailed(failure),
      });
      const volume = regionSynced.volume;

      const observeCurrentCluster = (knownConfig?: EnvironmentConfig) =>
        (knownConfig !== undefined
          ? Effect.succeed(knownConfig)
          : readOptionalEnvironmentConfig(environmentId)
        ).pipe(
          Effect.map((config) => ({ config, cluster: clusterIn(config?.services, serviceId) })),
        );
      let initialObserved = yield* observeCurrentCluster(regionSynced.config);
      const groupName = yield* clusterGroupName(id);
      const shape = desiredClusterShape(props.highAvailability);
      const wantDisableCluster = shouldDisableHighAvailability(
        props.highAvailability,
        olds?.highAvailability,
      );
      const desiredRecovery =
        props.pointInTimeRecovery === true
          ? true
          : shouldDisableRecovery(props.pointInTimeRecovery, olds?.pointInTimeRecovery)
            ? false
            : undefined;
      let preDisabledRecovery:
        | {
            readonly bucketId: string | undefined;
            readonly config: EnvironmentConfig | undefined;
            readonly mutated: boolean;
          }
        | undefined;
      let clusterMutated = false;
      if (
        wantDisableCluster &&
        initialObserved.cluster !== undefined &&
        desiredRecovery === false
      ) {
        const initialRecovery = yield* readRecoveryEnabled(
          projectId,
          environmentId,
          serviceId,
          initialObserved.config,
        );
        if (initialRecovery.enabled) {
          preDisabledRecovery = yield* syncRecovery({
            fqn,
            reconcile,
            projectId,
            environmentId,
            service,
            cluster: initialObserved.cluster,
            config: initialObserved.config,
            enabled: true,
            desired: false,
            bucketId: output?.pointInTimeRecoveryBucketId,
          });
          initialObserved = yield* observeCurrentCluster(preDisabledRecovery.config);
        }
      }
      if (wantDisableCluster && initialObserved.cluster !== undefined) {
        yield* disableCluster({
          fqn,
          projectId,
          environmentId,
          service,
          cluster: initialObserved.cluster,
          config: initialObserved.config,
          groupName,
        });
        clusterMutated = true;
      } else if (
        wantDisableCluster &&
        initialObserved.cluster === undefined &&
        output?.highAvailability !== undefined
      ) {
        yield* cleanupRecordedHighAvailability({
          resourceType: "MySQL",
          fqn,
          projectId,
          environmentId,
          recorded: output.highAvailability,
          config: initialObserved.config,
          groupName,
          volumeLabel: (volumeId) => `MySQL HA volume ${volumeId}`,
        });
        clusterMutated = true;
      } else if (shape !== undefined && initialObserved.cluster === undefined) {
        yield* enableCluster({
          fqn,
          projectId,
          environmentId,
          service,
          volumeId: volume.volumeId,
          volumeInstanceId: volume.id,
          groupName,
          shape,
        });
        clusterMutated = true;
      } else if (shape !== undefined && initialObserved.cluster !== undefined) {
        if (
          shape.replicas !== undefined &&
          shape.replicas !== initialObserved.cluster.replicaServiceIds.length
        ) {
          return yield* new MySQLHighAvailabilityReplicasImmutable({
            serviceId,
            observed: initialObserved.cluster.replicaServiceIds.length,
            desired: shape.replicas,
          });
        }
        const proxies = shape.proxies;
        if (proxies !== undefined && proxies !== initialObserved.cluster.proxies) {
          const proxyServiceId = initialObserved.cluster.proxyServiceId;
          yield* scaleClusterProxies({
            engine: "MySQL",
            environmentId,
            serviceId,
            proxyServiceId,
            proxies,
            proxyRegions:
              initialObserved.config !== undefined
                ? (initialObserved.config.services?.[proxyServiceId]?.deploy?.multiRegionConfig ??
                  {})
                : undefined,
            step: `run ${proxies} MySQL HAProxy instances`,
            commitMessage: `Alchemy: run ${proxies} MySQL HAProxy instances`,
            applied: readOptionalEnvironmentConfig(environmentId).pipe(
              Effect.map(
                (observed) => clusterIn(observed?.services, serviceId)?.proxies === proxies,
              ),
            ),
            awaitWorkflow,
            onNoRegion: () =>
              new MySQLHighAvailabilityNotEligible({
                serviceId,
                reason: "proxies",
                detail: `its HAProxy service ${proxyServiceId} has no region placement, so Alchemy cannot set its instance count`,
              }),
            onForeignStaged: () => new MySQLStagedChangesPending({ environmentId, serviceId }),
            onTimeout: () =>
              new MySQLWorkflowFailed({
                workflow: `run ${proxies} MySQL HAProxy instances`,
                error: "Railway committed the change, but the environment does not show it applied",
              }),
          });
          clusterMutated = true;
        }
        // A retry after a failed conversion finds the cluster committed, and its
        // members may still be deploying.
        if (output?.highAvailability === undefined) {
          const unready = yield* waitForCluster({
            environmentId,
            rootId: serviceId,
            rootDeploymentBefore: undefined,
            memberIds: clusterMembers(initialObserved.cluster),
          });
          if (unready.length > 0) {
            return yield* new MySQLHighAvailabilityConversionFailed({
              serviceId,
              direction: "convert",
              reason: `these members did not deploy: ${unready.map((row) => `${row.id} (${row.status})`).join(", ")}`,
            });
          }
        }
      }
      const latestObserved = clusterMutated ? yield* observeCurrentCluster() : initialObserved;
      const { cluster, config: clusterConfig } = latestObserved;
      const recoveryState =
        preDisabledRecovery === undefined &&
        (desiredRecovery !== undefined || output?.pointInTimeRecoveryBucketId !== undefined)
          ? yield* readRecoveryEnabled(projectId, environmentId, serviceId, clusterConfig)
          : undefined;
      const {
        bucketId: pointInTimeRecoveryBucketId,
        config: observedConfig,
        mutated: recoveryMutated,
        claimedBucketId: claimedRecoveryBucketId,
        claimedGroupIds: claimedRecoveryGroupIds,
      } = preDisabledRecovery !== undefined
        ? {
            bucketId: preDisabledRecovery.bucketId,
            config: clusterConfig,
            mutated: preDisabledRecovery.mutated,
            claimedBucketId: undefined,
            claimedGroupIds: [] as ReadonlyArray<string>,
          }
        : yield* syncRecovery({
            fqn,
            reconcile,
            projectId,
            environmentId,
            service,
            cluster,
            config: clusterConfig,
            enabled: recoveryState?.enabled ?? false,
            desired: desiredRecovery,
            bucketId: output?.pointInTimeRecoveryBucketId,
          });
      const clusterMemberIds = cluster === undefined ? [] : clusterMembers(cluster);
      const liveConfigForClaims =
        cluster !== undefined ||
        (pointInTimeRecoveryBucketId !== undefined &&
          claimedRecoveryBucketId !== pointInTimeRecoveryBucketId)
          ? (observedConfig ??
            (recoveryMutated ? yield* readOptionalEnvironmentConfig(environmentId) : clusterConfig))
          : undefined;
      let recoveryClaimGroupIds: ReadonlyArray<string> = [];
      if (
        pointInTimeRecoveryBucketId !== undefined &&
        claimedRecoveryBucketId !== pointInTimeRecoveryBucketId
      ) {
        const projectBucketRows = yield* claimRecoveryBucket({
          projectId,
          environmentId,
          bucketId: pointInTimeRecoveryBucketId,
          reconcile,
          fqn,
        });
        recoveryClaimGroupIds = yield* recoveryGroupIds({
          projectId,
          config: liveConfigForClaims,
          serviceId,
          bucketId: pointInTimeRecoveryBucketId,
          groupName: RECOVERY_GROUP_NAME,
          knownBuckets: projectBucketRows,
        });
      }
      const claimedGroupSet = new Set(claimedRecoveryGroupIds);
      const clusterGroupIds = [
        ...new Set([
          ...(cluster !== undefined && cluster.groupId !== undefined ? [cluster.groupId] : []),
          ...(cluster !== undefined ? namedGroupIdsIn(liveConfigForClaims, groupName) : []),
          ...recoveryClaimGroupIds,
        ]),
      ].filter((id) => !claimedGroupSet.has(id));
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
      const desiredBackups = props.backups ?? (olds?.backups !== undefined ? [] : undefined);
      const dataVolumes =
        desiredBackups !== undefined || props.volumeSizeMB !== undefined
          ? cluster === undefined
            ? [volume]
            : yield* dataNodeVolumes({
                environmentId,
                projectId,
                serviceIds: [serviceId, ...cluster.replicaServiceIds],
              })
          : [];
      yield* syncDatabaseBackups(
        dataVolumes.map((row) => row.id),
        desiredBackups,
      );
      const volumeGrew = yield* syncDatabaseVolumeSize({
        engine: "MySQL",
        environmentId,
        serviceId,
        volumes: dataVolumes,
        desiredMB: props.volumeSizeMB,
        step: `grow the MySQL volume to ${props.volumeSizeMB ?? 0} MB`,
        commitMessage: `Alchemy: grow the MySQL volume to ${props.volumeSizeMB ?? 0} MB`,
        waitTimes: 12,
        awaitWorkflow,
        onShrink: (info) => new MySQLVolumeSizeCannotShrink(info),
        onForeignStaged: () => new MySQLStagedChangesPending({ environmentId, serviceId }),
        onPending: () =>
          new MySQLWorkflowFailed({
            workflow: `grow the MySQL volume to ${props.volumeSizeMB ?? 0} MB`,
            error: "Railway committed the change, but the environment does not show it applied",
          }),
      });
      const frontServiceId = cluster?.proxyServiceId ?? serviceId;
      const passwordRotated = yield* rotateDatabasePassword({
        databaseType: "mysql",
        projectId,
        environmentId,
        serviceId,
        frontServiceId,
        passwordRotation: props.passwordRotation,
        previousPasswordRotation: olds?.passwordRotation,
        hasOlds: !created && olds !== undefined,
        recordedConnectionUri: output?.connectionUri,
        extractLivePassword: (live) => live.MYSQLPASSWORD ?? live.MYSQL_ROOT_PASSWORD,
        waitTimes: 47,
        onDeployFailed: ({ serviceId: failedId, status, deploymentId, reason }) =>
          new MySQLDeployFailed({
            serviceId: failedId,
            status: status ?? "failed",
            deploymentId,
            reason,
          }),
      });

      const settledProxy = yield* syncDatabasePublicProxy({
        environmentId,
        serviceId: frontServiceId,
        applicationPort: MYSQL_PORT,
        wantPublic: props.public === true,
        ownedId: ownedProxyId(olds, output),
        priorServiceId: output?.frontServiceId ?? output?.serviceId,
      });

      const finalConfig = yield* syncDatabaseImageUpdates({
        projectId,
        environmentId,
        serviceId,
        desired: desiredImageUpdates,
        knownConfig: observedConfig,
      });

      const regionInstance = regionSynced.instance ?? instance;
      const serviceMutated =
        clusterMutated ||
        recoveryMutated ||
        volumeGrew ||
        passwordRotated ||
        ((regionSynced.patched || regionSynced.moved) && regionSynced.instance === undefined);
      const previousSql = service.id === output?.serviceId ? output : undefined;
      const observed = yield* observeMySQL({
        service,
        projectId,
        environmentId,
        olds: props,
        output: { ...output, volumeInstanceId: volume.id, pointInTimeRecoveryBucketId },
        prior: previousSql,
        observedProxy: settledProxy ?? null,
        knownConfig: finalConfig,
        knownInstance: serviceMutated ? undefined : regionInstance,
        knownVolume: volumeGrew ? undefined : volume,
        knownRootVars:
          !clusterMutated && !recoveryMutated && !passwordRotated
            ? recoveryState?.rootVars
            : undefined,
      });
      if (observed === undefined) {
        return yield* new MySQLNotCreated({ resourceName: name, projectId });
      }
      if (
        observed.pointInTimeRecovery &&
        observed.pointInTimeRecoveryBucketId !== undefined &&
        observed.pointInTimeRecoveryBucketId !== pointInTimeRecoveryBucketId
      ) {
        const projectBucketRows = yield* claimRecoveryBucket({
          projectId,
          environmentId,
          bucketId: observed.pointInTimeRecoveryBucketId,
          reconcile,
          fqn,
        });
        const recoveryConfig =
          observedConfig ??
          (recoveryMutated ? yield* readOptionalEnvironmentConfig(environmentId) : clusterConfig);
        const catchupGroupIds = yield* recoveryGroupIds({
          projectId,
          config: recoveryConfig,
          serviceId,
          bucketId: observed.pointInTimeRecoveryBucketId,
          groupName: RECOVERY_GROUP_NAME,
          knownBuckets: projectBucketRows,
        });
        if (catchupGroupIds.length > 0) {
          yield* ownership.claimCluster(
            { environmentId, fqn },
            { members: Effect.succeed([]), groupIds: catchupGroupIds },
            reconcile,
          );
        }
      }
      const sql = yield* applySqlMigrationsAndImports({
        engine: "mysql",
        migrationsInput,
        importFiles: props.importFiles,
        connectionUri: observed.publicConnectionUri,
        output: previousSql,
        onMissingUri: () => new MySQLPublicUriMissing({ serviceId: observed.serviceId }),
      });
      yield* releasePreviousName;
      return { ...observed, ...sql };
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
      const recordedMemberIds =
        output.highAvailability === undefined
          ? []
          : [output.highAvailability.proxyServiceId, ...output.highAvailability.replicaServiceIds];
      yield* deleteDatabaseLifecycle({
        id,
        fqn,
        force,
        resourceType: "MySQL",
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
        recoveryArchiveVars: ["BINLOG_ARCHIVE_BUCKET", "BINLOG_ARCHIVE_KEY"],
        memberVolumeLabel: (volumeId) => `MySQL HA volume ${volumeId}`,
        inspectCluster: (clusterGroup) =>
          Effect.gen(function* () {
            const liveConfig = yield* readOptionalEnvironmentConfig(environmentId);
            let recoveryBucketId = output.pointInTimeRecoveryBucketId;
            if (
              recoveryBucketId === undefined &&
              projectId.length > 0 &&
              liveBucketIds(liveConfig).length > 0
            ) {
              const rootVars = yield* listVariableMap(projectId, environmentId, serviceId);
              const candidateVars = yield* recoveryCandidateVars(
                projectId,
                environmentId,
                serviceId,
                liveConfig,
                rootVars,
              );
              if (candidateVars.some((vars) => RECOVERY_GATE_VARIABLE in vars)) {
                recoveryBucketId = yield* resolveRecoveryBucketId({
                  projectId,
                  environmentId,
                  config: liveConfig,
                  candidateUnrenderedVars: candidateVars,
                  renderedVars: readDatabaseVariables(projectId, environmentId, serviceId),
                  archivePrefix: "BINLOG",
                });
              }
            }
            const ownedRecoveryGroups = yield* recoveryGroupIds({
              projectId,
              config: liveConfig,
              serviceId,
              bucketId: recoveryBucketId,
              groupName: RECOVERY_GROUP_NAME,
            });
            const live = observeCluster(liveConfig?.services, serviceId);
            return {
              memberIds: [
                ...(live?.proxyServiceId !== undefined ? [live.proxyServiceId] : []),
                ...(live?.replicaServiceIds ?? []),
              ],
              mountedVolumeIds: live?.memberVolumeIds ?? [],
              groupIds: [
                ...(live?.groupId !== undefined ? [live.groupId] : []),
                ...namedGroupIdsIn(liveConfig, clusterGroup),
                ...ownedRecoveryGroups,
              ],
              recoveryBucketId,
              ...(recoveryBucketId !== undefined || ownedRecoveryGroups.length > 0
                ? {
                    resolveExtraGroupIds: unusedRecoveryGroupIds({
                      projectId,
                      environmentId,
                      fqn,
                      groupName: RECOVERY_GROUP_NAME,
                      knownGroupIds: [],
                      force,
                    }),
                  }
                : {}),
            };
          }),
      });
    }),
  });

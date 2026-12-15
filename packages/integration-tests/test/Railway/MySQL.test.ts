import * as Drizzle from "@alchemy.run/drizzle";
import * as Railway from "@alchemy.run/railway";
import { RailwayAuth } from "@alchemy.run/railway/AuthProvider";
import { fromAuthProvider } from "@alchemy.run/railway/Credentials";
import { projectGroups, waitForPatches } from "@alchemy.run/railway/GraphQL";
import { assert, describe, expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { GraphQLLive, Railway as RailwayApi } from "@distilled.cloud/railway";
import * as MysqlClient from "@effect/sql-mysql2/MysqlClient";
import * as Alchemy from "alchemy";
import { adopt } from "alchemy/AdoptPolicy";
import * as Provider from "alchemy/Provider";
import * as Data from "effect/Data";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as HttpClient from "effect/http/HttpClient";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Redacted from "effect/Redacted";
import { MinimumLogLevel } from "effect/References";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import { testName } from "../names.ts";
import { waitUntilBucketGone } from "./bucketQueries.ts";
import { childrenOf, readBackupKinds, readTemplateId } from "./databaseQueries.ts";
import { expectSettled } from "./expectSettled.ts";
import MySQLApi, { Db, Site } from "./fixtures/mysql-api.ts";
import { expectFound } from "./lookup.ts";
import { partitionLeftovers, readPartitionContents } from "./partitionLeftovers.ts";
import { makeRailwayPartitionTest, makeRailwayTest } from "./railwayTest.ts";
import { expectSealedRow, forgetRow, writeLegacyRow } from "./redactedState.ts";
import { placedRegions, volumeRegion } from "./regionPlacement.ts";
import {
  deleteService,
  readPrivateDomain,
  readRenderedServiceVariables,
  waitUntilGone as waitUntilServiceGone,
} from "./serviceQueries.ts";
import { readVariables as readServiceVariables } from "./variableQueries.ts";
import { waitUntilVolumeGone } from "./waitUntilVolumeGone.ts";

const { partition: sharedPartition, inPartition } = makeRailwayPartitionTest(
  { providers: Layer.mergeAll(Railway.providers(), Drizzle.providers()) },
  "MySQL",
  { ownProject: true },
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const distilled = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.provide(Layer.merge(GraphQLLive, fromAuthProvider().pipe(Layer.provide(RailwayAuth)))),
  );

const firstOk = (rows: unknown): unknown => {
  if (!Array.isArray(rows) || rows[0] == null || typeof rows[0] !== "object") {
    return undefined;
  }
  return (rows[0] as { ok?: unknown }).ok;
};

/** Host of a `Redacted` URI, or the value's `typeof`, so a failure never prints the password. */
const redactedHost = (uri: unknown): string | undefined =>
  Redacted.isRedacted(uri) ? /@([^@:/]+):\d+\//.exec(String(Redacted.value(uri)))?.[1] : typeof uri;

const selectOne = Effect.fn(
  function* (_uri: Redacted.Redacted<string>) {
    const sql = yield* MysqlClient.MysqlClient;
    return yield* sql`select 1 as ok`;
  },
  (effect, uri) =>
    effect.pipe(
      Effect.provide(
        MysqlClient.layer({
          url: uri,
          maxConnections: 1,
          poolConfig: { connectTimeout: 5_000 },
        }),
      ),
      Effect.timeout("10 seconds"),
      // A freshly provisioned Railway MySQL can close connections for a while
      // after it reports ready ("Connection lost: The server closed the
      // connection"). Eleven attempts, 3s apart: at most ~30s of backoff, and
      // each attempt is bounded by the 10s timeout.
      Effect.retry({ schedule: Schedule.spaced("3 seconds"), times: 10 }),
    ),
);

const readService = Query.fn((id: string) => {
  const service = RailwayApi.service({ id });
  return {
    id: service.id,
    name: service.name,
    projectId: service.projectId,
    deletedAt: service.deletedAt,
  };
});

const readServiceInstance = Query.fn((environmentId: string, serviceId: string) => {
  const instance = RailwayApi.serviceInstance({ environmentId, serviceId });
  return {
    serviceId: instance.serviceId,
    image: instance.source.image,
  };
});

const readVolumeInstance = Query.fn((id: string) => {
  const volume = RailwayApi.volumeInstance({ id });
  return {
    id: volume.id,
    volumeId: volume.volumeId,
    mountPath: volume.mountPath,
    serviceId: volume.serviceId,
    sizeMB: volume.sizeMB,
  };
});

const createMysqlService = Query.fn(
  (input: {
    projectId: string;
    environmentId: string;
    name: string;
    image: string;
    variables: Record<string, string>;
  }) => ({
    id: RailwayApi.serviceCreate({
      input: {
        projectId: input.projectId,
        environmentId: input.environmentId,
        name: input.name,
        variables: Redacted.make(input.variables),
        source: { image: input.image },
      },
    }).id,
  }),
);

const readTemplateLink = Query.fn((id: string) => ({
  templateId: RailwayApi.service({ id }).templateId,
}));

const readPitrEstimate = Query.fn((volumeInstanceId: string, targetTimestamp: string) =>
  RailwayApi.volumeInstancePitrRestoreEstimate({ volumeInstanceId, targetTimestamp }).pipe(
    Query.map((estimate) => ({ likelyToFit: estimate.likelyToFit })),
  ),
);

const readPlanLimit = Query.fn((projectId: string) => ({
  limit: RailwayApi.project({ id: projectId }).subscriptionPlanLimit,
}));

const readEnvironmentConfig = Query.fn((id: string) => ({
  config: RailwayApi.environment({ id }).config,
}));

const readEnvironmentVolumes = Query.fn((environmentId: string, projectId: string) =>
  RailwayApi.environment({ id: environmentId, projectId })
    .volumeInstances({ first: 50 })
    .pipe(
      Query.map((instance) => ({ volumeId: instance.volumeId, deletedAt: instance.deletedAt })),
    ),
);

const groupLive = (environmentId: string, groupId: string) =>
  distilled(readEnvironmentConfig(environmentId)).pipe(
    Effect.map(({ config }) => {
      const group = (config.groups ?? {})[groupId];
      return group != null && group.isDeleted !== true;
    }),
    Effect.repeat({ schedule: Schedule.spaced("3 seconds"), until: (live) => !live, times: 20 }),
  );

/** Writes a marker row when `write` is set, then returns the markers the database holds. */
const keptMarkers = Effect.fn(
  function* (_uri: Redacted.Redacted<string>, write: boolean) {
    const sql = yield* MysqlClient.MysqlClient;
    yield* sql`create table if not exists alchemy_ha_marker (v varchar(16))`;
    if (write) yield* sql`insert into alchemy_ha_marker values ('kept')`;
    const rows = yield* sql<{ v: string }>`select v from alchemy_ha_marker`;
    return rows.map((row) => row.v);
  },
  (effect, uri) =>
    effect.pipe(
      Effect.provide(
        MysqlClient.layer({ url: uri, maxConnections: 1, poolConfig: { connectTimeout: 10_000 } }),
      ),
      Effect.timeout("20 seconds"),
      Effect.retry({ schedule: Schedule.spaced("5 seconds"), times: 12 }),
    ),
);

const readTcpProxies = Query.fn((environmentId: string, serviceId: string) =>
  RailwayApi.tcpProxies({ environmentId, serviceId }).pipe(
    Query.map((proxy) => ({
      id: proxy.id,
      domain: proxy.domain,
      proxyPort: proxy.proxyPort,
      applicationPort: proxy.applicationPort,
      deletedAt: proxy.deletedAt,
      syncStatus: proxy.syncStatus,
    })),
  ),
);

const readRenderedVariables = (projectId: string, environmentId: string, serviceId: string) =>
  readRenderedServiceVariables(projectId, environmentId, serviceId).pipe(
    Effect.catchTag("RailwayNotFound", () => Effect.succeed({} as Record<string, string>)),
  );

class NotReady extends Data.TaggedError("NotReady")<{ status: number; body?: unknown }> {
  override get message() {
    return this.body === undefined
      ? `status ${this.status}`
      : `status ${this.status}: ${JSON.stringify(this.body)}`;
  }
}

const uriPassword = (uri: Redacted.Redacted<string>): string | undefined => {
  const raw = /^\w+:\/\/[^:]+:([^@]+)@/.exec(Redacted.value(uri))?.[1];
  return raw === undefined ? undefined : decodeURIComponent(raw);
};

// Cloud test hosts cannot reach a TCP proxy, so the markers go through a Function on the private network.
const markers = (url: string, path: string) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    return yield* client.get(`${url}${path}`).pipe(
      Effect.timeoutOrElse({
        duration: "15 seconds",
        orElse: () => Effect.fail(new NotReady({ status: 0 })),
      }),
      Effect.flatMap((res) =>
        res.status === 200
          ? res.json.pipe(Effect.mapError(() => new NotReady({ status: res.status })))
          : res.text.pipe(
              Effect.orElseSucceed(() => ""),
              Effect.flatMap((body) => Effect.fail(new NotReady({ status: res.status, body }))),
            ),
      ),
      Effect.map((body) => (body as { markers?: Array<string> }).markers ?? []),
      Effect.retry({
        while: (e) => e._tag === "HttpClientError" || e._tag === "NotReady",
        schedule: Schedule.spaced("5 seconds"),
        times: 8,
      }),
    );
  });

const FixtureStack = Alchemy.Stack(
  "RailwayMySQLFixture",
  { providers: Railway.providers(), state: Alchemy.localState() },
  Effect.gen(function* () {
    const project = yield* Site;
    const db = yield* Db;
    const api = yield* MySQLApi;
    return {
      projectId: project.projectId,
      environmentId: db.environmentId,
      serviceId: api.serviceId,
      url: api.url,
      publicConnectionUri: db.publicConnectionUri,
    };
  }),
);

const mysqlLoginRefused = (uri: Redacted.Redacted<string>) =>
  Effect.gen(function* () {
    const sql = yield* MysqlClient.MysqlClient;
    return yield* sql`select 1 as ok`;
  }).pipe(
    Effect.provide(
      MysqlClient.layer({
        url: uri,
        maxConnections: 1,
        poolConfig: { connectTimeout: 5_000 },
      }),
    ),
    Effect.timeout("10 seconds"),
    Effect.flip,
    Effect.map(
      (error) =>
        ("reason" in error &&
          typeof error.reason === "object" &&
          error.reason !== null &&
          "_tag" in error.reason &&
          error.reason._tag === "AuthenticationError") ||
        /access denied/i.test(String(error)),
    ),
    Effect.orElseSucceed(() => false),
  );

inPartition(
  "create, select 1, rotate password, rename, list, and delete mysql",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (props?: { public?: boolean; name?: string; passwordRotation?: number }) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const db = yield* Railway.MySQL("Db", {
            project,
            environment,
            ...(props !== undefined ? props : {}),
          });
          return { project, environment, db };
        });

      const created = yield* stack.deploy(program({ public: true }));
      yield* expectFound(
        Railway.MySQL.lookup({
          projectId: created.db.projectId,
          environmentId: created.db.environmentId,
          serviceId: created.db.serviceId,
        }),
        created.db,
      );

      expect(created.db.name).toMatch(/^[a-z][a-z0-9-]*$/);
      expect(created.db.name.length).toBeLessThanOrEqual(32);
      expect({
        projectId: created.db.projectId,
        environmentId: created.db.environmentId,
        user: created.db.user,
        database: created.db.database,
        hasVolume: created.db.volumeId.length > 0 && created.db.volumeInstanceId.length > 0,
        proxyDomain: created.db.tcpProxyDomain?.includes("proxy.rlwy.net"),
        proxyPort: (created.db.tcpProxyPort ?? 0) > 0,
        privateHost: redactedHost(created.db.connectionUri),
        publicHost: redactedHost(created.db.publicConnectionUri),
      }).toEqual({
        projectId: created.project.projectId,
        environmentId: created.environment.environmentId,
        user: "root",
        database: "railway",
        hasVolume: true,
        proxyDomain: true,
        proxyPort: true,
        privateHost: `${created.db.name}.railway.internal`,
        publicHost: created.db.tcpProxyDomain,
      });

      const fetched = yield* readService(created.db.serviceId);
      const instance = yield* readServiceInstance(created.db.environmentId, created.db.serviceId);
      expect({
        id: fetched.id,
        name: fetched.name,
        projectId: fetched.projectId,
        deletedAt: fetched.deletedAt,
        instanceServiceId: instance.serviceId,
        imageHasMysql: (instance.image ?? "").includes("mysql"),
        templateId: (yield* readTemplateLink(created.db.serviceId)).templateId,
      }).toEqual({
        id: created.db.serviceId,
        name: created.db.name,
        projectId: created.db.projectId,
        deletedAt: null,
        instanceServiceId: created.db.serviceId,
        imageHasMysql: true,
        templateId: (yield* readTemplateId("mysql")).id,
      });

      const volume = yield* readVolumeInstance(created.db.volumeInstanceId);
      expect({
        id: volume.id,
        volumeId: volume.volumeId,
        mountPath: volume.mountPath,
        serviceId: volume.serviceId,
      }).toEqual({
        id: created.db.volumeInstanceId,
        volumeId: created.db.volumeId,
        mountPath: "/var/lib/mysql",
        serviceId: created.db.serviceId,
      });

      const proxies = yield* readTcpProxies(created.db.environmentId, created.db.serviceId);
      const liveProxy = proxies.find(
        (proxy) => proxy.deletedAt == null && proxy.syncStatus !== "DELETED",
      );
      expect({ id: liveProxy?.id, applicationPort: liveProxy?.applicationPort }).toEqual({
        id: created.db.tcpProxyId,
        applicationPort: 3306,
      });

      const vars = yield* readRenderedVariables(
        created.db.projectId,
        created.db.environmentId,
        created.db.serviceId,
      );
      expect({
        host: vars.MYSQLHOST,
        port: vars.MYSQLPORT,
        user: vars.MYSQLUSER,
        hasPassword: (vars.MYSQLPASSWORD ?? "").length > 0,
        database: vars.MYSQLDATABASE,
        hasUrl: (vars[Railway.MYSQL_URL_SECRET] ?? "").length > 0,
      }).toEqual({
        host: yield* readPrivateDomain(
          created.db.projectId,
          created.db.environmentId,
          created.db.serviceId,
        ),
        port: "3306",
        user: "root",
        hasPassword: true,
        database: "railway",
        hasUrl: true,
      });

      const provider = yield* Provider.findProvider(Railway.MySQL);
      const found = (yield* provider.list()).find((row) => row.serviceId === created.db.serviceId);
      expect({ name: found?.name, projectId: found?.projectId }).toEqual({
        name: created.db.name,
        projectId: created.db.projectId,
      });

      expect(firstOk(yield* selectOne(created.db.publicConnectionUri))).toEqual(1);

      const beforePassword = uriPassword(created.db.publicConnectionUri);
      assert(beforePassword !== undefined && beforePassword.length > 0);
      yield* expectSealedRow(stack, "Db", beforePassword);
      yield* writeLegacyRow(stack, "Db", beforePassword, ["connectionUri", "publicConnectionUri"]);
      expect((yield* stack.plan(program({ public: true }))).resources.Db?.action).toEqual("update");

      const rotated = yield* stack.deploy(program({ public: true, passwordRotation: 1 }));
      const afterPassword = uriPassword(rotated.db.publicConnectionUri);
      assert(afterPassword !== undefined && afterPassword.length > 0);
      const rotatedVars = yield* readRenderedVariables(
        rotated.db.projectId,
        rotated.db.environmentId,
        rotated.db.serviceId,
      );
      expect({
        sameService: rotated.db.serviceId === created.db.serviceId,
        newPassword: afterPassword !== beforePassword,
        clientVariableHoldsNewPassword: rotatedVars.MYSQLPASSWORD === afterPassword,
      }).toEqual({
        sameService: true,
        newPassword: true,
        clientVariableHoldsNewPassword: true,
      });
      yield* expectSealedRow(stack, "Db", afterPassword);
      expect(firstOk(yield* selectOne(rotated.db.publicConnectionUri))).toEqual(1);
      expect(
        yield* mysqlLoginRefused(created.db.publicConnectionUri).pipe(
          Effect.repeat({
            schedule: Schedule.spaced("5 seconds"),
            until: (refused) => refused,
            times: 18,
          }),
        ),
      ).toBe(true);
      expect(
        (yield* stack.plan(program({ public: true, passwordRotation: 1 }))).resources.Db?.action,
      ).toEqual("noop");

      const nextName = created.db.name.slice(0, -1) + (created.db.name.endsWith("z") ? "y" : "z");
      const renamedProgram = program({ name: nextName, passwordRotation: 1 });
      const updated = yield* stack.deploy(renamedProgram);
      const proxiesAfter = yield* readTcpProxies(updated.db.environmentId, updated.db.serviceId);
      expect({
        serviceId: updated.db.serviceId,
        tcpProxyId: updated.db.tcpProxyId,
        liveProxies: proxiesAfter.filter(
          (proxy) => proxy.deletedAt == null && proxy.syncStatus !== "DELETED",
        ),
        name: updated.db.name,
        remoteName: (yield* readService(updated.db.serviceId)).name,
        volumeId: updated.db.volumeId,
        publicUriLength: Redacted.value(updated.db.publicConnectionUri).length,
        // Railway pins the private endpoint to the old name across a rename.
        privateHost: redactedHost(updated.db.connectionUri),
      }).toEqual({
        serviceId: created.db.serviceId,
        tcpProxyId: undefined,
        liveProxies: [],
        name: nextName,
        remoteName: nextName,
        volumeId: created.db.volumeId,
        publicUriLength: 0,
        privateHost: yield* readPrivateDomain(
          updated.db.projectId,
          updated.db.environmentId,
          updated.db.serviceId,
        ),
      });
      yield* expectSealedRow(stack, "Db", afterPassword);

      yield* forgetRow(stack, "Db");
      const adopted = yield* stack.deploy(renamedProgram);
      expect(adopted.db.serviceId).toEqual(created.db.serviceId);
      expect(adopted.db.volumeId).toEqual(created.db.volumeId);
      yield* expectSealedRow(stack, "Db", afterPassword);
      expect((yield* stack.plan(renamedProgram)).resources.Db?.action).toEqual("noop");

      yield* stack.destroy();
      expect({
        service: yield* waitUntilServiceGone(created.db.serviceId),
        volume: yield* waitUntilVolumeGone(created.db.volumeInstanceId),
      }).toEqual({ service: "gone", volume: "gone" });
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:mysql",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:variable",
      "live",
    ],
    timeout: 420_000,
  },
);

// Slow: Railway migrates the volume between regions while a Function holds the database.
inPartition.skipIf(!!process.env.FAST)(
  "place mysql in a region, move it in place and keep its data",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const region = "europe-west4-drams3a";
      const placed = (
        region: string,
        placement: "partition" | "primary" | "omitted" = "partition",
      ) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const db = yield* Railway.MySQL("Region", {
            project,
            ...(placement === "partition"
              ? { environment }
              : placement === "primary"
                ? { environment: project }
                : {}),
            region,
            public: false,
          });
          const probe = yield* Railway.Function("RegionProbe", {
            project,
            environment,
            main: `${import.meta.dirname}/fixtures/mysql-region-move.ts`,
            env: { DATABASE_URL: db.connectionUri },
          });
          return { db, url: probe.url };
        });
      const program = placed(region);

      const created = yield* stack.deploy(program);
      expect(created.db.region).toEqual(region);
      expect(yield* placedRegions(created.db)).toEqual([region]);
      expect(yield* volumeRegion(created.db.volumeInstanceId)).toEqual(region);
      const url = created.url!;
      expect(yield* markers(url, "/write?marker=before-move")).toEqual(["before-move"]);

      yield* expectSettled(stack, program);

      const moved = "us-east4-eqdc4a";
      const move = yield* stack.plan(placed(moved));
      expect(move.resources.Region?.action).toEqual("update");

      const explicit = yield* stack.plan(placed(region, "primary"));
      const fallback = yield* stack.plan(placed(region, "omitted"));
      expect({
        explicit: explicit.resources.Region?.action,
        fallback: fallback.resources.Region?.action,
      }).toEqual({ explicit: "replace", fallback: "replace" });

      const redeployed = yield* stack.deploy(placed(moved));
      expect({
        serviceId: redeployed.db.serviceId,
        volumeId: redeployed.db.volumeId,
        region: redeployed.db.region,
        placed: yield* placedRegions(redeployed.db),
        volumeRegion: yield* volumeRegion(redeployed.db.volumeInstanceId),
      }).toEqual({
        serviceId: created.db.serviceId,
        volumeId: created.db.volumeId,
        region: moved,
        placed: [moved],
        volumeRegion: moved,
      });
      expect(yield* markers(url, "/read")).toEqual(["before-move"]);

      const settled = yield* stack.plan(placed(moved));
      expect(settled.resources.Region?.action).toEqual("noop");

      yield* stack.destroy();

      const gone = yield* waitUntilServiceGone(created.db.serviceId);
      expect(gone).toEqual("gone");
      const volumeGone = yield* waitUntilVolumeGone(redeployed.db.volumeInstanceId);
      expect(volumeGone).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:mysql",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 600_000,
  },
);

describe.skipIf(!!process.env.FAST)(
  "ConnectMySQL runtime integrations",
  {
    tags: [
      "provider:railway",
      "provider:railway:mysql",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:variable",
      "live",
    ],
  },
  () => {
    const { test, beforeAll, afterAll, deploy, destroy } = makeRailwayTest({
      providers: Railway.providers(),
    });

    // Database (30-60s) then a Service build (60-150s), same budget as Mongo.
    const fixture = beforeAll(deploy(FixtureStack), { timeout: 300_000 });
    afterAll.skipIf(!!process.env.NO_DESTROY)(destroy(FixtureStack), { timeout: 240_000 });

    test(
      "a Service connects and SELECTs through ConnectMySQL",
      Effect.gen(function* () {
        const out = yield* fixture;
        expect(out.serviceId).toEqual(expect.any(String));
        expect(out.serviceId.length).toBeGreaterThan(0);
        expect(out.url).toEqual(expect.any(String));
        expect(out.url).toContain("up.railway.app");

        const fetched = yield* distilled(readService(out.serviceId));
        expect(fetched.id).toEqual(out.serviceId);
        expect(fetched.deletedAt).toBeNull();

        const vars = yield* distilled(
          readServiceVariables(out.projectId, out.environmentId, out.serviceId),
        );
        expect((vars[Railway.MYSQL_URL_SECRET] ?? "").length).toBeGreaterThan(0);

        const client = yield* HttpClient.HttpClient;
        const get = (path: string) =>
          client.get(`${out.url}${path}`).pipe(
            Effect.timeoutOrElse({
              duration: "8 seconds",
              orElse: () => Effect.fail(new NotReady({ status: 0 })),
            }),
            Effect.flatMap((res) =>
              res.status === 200
                ? res.json.pipe(Effect.mapError(() => new NotReady({ status: res.status })))
                : Effect.fail(new NotReady({ status: res.status })),
            ),
            Effect.retry({
              while: (e) =>
                e._tag === "HttpClientError" ||
                (e._tag === "NotReady" &&
                  (e.status === 0 || e.status === 404 || e.status === 502 || e.status === 503)),
              schedule: Schedule.exponential("500 millis").pipe(
                Schedule.upTo({ duration: "45 seconds" }),
              ),
              times: 10,
            }),
          );

        const ping = (yield* get("/ping")) as { ok?: boolean };
        expect(ping.ok).toEqual(true);

        const health = (yield* get("/health")) as { rows?: unknown };
        expect(firstOk(health.rows)).toEqual(1);

        const rows = yield* selectOne(out.publicConnectionUri);
        expect(firstOk(rows)).toEqual(1);
      }).pipe(logLevel),
      { timeout: 120_000 },
    );
  },
);

inPartition.skipIf(!!process.env.FAST)(
  "pointInTimeRecovery, backups, and volumeSizeMB on mysql read back from Railway, and disabling pointInTimeRecovery removes the archive bucket",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { project, environment } = yield* sharedPartition;

      const program = (props: {
        pointInTimeRecovery?: boolean;
        backups?: ReadonlyArray<Railway.MySQLBackupSchedule>;
        volumeSizeMB?: number;
      }) =>
        Effect.gen(function* () {
          const db = yield* Railway.MySQL("Extras", { project, environment, ...props });
          return { db };
        });

      const pitrGroups = projectGroups(project.projectId, (group) => ({
        id: group.id,
        name: group.name,
      })).pipe(Effect.map((groups) => groups.filter((group) => group.name === "MySQL PITR")));
      const groupsBefore = (yield* pitrGroups).map((group) => group.id);

      const on = yield* stack.deploy(
        program({ pointInTimeRecovery: true, backups: ["daily", "weekly"] }),
      );
      const kinds = [...(yield* readBackupKinds(on.db.volumeInstanceId))].sort();
      expect(kinds).toEqual(["DAILY", "WEEKLY"]);

      const archived = Object.keys(
        yield* readServiceVariables(on.db.projectId, on.db.environmentId, on.db.serviceId),
      ).filter((name) => name.startsWith("BINLOG_ARCHIVE_"));
      expect(archived.length).toBeGreaterThan(0);

      const estimate = yield* DateTime.now.pipe(
        Effect.flatMap((now) => readPitrEstimate(on.db.volumeInstanceId, DateTime.formatIso(now))),
        Effect.repeat({
          until: (row) => row !== null,
          schedule: Schedule.spaced("3 seconds"),
          times: 10,
        }),
      );
      expect(estimate).not.toBeNull();
      expect(on.db.pointInTimeRecoveryBucketId).toBeDefined();
      const bucketId = on.db.pointInTimeRecoveryBucketId!;
      const madeGroups = (yield* pitrGroups)
        .map((group) => group.id)
        .filter((id) => !groupsBefore.includes(id));
      expect(madeGroups.length).toBeGreaterThan(0);

      const { sizeMB } = yield* readVolumeInstance(on.db.volumeInstanceId);
      const { limit } = yield* readPlanLimit(on.db.projectId);
      const maxSizeMB = (limit as { volumes?: { maxSizeMB?: unknown } } | null)?.volumes?.maxSizeMB;
      assert(typeof maxSizeMB === "number", "the project's plan reports volumes.maxSizeMB");
      const grown = Math.min(maxSizeMB, sizeMB * 2);
      assert(grown > sizeMB, "the plan allows a larger volume than the template's default");

      const keepPitrPlan = yield* stack.plan(
        program({ pointInTimeRecovery: true, backups: ["daily", "weekly"], volumeSizeMB: grown }),
      );
      expect(keepPitrPlan.resources.Extras?.action).toEqual("update");
      if (keepPitrPlan.resources.Extras?.action === "update") {
        expect(keepPitrPlan.resources.Extras.deletes).toBeUndefined();
      }
      const offPitrPlan = yield* stack.plan(
        program({ pointInTimeRecovery: false, backups: [], volumeSizeMB: grown }),
      );
      expect(offPitrPlan.resources.Extras).toMatchObject({
        action: "update",
        deletes: [{ name: `binlog archive bucket ${bucketId}`, type: "Railway.Bucket" }],
      });

      const off = yield* stack.deploy(
        program({ pointInTimeRecovery: false, backups: [], volumeSizeMB: grown }),
      );
      expect({
        serviceId: off.db.serviceId,
        kinds: yield* readBackupKinds(on.db.volumeInstanceId),
        sizeMB: (yield* readVolumeInstance(on.db.volumeInstanceId)).sizeMB,
        archived: Object.keys(
          yield* readServiceVariables(off.db.projectId, off.db.environmentId, off.db.serviceId),
        ).filter((name) => name.startsWith("BINLOG_ARCHIVE_")),
        bucket: yield* waitUntilBucketGone(off.db.environmentId, off.db.projectId, bucketId),
        groups: (yield* pitrGroups).filter((group) => madeGroups.includes(group.id)),
      }).toEqual({
        serviceId: on.db.serviceId,
        kinds: [],
        sizeMB: grown,
        archived: [],
        bucket: "gone",
        groups: [],
      });

      const shrink = yield* Effect.result(
        stack.deploy(program({ pointInTimeRecovery: false, backups: [], volumeSizeMB: sizeMB })),
      );
      expect({
        failure: Result.isFailure(shrink) ? shrink.failure : "succeeded",
        sizeMB: (yield* readVolumeInstance(on.db.volumeInstanceId)).sizeMB,
      }).toMatchObject({
        failure: {
          _tag: "Railway.MySQLVolumeSizeCannotShrink",
          sizeMB: grown,
          desiredMB: sizeMB,
        },
        sizeMB: grown,
      });

      yield* stack.destroy();
      expect(yield* waitUntilServiceGone(on.db.serviceId)).toEqual("gone");
      expect(yield* waitUntilVolumeGone(on.db.volumeInstanceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:mysql",
      "provider:railway:bucket",
      "provider:railway:project",
      "provider:railway:volume",
      "live",
    ],
    timeout: 600_000,
  },
);

inPartition.skipIf(!!process.env.FAST)(
  "converting mysql to highAvailability and back keeps its rows and leaves no members, volumes or groups",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (highAvailability: boolean) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const db = yield* Railway.MySQL("Clustered", {
            project,
            environment,
            public: true,
            highAvailability,
          });
          return { db };
        });

      const standalone = (yield* stack.deploy(program(false))).db;
      const { environmentId, projectId, serviceId } = standalone;
      expect(yield* keptMarkers(standalone.publicConnectionUri, true)).toContain("kept");
      const groupsBefore = (yield* childrenOf(environmentId, serviceId)).groupIds;

      const clustered = (yield* stack.deploy(program(true))).db;
      const members = yield* childrenOf(environmentId, serviceId);
      expect({
        sameService: clustered.serviceId === serviceId,
        hasReplicas: members.roles.includes("replica"),
        hasProxy: members.roles.includes("edge"),
        image: (yield* readServiceInstance(environmentId, serviceId)).image,
        rowsKept: (yield* keptMarkers(clustered.publicConnectionUri, false)).includes("kept"),
      }).toMatchObject({
        sameService: true,
        hasReplicas: true,
        hasProxy: true,
        image: expect.stringMatching(/:\d+\.\d+/),
        rowsKept: true,
      });
      const memberNames = yield* Effect.forEach(members.ids, (id) =>
        distilled(readService(id)).pipe(Effect.map((service) => service.name)),
      );
      expect(new Set(memberNames).size).toEqual(memberNames.length);
      const clusterGroups = members.groupIds.filter((id) => !groupsBefore.includes(id));
      const provider = yield* Provider.findProvider(Railway.MySQL);
      const listed = (yield* provider.list()).map((row) => row.serviceId);
      expect({
        root: listed.includes(serviceId),
        members: members.ids.filter((id) => listed.includes(id)),
      }).toEqual({ root: true, members: [] });

      assert(clustered.highAvailability !== undefined);
      const keepHaPlan = yield* stack.plan(program(true));
      expect(keepHaPlan.resources.Clustered?.action).toEqual("noop");
      const offHaPlan = yield* stack.plan(program(false));
      expect(offHaPlan.resources.Clustered).toMatchObject({
        action: "update",
        deletes: [
          { name: clustered.highAvailability.proxyServiceId, type: "Railway.Service" },
          ...clustered.highAvailability.replicaServiceIds.map((id) => ({
            name: id,
            type: "Railway.Service",
          })),
          ...clustered.highAvailability.volumeIds.map((id) => ({
            name: id,
            type: "Railway.Volume",
          })),
        ],
      });

      const reverted = (yield* stack.deploy(program(false))).db;
      expect((yield* keptMarkers(reverted.publicConnectionUri, false)).includes("kept")).toEqual(
        true,
      );
      const gone = yield* Effect.forEach(members.ids, (id) => waitUntilServiceGone(id));
      const leftVolumes = (yield* distilled(
        readEnvironmentVolumes(environmentId, projectId),
      )).filter((row) => members.volumeIds.includes(row.volumeId) && row.deletedAt == null);
      const liveGroups = yield* Effect.forEach(clusterGroups, (id) => groupLive(environmentId, id));
      expect({
        members: gone.filter((status) => status !== "gone").length,
        leftVolumes,
        clusterGroups: clusterGroups.length > 0,
        liveGroups: liveGroups.filter(Boolean).length,
        children: (yield* childrenOf(environmentId, serviceId)).ids,
      }).toEqual({
        members: 0,
        leftVolumes: [],
        clusterGroups: true,
        liveGroups: 0,
        children: [],
      });

      yield* stack.destroy();
      expect(yield* waitUntilServiceGone(serviceId)).toEqual("gone");
      expect(yield* waitUntilVolumeGone(standalone.volumeInstanceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:mysql",
      "provider:railway:projectenvironment",
      "live",
    ],
    // Covers MySQL image pin, Group Replication HA conversion, revert, and cleanup deploys.
    timeout: 1_200_000,
  },
);

inPartition(
  "a mysql made by an earlier alchemy provider fails with the migration error and is left as it was",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const NAME = testName("mysql-earlier");
      const IMAGE = "mysql:9";

      const { project, environment } = yield* sharedPartition;
      const handMadeId = (yield* distilled(
        createMysqlService({
          projectId: project.projectId,
          environmentId: environment.environmentId,
          name: NAME,
          image: IMAGE,
          variables: { MYSQL_ROOT_PASSWORD: "earlier-provider-pw", MYSQL_DATABASE: "railway" },
        }),
      )).id;

      const observed = yield* Effect.gen(function* () {
        const attempt = yield* Effect.result(
          stack.deploy(
            Effect.gen(function* () {
              const { project, environment } = yield* sharedPartition;
              const db = yield* Railway.MySQL("Earlier", { project, environment, name: NAME }).pipe(
                adopt(true),
              );
              return { db };
            }),
          ),
        );
        const service = yield* distilled(readService(handMadeId));
        const result = {
          failure: Result.isFailure(attempt) ? attempt.failure : "succeeded",
          service: { id: service.id, name: service.name, deletedAt: service.deletedAt },
          image: (yield* distilled(readServiceInstance(environment.environmentId, handMadeId)))
            .image,
        };

        yield* stack.destroy();
        return result;
      }).pipe(
        Effect.ensuring(
          distilled(
            waitForPatches(environment.environmentId).pipe(
              Effect.andThen(deleteService(handMadeId)),
            ),
          ).pipe(Effect.ignore),
        ),
      );
      expect(yield* waitUntilServiceGone(handMadeId)).toEqual("gone");
      expect(observed).toMatchObject({
        failure: {
          _tag: "Railway.MySQLTemplateMismatch",
          serviceId: handMadeId,
          resourceName: NAME,
        },
        service: { id: handMadeId, name: NAME, deletedAt: null },
        image: IMAGE,
      });
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: ["provider:railway", "provider:railway:mysql", "live"],
    timeout: 240_000,
  },
);

const mysqlRows = <A extends object>(uri: Redacted.Redacted<string>, statement: string) =>
  Effect.gen(function* () {
    const sql = yield* MysqlClient.MysqlClient;
    return yield* sql.unsafe<A>(statement);
  }).pipe(
    Effect.provide(
      MysqlClient.layer({ url: uri, maxConnections: 1, poolConfig: { connectTimeout: 5_000 } }),
    ),
    Effect.timeout("10 seconds"),
    Effect.retry({ schedule: Schedule.spaced("3 seconds"), times: 10 }),
  );

/** The `runs` rows the migration files inserted and the file names the database records as applied. */
const mysqlApplied = (db: Railway.MySQL["Attributes"]) =>
  Effect.gen(function* () {
    const sql = yield* MysqlClient.MysqlClient;
    const runs = yield* sql.unsafe<{ file: string }>("SELECT file FROM runs ORDER BY file");
    const recorded = yield* sql.unsafe<{ name: string }>(
      `SELECT name FROM \`${db.migrationsTable}\` ORDER BY name`,
    );
    return {
      runs: runs.map((row) => row.file),
      recorded: recorded.map((row) => row.name),
    };
  }).pipe(
    Effect.provide(
      MysqlClient.layer({
        url: db.publicConnectionUri,
        maxConnections: 1,
        poolConfig: { connectTimeout: 5_000 },
      }),
    ),
    Effect.timeout("10 seconds"),
    Effect.retry({ schedule: Schedule.spaced("3 seconds"), times: 10 }),
  );

const migratedMySQL = (props: { migrations?: string; importFiles?: string[]; public?: boolean }) =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const db = yield* Railway.MySQL("Migrated", { project, environment, ...props });
    return { db };
  });

inPartition(
  "mysql migrations and import files apply in order, rerun only changed files, and stop on a failing statement",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped({ prefix: "railway-mysql-migrations-" });
      const seedDir = yield* fs.makeTempDirectoryScoped({ prefix: "railway-mysql-seed-" });
      const seed = path.join(seedDir, "seed.sql");
      yield* fs.writeFileString(
        path.join(dir, "0001_runs.sql"),
        "CREATE TABLE runs (file varchar(16) NOT NULL);\nINSERT INTO runs VALUES ('0001');\n",
      );
      yield* fs.writeFileString(seed, "INSERT INTO runs VALUES ('seed');\n");
      const program = migratedMySQL({ migrations: dir, importFiles: [seed], public: true });

      const created = yield* stack.deploy(program);
      expect(yield* mysqlApplied(created.db)).toEqual({
        runs: ["0001", "seed"],
        recorded: ["0001_runs.sql"],
      });
      yield* expectSettled(stack, program);

      const unchanged = yield* stack.deploy(program);
      expect(yield* mysqlApplied(unchanged.db)).toEqual({
        runs: ["0001", "seed"],
        recorded: ["0001_runs.sql"],
      });

      yield* fs.writeFileString(
        path.join(dir, "0002_more.sql"),
        "INSERT INTO runs VALUES ('0002');\n",
      );
      expect((yield* stack.plan(program)).resources.Migrated?.action).toEqual("update");
      const updated = yield* stack.deploy(program);
      expect({
        serviceId: updated.db.serviceId,
        ...(yield* mysqlApplied(updated.db)),
      }).toEqual({
        serviceId: created.db.serviceId,
        runs: ["0001", "0002", "seed"],
        recorded: ["0001_runs.sql", "0002_more.sql"],
      });
      yield* expectSettled(stack, program);

      yield* fs.writeFileString(seed, "INSERT INTO runs VALUES ('seed-2');\n");
      expect((yield* stack.plan(program)).resources.Migrated?.action).toEqual("update");
      const reseeded = yield* stack.deploy(program);
      expect(yield* mysqlApplied(reseeded.db)).toEqual({
        runs: ["0001", "0002", "seed", "seed-2"],
        recorded: ["0001_runs.sql", "0002_more.sql"],
      });
      yield* expectSettled(stack, program);

      yield* fs.writeFileString(
        path.join(dir, "0003_fails.sql"),
        "CREATE TABLE half (id int);\nSELECT * FROM missing_table;\nCREATE TABLE after_fail (id int);\n",
      );
      const failed = yield* stack.deploy(program).pipe(Effect.flip);
      const tables = yield* mysqlRows<{ name: string }>(
        created.db.publicConnectionUri,
        "SELECT table_name AS name FROM information_schema.tables WHERE table_schema = database() AND table_name IN ('runs', 'half', 'after_fail') ORDER BY table_name",
      );
      expect({
        error: failed._tag,
        tables: tables.map((row) => row.name),
        ...(yield* mysqlApplied(created.db)),
      }).toEqual({
        error: "MigrationError",
        tables: ["half", "runs"],
        runs: ["0001", "0002", "seed", "seed-2"],
        recorded: ["0001_runs.sql", "0002_more.sql"],
      });

      yield* stack.destroy();
      expect(yield* waitUntilServiceGone(created.db.serviceId)).toEqual("gone");
      expect(yield* waitUntilVolumeGone(created.db.volumeInstanceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:mysql",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 360_000,
  },
);

inPartition(
  "mysql migrations or import files without public fail before anything is created",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped({ prefix: "railway-mysql-migrations-" });
      yield* fs.writeFileString(path.join(dir, "0001_runs.sql"), "CREATE TABLE runs (id int);\n");
      const { project, environment } = yield* sharedPartition;

      const refused = yield* stack.deploy(migratedMySQL({ migrations: dir })).pipe(Effect.flip);
      const refusedImports = yield* stack
        .deploy(migratedMySQL({ importFiles: [path.join(dir, "0001_runs.sql")] }))
        .pipe(Effect.flip);
      const contents = yield* readPartitionContents(environment.environmentId, project.projectId);
      expect({
        errors: [refused._tag, refusedImports._tag],
        left: partitionLeftovers(contents),
      }).toEqual({
        errors: ["Railway.MySQLMigrationsNeedPublic", "Railway.MySQLMigrationsNeedPublic"],
        left: [],
      });
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:mysql",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 180_000,
  },
);

inPartition(
  "mysql applies Drizzle.Schema migrations on deploy and updates in place on schema changes",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      // Stage inside the workspace so dynamic import() resolves drizzle-orm/mysql-core.
      const cwd = yield* Effect.sync(() => process.cwd());
      const tempParent = path.join(cwd, ".alchemy", "tmp");
      yield* fs.makeDirectory(tempParent, { recursive: true });
      const root = yield* fs.makeTempDirectoryScoped({
        directory: tempParent,
        prefix: "railway-mysql-drizzle-",
      });
      const out = path.join(root, "migrations");
      const v1Path = path.join(root, "schema-v1.ts");
      const v2Path = path.join(root, "schema-v2.ts");
      yield* fs.writeFileString(
        v1Path,
        `import { int, mysqlTable, varchar } from "drizzle-orm/mysql-core";
export const items = mysqlTable("items", {
  id: int("id").primaryKey(),
  label: varchar("label", { length: 255 }).notNull(),
});
`,
      );
      yield* fs.writeFileString(
        v2Path,
        `import { int, mysqlTable, varchar } from "drizzle-orm/mysql-core";
export const items = mysqlTable("items", {
  id: int("id").primaryKey(),
  label: varchar("label", { length: 255 }).notNull(),
  notes: varchar("notes", { length: 255 }),
});
`,
      );
      const deployWith = (schema: string) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const generated = yield* Drizzle.Schema("Schema", {
            schema,
            out,
            dialect: "mysql",
          });
          const db = yield* Railway.MySQL("DrizzleMigrated", {
            project,
            environment,
            public: true,
            migrations: generated,
          });
          return { db };
        });

      const created = yield* stack.deploy(deployWith(v1Path));
      const historyAfterV1 = yield* mysqlRows<{ name: string }>(
        created.db.publicConnectionUri,
        "SELECT name FROM __alchemy_migrations ORDER BY name",
      );
      expect(historyAfterV1).toHaveLength(1);
      yield* mysqlRows(
        created.db.publicConnectionUri,
        "INSERT INTO items (id, label) VALUES (1, 'first')",
      );

      const updated = yield* stack.deploy(deployWith(v2Path));
      const historyAfterV2 = yield* mysqlRows<{ name: string }>(
        updated.db.publicConnectionUri,
        "SELECT name FROM __alchemy_migrations ORDER BY name",
      );
      const rows = yield* mysqlRows<{ id: number; label: string; notes: string | null }>(
        updated.db.publicConnectionUri,
        "SELECT id, label, notes FROM items ORDER BY id",
      );
      expect({
        sameService: updated.db.serviceId === created.db.serviceId,
        migrations: historyAfterV2.length,
        rows,
      }).toEqual({
        sameService: true,
        migrations: 2,
        rows: [{ id: 1, label: "first", notes: null }],
      });

      yield* stack.destroy();
      expect(yield* waitUntilServiceGone(created.db.serviceId)).toEqual("gone");
      expect(yield* waitUntilVolumeGone(created.db.volumeInstanceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:mysql",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 360_000,
  },
);

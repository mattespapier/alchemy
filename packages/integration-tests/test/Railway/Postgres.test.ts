import { randomBytes } from "node:crypto";
import * as Drizzle from "@alchemy.run/drizzle";
import * as Railway from "@alchemy.run/railway";
import { RailwayAuth } from "@alchemy.run/railway/AuthProvider";
import { fromAuthProvider } from "@alchemy.run/railway/Credentials";
import { serviceImageUpdates } from "@alchemy.run/railway/ServiceImageUpdates";
import { resolveConnectionOptions } from "@alchemy.run/sql/PostgresTls";
import { assert, describe, expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { GraphQLLive, Railway as RailwayApi } from "@distilled.cloud/railway";
import * as PgClient from "@effect/sql-pg/PgClient";
import * as Alchemy from "alchemy";
import { adopt } from "alchemy/AdoptPolicy";
import * as Drift from "alchemy/Drift";
import * as Provider from "alchemy/Provider";
import * as RemovalPolicy from "alchemy/RemovalPolicy";
import { State } from "alchemy/State/State";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as HttpClient from "effect/http/HttpClient";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Redacted from "effect/Redacted";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import { testName } from "../names.ts";
import { childrenOf, readBackupKinds, readTemplateId } from "./databaseQueries.ts";
import { expectSettled } from "./expectSettled.ts";
import { PostgresFn } from "./fixtures/async-postgres-fn.ts";
import PostgresApi, { Db, Site } from "./fixtures/postgres-api.ts";
import { expectFound } from "./lookup.ts";
import { partitionLeftovers, readPartitionContents } from "./partitionLeftovers.ts";
import { environmentCreate, makeRailwayPartitionTest, makeRailwayTest } from "./railwayTest.ts";
import { expectSealedRow, writeLegacyRow, type ConnectionUri } from "./redactedState.ts";
import { placedRegions, volumeRegion } from "./regionPlacement.ts";
import {
  deleteService,
  readPrivateDomain,
  readRenderedServiceVariables as readRenderedVariables,
  readServiceDeletedAt,
  waitUntilInstanceGone,
} from "./serviceQueries.ts";
import { suitePartition, suiteProject } from "./suiteProject.ts";
import { readVariables as readServiceVariables } from "./variableQueries.ts";
import { waitUntilVolumeGone } from "./waitUntilVolumeGone.ts";

const {
  test,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest(
  { providers: Layer.mergeAll(Railway.providers(), Drizzle.providers()) },
  "Postgres",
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

const showsSecret = (value: unknown, secret: string): boolean =>
  secret.length > 0 && (JSON.stringify(value) ?? "").includes(secret);

const pgLayer = (uri: Redacted.Redacted<string>) =>
  PgClient.layer({
    ...resolveConnectionOptions(uri, { rejectUnauthorized: false }),
    // Bound each attempt so the retry schedule (not a hung socket) owns
    // the readiness budget.
    connectTimeout: "10 seconds",
  });

const selectOne = Effect.fn(
  function* (_uri: Redacted.Redacted<string>) {
    const sql = yield* PgClient.PgClient;
    return yield* sql`select 1 as ok`;
  },
  (effect, uri) =>
    effect.pipe(
      Effect.provide(pgLayer(uri)),
      // Allow the new database and TCP proxy to become ready. Ten retries
      // bound backoff to 50 seconds; each connection attempt also has a timeout.
      Effect.retry({ schedule: Schedule.spaced("5 seconds"), times: 10 }),
    ),
);

const readService = Query.fn((id: string) => {
  const service = RailwayApi.service({ id });
  return {
    id: service.id,
    name: service.name,
    projectId: service.projectId,
    templateId: service.templateId,
    templateServiceId: service.templateServiceId,
    deletedAt: service.deletedAt,
  };
});

const readServiceInstance = Query.fn((environmentId: string, serviceId: string) => {
  const instance = RailwayApi.serviceInstance({ environmentId, serviceId });
  return { serviceId: instance.serviceId, image: instance.source.image };
});

const POSTGRES_URIS: ReadonlyArray<ConnectionUri> = [
  "connectionUri",
  "publicConnectionUri",
  "directConnectionUri",
  "publicDirectConnectionUri",
];

const readVolumeInstance = Query.fn((id: string) => {
  const volume = RailwayApi.volumeInstance({ id });
  return {
    id: volume.id,
    volumeId: volume.volumeId,
    serviceId: volume.serviceId,
    sizeMB: volume.sizeMB,
    name: volume.volume.name,
  };
});

const renameForeignVolume = Query.fn((volumeId: string, name: string) => ({
  id: RailwayApi.volumeUpdate({ volumeId, input: { name } }).id,
}));

const readPostgresTemplate = Query.fn(() => {
  const template = RailwayApi.template({ code: "postgres" });
  return { id: template.id, serializedConfig: template.serializedConfig };
});

const deployForeignTemplate = Query.fn(
  (input: {
    templateId: string;
    projectId: string;
    environmentId: string;
    serializedConfig: unknown;
  }) => ({
    workflowId: RailwayApi.templateDeployV2({ input }).workflowId,
  }),
);

const listProjectServices = Query.fn((projectId: string) =>
  RailwayApi.project({ id: projectId })
    .services({ first: 50 })
    .pipe(
      Query.map((service) => ({
        id: service.id,
        name: service.name,
        deletedAt: service.deletedAt,
      })),
    ),
);

const deleteForeignVolume = Query.fn((volumeId: string) => ({
  ok: RailwayApi.volumeDelete({ volumeId }),
}));

const readEnvironmentConfig = Query.fn((id: string) => ({
  config: RailwayApi.environment({ id }).config,
}));

const createService = Query.fn(
  (input: { projectId: string; environmentId: string; name: string }) => ({
    id: RailwayApi.serviceCreate({ input }).id,
  }),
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

const createImageService = Query.fn(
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
        source: { image: input.image },
        variables: Redacted.make(input.variables),
      },
    }).id,
  }),
);

const waitUntilServiceGone = (serviceId: string, times = 8) =>
  readServiceDeletedAt(serviceId).pipe(
    Effect.map((service) => (service.deletedAt != null ? ("gone" as const) : ("found" as const))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed("gone" as const)),
    Effect.repeat({
      schedule: Schedule.spaced("2 seconds"),
      until: (status) => status === "gone",
      times,
    }),
  );

class NotReady extends Data.TaggedError("NotReady")<{ status: number; body?: unknown }> {
  override get message() {
    return this.body === undefined
      ? `status ${this.status}`
      : `status ${this.status}: ${JSON.stringify(this.body)}`;
  }
}

// Deploy the database first, then extend the same stack with its clients.
// Each setup phase gets its own bounded budget; a remote image build no
// longer shares its deadline with database and volume provisioning.
const DatabaseFixtureStack = Alchemy.Stack(
  "RailwayPostgresFixture",
  { providers: Railway.providers(), state: Alchemy.localState() },
  Effect.gen(function* () {
    return yield* Db;
  }),
);

const FixtureStack = Alchemy.Stack(
  "RailwayPostgresFixture",
  { providers: Railway.providers(), state: Alchemy.localState() },
  Effect.gen(function* () {
    const project = yield* Site;
    const db = yield* Db;
    const api = yield* PostgresApi;
    const fn = yield* PostgresFn;
    return {
      projectId: project.projectId,
      environmentId: db.environmentId,
      serviceId: api.serviceId,
      url: api.url,
      dbServiceId: db.serviceId,
      connectionUri: db.connectionUri,
      directConnectionUri: db.directConnectionUri,
      publicConnectionUri: db.publicConnectionUri,
      functionId: fn.serviceId,
      functionUrl: fn.url,
    };
  }),
);

const readEnvironmentVolumes = Query.fn((environmentId: string, projectId: string) =>
  RailwayApi.environment({ id: environmentId, projectId })
    .volumeInstances({ first: 50 })
    .pipe(
      Query.map((instance) => ({
        id: instance.id,
        volumeId: instance.volumeId,
        serviceId: instance.serviceId,
        region: instance.region,
        state: instance.state,
        deletedAt: instance.deletedAt,
      })),
    ),
);

const findVolumeRow = (environmentId: string, projectId: string, volumeId: string) =>
  distilled(readEnvironmentVolumes(environmentId, projectId)).pipe(
    Effect.map((rows) => rows.find((row) => row.volumeId === volumeId && row.deletedAt == null)),
  );

const liveInConfig = (environmentId: string, key: "groups" | "buckets", id: string) =>
  distilled(readEnvironmentConfig(environmentId)).pipe(
    Effect.map(({ config }) => {
      const entry = (config[key] ?? {})[id];
      return entry != null && entry.isDeleted !== true;
    }),
    Effect.repeat({
      schedule: Schedule.spaced("3 seconds"),
      until: (live) => !live,
      times: 20,
    }),
  );

inPartition(
  "deploy postgres from Railway's template, log in, rename, close the proxy, list, and delete",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (props: { public?: boolean; name?: string }) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const db = yield* Railway.Postgres("Db", { project, environment, ...props });
          return { project, environment, db };
        });

      const created = yield* stack.deploy(program({ public: true }));
      yield* expectFound(
        Railway.Postgres.lookup({
          projectId: created.db.projectId,
          environmentId: created.db.environmentId,
          serviceId: created.db.serviceId,
        }),
        created.db,
      );

      const fetched = yield* readService(created.db.serviceId);
      const template = yield* readTemplateId("postgres");
      expect({
        id: fetched.id,
        name: fetched.name,
        projectId: fetched.projectId,
        deletedAt: fetched.deletedAt,
        templateId: fetched.templateId,
        linkedToTemplateService: (fetched.templateServiceId ?? "").length > 0,
      }).toEqual({
        id: created.db.serviceId,
        name: created.db.name,
        projectId: created.project.projectId,
        deletedAt: null,
        templateId: template.id,
        linkedToTemplateService: true,
      });

      const dbVars = yield* readRenderedVariables(
        created.db.projectId,
        created.db.environmentId,
        created.db.serviceId,
      );
      expect({
        user: created.db.user,
        database: created.db.database,
        outputShowsPassword: showsSecret(created.db, dbVars.PGPASSWORD ?? ""),
      }).toEqual({ user: dbVars.PGUSER, database: dbVars.PGDATABASE, outputShowsPassword: false });

      const instance = yield* readServiceInstance(created.db.environmentId, created.db.serviceId);
      expect(created.db.image).toEqual(instance.image);

      const volume = yield* readVolumeInstance(created.db.volumeInstanceId);
      expect({ volumeId: volume.volumeId, serviceId: volume.serviceId }).toEqual({
        volumeId: created.db.volumeId,
        serviceId: created.db.serviceId,
      });

      const proxies = yield* readTcpProxies(created.db.environmentId, created.db.serviceId);
      const liveProxy = proxies.find(
        (proxy) => proxy.deletedAt == null && proxy.syncStatus !== "DELETED",
      );
      expect(liveProxy?.id).toEqual(created.db.tcpProxyId);
      expect(redactedHost(created.db.connectionUri)).toEqual(
        yield* readPrivateDomain(
          created.db.projectId,
          created.db.environmentId,
          created.db.serviceId,
        ),
      );
      expect(redactedHost(created.db.publicConnectionUri)).toEqual(created.db.tcpProxyDomain);
      expect(firstOk(yield* selectOne(created.db.publicConnectionUri))).toEqual(1);

      const provider = yield* Provider.findProvider(Railway.Postgres);
      const listed = yield* provider.list();
      expect(listed.find((row) => row.serviceId === created.db.serviceId)?.name).toEqual(
        created.db.name,
      );

      yield* expectSettled(stack, program({ public: true }));

      const dbPassword = dbVars.PGPASSWORD ?? dbVars.POSTGRES_PASSWORD ?? "";
      expect(dbPassword.length).toBeGreaterThan(0);
      yield* expectSealedRow(stack, "Db", dbPassword, POSTGRES_URIS);

      yield* writeLegacyRow(stack, "Db", dbPassword, ["connectionUri"], POSTGRES_URIS);
      expect((yield* stack.plan(program({ public: true }))).resources.Db?.action).toEqual("update");

      yield* writeLegacyRow(stack, "Db", dbPassword, POSTGRES_URIS, POSTGRES_URIS);
      const upgraded = yield* stack.deploy(program({ public: true }));
      expect(upgraded.db.serviceId).toEqual(created.db.serviceId);
      yield* expectSealedRow(stack, "Db", dbPassword, POSTGRES_URIS);

      const nextName = created.db.name.slice(0, -1) + (created.db.name.endsWith("z") ? "y" : "z");
      const updated = yield* stack.deploy(program({ name: nextName }));
      const proxiesAfter = yield* readTcpProxies(updated.db.environmentId, updated.db.serviceId);
      expect({
        serviceId: updated.db.serviceId,
        volumeId: updated.db.volumeId,
        name: (yield* readService(updated.db.serviceId)).name,
        tcpProxyId: updated.db.tcpProxyId,
        liveProxies: proxiesAfter.filter(
          (proxy) => proxy.deletedAt == null && proxy.syncStatus !== "DELETED",
        ),
      }).toEqual({
        serviceId: created.db.serviceId,
        volumeId: created.db.volumeId,
        name: nextName,
        tcpProxyId: undefined,
        liveProxies: [],
      });
      yield* expectSealedRow(stack, "Db", dbPassword, POSTGRES_URIS);

      yield* stack.destroy();
      expect(yield* waitUntilServiceGone(created.db.serviceId)).toEqual("gone");
      expect(yield* waitUntilVolumeGone(created.db.volumeInstanceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:postgres",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 420_000,
  },
);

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
      // A fresh Function URL and a restarting Postgres both answer errors for a while.
      Effect.retry({
        while: (e) => e._tag === "HttpClientError" || e._tag === "NotReady",
        schedule: Schedule.spaced("5 seconds"),
        times: 8,
      }),
    );
  });

const uriPassword = (uri: Redacted.Redacted<string>): string | undefined => {
  const raw = /^\w+:\/\/[^:]+:([^@]+)@/.exec(Redacted.value(uri))?.[1];
  return raw === undefined ? undefined : decodeURIComponent(raw);
};

// Slow: Railway migrates the volume between regions while a Function holds the database.
inPartition.skipIf(!!process.env.FAST)(
  "place, rotate the password of, move, and protect a postgres",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      // With `moved`, the Postgres goes to an environment the same deploy creates, so its
      // environment id is still unknown when the plan is made.
      const program = (options: {
        region: string;
        passwordRotation?: number;
        protect?: boolean;
        moved?: boolean;
      }) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const target = options.moved
            ? yield* Railway.Environment("Target", { project })
            : environment;
          const db = yield* Railway.Postgres("Moving", {
            project,
            environment: target,
            region: options.region,
            public: false,
            passwordRotation: options.passwordRotation,
          }).pipe(RemovalPolicy.protect(options.protect ?? false));
          const probe = yield* Railway.Function("MovingProbe", {
            project,
            environment: target,
            main: `${import.meta.dirname}/fixtures/region-move.ts`,
            env: { DATABASE_URL: db.connectionUri },
            build: { install: ["pg"] },
          });
          return { db, url: probe.url };
        });

      const region = "europe-west4-drams3a";
      const moved = "us-east4-eqdc4a";

      const created = yield* stack.deploy(program({ region }));
      expect(created.db.region).toEqual(region);
      expect(yield* placedRegions(created.db)).toEqual([region]);
      expect(yield* volumeRegion(created.db.volumeInstanceId)).toEqual(region);
      expect(created.url).toEqual(expect.any(String));
      const url = created.url!;
      expect(yield* markers(url, "/write?marker=before-rotation")).toEqual(["before-rotation"]);

      yield* expectSettled(stack, program({ region }));

      const move = yield* stack.plan(program({ region: moved }));
      expect(move.resources.Moving?.action).toEqual("update");

      const before = uriPassword(created.db.connectionUri);
      expect(before?.length ?? 0).toBeGreaterThan(0);
      const movingRow = Effect.gen(function* () {
        const stateService = yield* State;
        const state = yield* stateService;
        const address = { stack: stack.name, stage: stack.stage, fqn: "Moving" };
        return { state, address, stored: yield* state.get(address) };
      }).pipe(Effect.provide(stack.state));
      const unrotated = (yield* movingRow).stored;

      const plan = yield* stack.plan(program({ region, passwordRotation: 1 }));
      expect(plan.resources.Moving?.action).toEqual("update");

      const rotated = yield* stack.deploy(program({ region, passwordRotation: 1 }));
      const after = uriPassword(rotated.db.connectionUri);
      const vars = yield* readRenderedVariables(
        rotated.db.projectId,
        rotated.db.environmentId,
        rotated.db.serviceId,
      );
      expect({
        sameService: rotated.db.serviceId === created.db.serviceId,
        sameVolume: rotated.db.volumeId === created.db.volumeId,
        newPassword: after !== undefined && after.length > 0 && after !== before,
        variableHoldsNewPassword: vars.PGPASSWORD === after,
        secretKeptOutOfAttributes: !showsSecret(rotated.db, after ?? ""),
      }).toEqual({
        sameService: true,
        sameVolume: true,
        newPassword: true,
        variableHoldsNewPassword: true,
        secretKeptOutOfAttributes: true,
      });
      expect(yield* markers(rotated.url!, "/read")).toEqual(["before-rotation"]);

      // A deploy that fails after Railway rotates keeps the row from before the rotation. Its
      // retry must not rotate a second time.
      yield* Effect.gen(function* () {
        const { state, address } = yield* movingRow;
        if (unrotated === undefined) {
          return yield* Effect.die(new Error("Expected a deployed Postgres row"));
        }
        yield* state.set({ ...address, value: unrotated });
      }).pipe(Effect.provide(stack.state));
      const retried = yield* stack.deploy(program({ region, passwordRotation: 1 }));
      const retriedVars = yield* readRenderedVariables(
        retried.db.projectId,
        retried.db.environmentId,
        retried.db.serviceId,
      );
      expect({
        uri: uriPassword(retried.db.connectionUri) === after,
        variable: retriedVars.PGPASSWORD === after,
      }).toEqual({ uri: true, variable: true });

      const settledRotation = yield* stack.plan(program({ region, passwordRotation: 1 }));
      expect(settledRotation.resources.Moving?.action).toEqual("noop");

      expect(yield* markers(retried.url!, "/write?marker=before-move")).toEqual([
        "before-move",
        "before-rotation",
      ]);

      const movePlan = yield* stack.plan(program({ region: moved, passwordRotation: 1 }));
      expect(movePlan.resources.Moving?.action).toEqual("update");

      const redeployed = yield* stack.deploy(program({ region: moved, passwordRotation: 1 }));
      expect(redeployed.db.serviceId).toEqual(created.db.serviceId);
      expect(redeployed.db.volumeId).toEqual(created.db.volumeId);
      expect(redeployed.db.region).toEqual(moved);
      expect(yield* placedRegions(redeployed.db)).toEqual([moved]);
      expect(yield* volumeRegion(redeployed.db.volumeInstanceId)).toEqual(moved);
      expect(yield* markers(url, "/read")).toEqual(["before-move", "before-rotation"]);

      const settled = yield* stack.plan(program({ region: moved, passwordRotation: 1 }));
      expect(settled.resources.Moving?.action).toEqual("noop");

      let isProtected = true;
      yield* Effect.gen(function* () {
        yield* stack.deploy(program({ region: moved, passwordRotation: 1, protect: true }));
        const outcome = yield* stack
          .plan(program({ region: moved, passwordRotation: 1, protect: true, moved: true }))
          .pipe(
            Effect.map((plan) => ({ planned: plan.resources.Moving?.action })),
            Effect.catchIf(
              (error): error is RemovalPolicy.ProtectedResource =>
                error instanceof RemovalPolicy.ProtectedResource,
              (error) => Effect.succeed({ refused: error.resources }),
            ),
          );
        expect(outcome).toEqual({ refused: [{ fqn: "Moving", action: "replace" }] });
        yield* stack.deploy(program({ region: moved, passwordRotation: 1, protect: false }));
        isProtected = false;
      }).pipe(
        Effect.ensuring(
          Effect.suspend(() =>
            isProtected
              ? stack
                  .deploy(program({ region: moved, passwordRotation: 1, protect: false }))
                  .pipe(Effect.ignore)
              : Effect.void,
          ),
        ),
      );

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
      "provider:railway:postgres",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 900_000,
  },
);

// Runtime fixture failures must not prevent the independent resource lifecycle test.
describe.skipIf(!!process.env.FAST)(
  "ConnectPostgres runtime integrations",
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:postgres",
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

    beforeAll(deploy(DatabaseFixtureStack), { timeout: 300_000 });
    const fixture = beforeAll(deploy(FixtureStack), { timeout: 300_000 });
    afterAll.skipIf(!!process.env.NO_DESTROY)(destroy(FixtureStack), { timeout: 240_000 });

    test(
      "a Service connects and SELECTs through ConnectPostgres",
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
        expect((vars[Railway.DATABASE_URL_SECRET] ?? "").length).toBeGreaterThan(0);

        const dbVars = yield* distilled(
          readRenderedVariables(out.projectId, out.environmentId, out.dbServiceId),
        );
        const password = dbVars.PGPASSWORD ?? "";
        expect({
          connectionUri: redactedHost(out.connectionUri),
          publicConnectionUri: Redacted.isRedacted(out.publicConnectionUri),
          passwordKnown: password.length > 0,
          outputShowsPassword: showsSecret(out, password),
          serviceGetsPlainUri:
            Redacted.isRedacted(out.connectionUri) &&
            vars[Railway.DATABASE_URL_SECRET] === Redacted.value(out.connectionUri),
        }).toEqual({
          connectionUri: expect.stringContaining(".railway.internal"),
          publicConnectionUri: true,
          passwordKnown: true,
          outputShowsPassword: false,
          serviceGetsPlainUri: true,
        });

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

    test(
      "an async Function SELECTs through env.DATABASE_URL",
      Effect.gen(function* () {
        const out = yield* fixture;
        expect(out.functionId).toEqual(expect.any(String));
        expect(out.functionUrl).toEqual(expect.any(String));
        expect(out.functionUrl).toContain("up.railway.app");

        const vars = yield* distilled(
          readServiceVariables(out.projectId, out.environmentId, out.functionId),
        );
        expect((vars[Railway.DATABASE_URL_SECRET] ?? "").length).toBeGreaterThan(0);
        expect(
          Redacted.isRedacted(out.connectionUri) &&
            vars[Railway.DATABASE_URL_SECRET] === Redacted.value(out.connectionUri),
        ).toEqual(true);

        const client = yield* HttpClient.HttpClient;
        const get = (path: string) =>
          client.get(`${out.functionUrl}${path}`).pipe(
            Effect.timeoutOrElse({
              duration: "8 seconds",
              orElse: () => Effect.fail(new NotReady({ status: 0 })),
            }),
            Effect.flatMap((res) =>
              res.status === 200
                ? res.json.pipe(Effect.mapError(() => new NotReady({ status: res.status })))
                : res.text.pipe(
                    Effect.catch(() => Effect.succeed("")),
                    Effect.flatMap((body) =>
                      Effect.fail(new NotReady({ status: res.status, body })),
                    ),
                  ),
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

        const health = (yield* get("/")) as { rows?: unknown };
        expect(firstOk(health.rows)).toEqual(1);
      }).pipe(logLevel),
      { timeout: 120_000 },
    );
  },
);

test.provider(
  "a postgres create Railway refuses fails with Railway's reason",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      // Concurrent runs claim the name in the shared suite project.
      const refusedName = `${testName("refused-postgres")}-`.padEnd(300, "a");
      const refused = yield* stack
        .deploy(
          Effect.gen(function* () {
            const project = yield* suiteProject;
            return yield* Railway.Postgres("Refused", { project, name: refusedName });
          }),
        )
        .pipe(Effect.flip);
      expect(refused.message).toContain("Invalid service name");

      yield* stack.destroy();
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:postgres",
      "provider:railway:service",
      "live",
    ],
    timeout: 120_000,
  },
);

const forkMarkers = Effect.fn(
  function* (_uri: Redacted.Redacted<string>, write: boolean) {
    const sql = yield* PgClient.PgClient;
    yield* sql`create table if not exists alchemy_fork_marker (v text)`;
    if (write) yield* sql`insert into alchemy_fork_marker values ('kept')`;
    const rows = yield* sql<{ v: string }>`select v from alchemy_fork_marker`;
    return rows.map((row) => row.v);
  },
  (effect, uri) =>
    effect.pipe(
      Effect.provide(
        PgClient.layer({
          ...resolveConnectionOptions(uri, { rejectUnauthorized: false }),
          connectTimeout: "10 seconds",
        }),
      ),
      Effect.retry({ schedule: Schedule.spaced("5 seconds"), times: 10 }),
    ),
);

// `volumeDelete` drops the volume from every environment, the source's copy included.
test.provider(
  "removing a postgres from a fork keeps the source's volume, and a read reports missing after its instance or its service is deleted outside alchemy",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (stage: "source" | "fork" | "forkRemoved" | "refork") =>
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const db = yield* Railway.Postgres("Source", {
            project,
            environment,
            public: true,
          });
          if (stage === "source") return { db, fork: undefined, forkDb: undefined };
          const fork = yield* Railway.Environment("Fork", {
            project,
            sourceEnvironmentId: environment.environmentId,
          });
          if (stage === "refork") {
            const refork = yield* Railway.Environment("Refork", {
              project,
              sourceEnvironmentId: environment.environmentId,
            });
            const forkDb = yield* Railway.Postgres("ReforkDb", {
              project,
              environment: refork,
              name: db.name,
              public: false,
            });
            return { db, fork: refork, forkDb };
          }
          const forkDb =
            stage === "fork"
              ? yield* Railway.Postgres("ForkDb", {
                  project,
                  environment: fork,
                  name: db.name,
                  public: false,
                })
              : undefined;
          return { db, fork, forkDb };
        });

      const source = yield* stack.deploy(program("source"));
      const { projectId, environmentId, serviceId, volumeId, name } = source.db;
      expect(yield* forkMarkers(source.db.publicConnectionUri, true)).toContain("kept");

      const forked = yield* stack.deploy(program("fork"));
      assert(forked.fork !== undefined && forked.forkDb !== undefined);
      const forkEnvironmentId = forked.fork.environmentId;
      expect({
        forkServiceId: forked.forkDb.serviceId,
        forkEnvironmentId: forked.forkDb.environmentId,
        forkVolumeId: forked.forkDb.volumeId,
      }).toEqual({ forkServiceId: serviceId, forkEnvironmentId, forkVolumeId: volumeId });

      yield* stack.deploy(program("forkRemoved"));

      const sourceVolume = yield* findVolumeRow(environmentId, projectId, volumeId);
      const forkVolume = yield* findVolumeRow(forkEnvironmentId, projectId, volumeId).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("2 seconds"),
          until: (row) => row === undefined,
          times: 10,
        }),
      );
      const sourceInstance = yield* distilled(readServiceInstance(environmentId, serviceId));
      expect({
        sourceVolume: { serviceId: sourceVolume?.serviceId, state: sourceVolume?.state },
        forkVolume,
        sourceInstance: sourceInstance.serviceId,
      }).toEqual({
        sourceVolume: { serviceId, state: "READY" },
        forkVolume: undefined,
        sourceInstance: serviceId,
      });
      expect(yield* forkMarkers(source.db.publicConnectionUri, false)).toContain("kept");

      const reforked = yield* stack.deploy(program("refork"));
      assert(reforked.fork !== undefined && reforked.forkDb !== undefined);
      const reforkEnvironmentId = reforked.fork.environmentId;
      expect(reforked.forkDb.serviceId).toEqual(serviceId);

      yield* distilled(deleteService(serviceId, reforkEnvironmentId));
      expect(yield* distilled(waitUntilInstanceGone(reforkEnvironmentId, serviceId))).toEqual(
        "gone",
      );
      const afterInstance = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect({
        forkDb: afterInstance.resources.ReforkDb?.action,
        sourceMissing: afterInstance.resources.Source?.action === "missing",
      }).toEqual({ forkDb: "missing", sourceMissing: false });

      yield* distilled(deleteService(serviceId));
      expect(yield* waitUntilServiceGone(serviceId)).toEqual("gone");
      const twinId = yield* Effect.scoped(
        Effect.gen(function* () {
          const twin = yield* Effect.acquireRelease(
            distilled(createService({ projectId, environmentId, name })).pipe(
              Effect.retry({
                while: (error) => error._tag === "RailwayNameTaken",
                schedule: Schedule.spaced("5 seconds"),
                times: 6,
              }),
            ),
            (service) => distilled(deleteService(service.id)).pipe(Effect.ignore),
          );
          const afterService = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
          expect({
            source: afterService.resources.Source?.action,
            forkDb: afterService.resources.ReforkDb?.action,
          }).toEqual({ source: "missing", forkDb: "missing" });

          yield* stack.deploy(suitePartition);
          const twinNow = yield* distilled(readService(twin.id));
          expect({ name: twinNow.name, deleted: twinNow.deletedAt != null }).toEqual({
            name,
            deleted: false,
          });
          return twin.id;
        }),
      );
      expect(yield* waitUntilServiceGone(twinId)).toEqual("gone");
      yield* stack.destroy();
      expect(yield* waitUntilVolumeGone(source.db.volumeInstanceId)).toEqual("gone");
      expect(yield* waitUntilVolumeGone(reforked.forkDb.volumeInstanceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:postgres",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 600_000,
  },
);

// Cloud test hosts cannot reach the private network, so the pooled and direct URIs log in from
// Functions in the same environment.
inPartition.skipIf(!!process.env.FAST)(
  "pooling puts PgBouncer in front of postgres, the direct URI bypasses it, and turning it off leaves one URL",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (pooling: boolean) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const db = yield* Railway.Postgres("Pooled", {
            project,
            environment,
            pooling: pooling ? { mode: "transaction" } : false,
          });
          const probe = yield* Railway.Function("PoolProbe", {
            project,
            environment,
            main: `${import.meta.dirname}/fixtures/region-move.ts`,
            env: {
              DATABASE_URL: db.connectionUri,
              DIRECT_DATABASE_URL: db.directConnectionUri,
            },
            build: { install: ["pg"] },
          });
          return { db, probeUrl: probe.url };
        });

      const on = yield* stack.deploy(program(true));
      expect({
        pooledHost: redactedHost(on.db.connectionUri),
        directHost: redactedHost(on.db.directConnectionUri),
        poolerIsAnotherService: on.db.frontServiceId !== on.db.serviceId,
      }).toEqual({
        pooledHost: yield* readPrivateDomain(
          on.db.projectId,
          on.db.environmentId,
          on.db.frontServiceId,
        ),
        directHost: yield* readPrivateDomain(on.db.projectId, on.db.environmentId, on.db.serviceId),
        poolerIsAnotherService: true,
      });
      expect(yield* markers(on.probeUrl!, "/write?marker=pooled")).toEqual(["pooled"]);
      expect(yield* markers(on.probeUrl!, "/read?target=direct")).toEqual(["pooled"]);

      const keepPoolPlan = yield* stack.plan(program(true));
      expect(keepPoolPlan.resources.Pooled?.action).toEqual("noop");
      const offPoolPlan = yield* stack.plan(program(false));
      expect(offPoolPlan.resources.Pooled).toMatchObject({
        action: "update",
        deletes: [{ name: `PgBouncer ${on.db.frontServiceId}`, type: "Railway.Service" }],
      });

      const off = yield* stack.deploy(program(false));
      expect({
        sameDatabase: off.db.serviceId === on.db.serviceId,
        oneUrl: redactedHost(off.db.directConnectionUri) === redactedHost(off.db.connectionUri),
        pooler: yield* waitUntilServiceGone(on.db.frontServiceId, 20),
      }).toEqual({ sameDatabase: true, oneUrl: true, pooler: "gone" });
      expect(yield* markers(off.probeUrl!, "/read")).toEqual(["pooled"]);

      yield* stack.destroy();
      expect(yield* waitUntilServiceGone(on.db.serviceId)).toEqual("gone");
      expect(yield* waitUntilVolumeGone(on.db.volumeInstanceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:postgres",
      "provider:railway:projectenvironment",
      "live",
    ],
    // Covers PgBouncer enable, Function probe, and disable deploys.
    timeout: 900_000,
  },
);

// Slow: Patroni HA conversion, replica boot, and revert take several minutes.
test.provider.skipIf(!!process.env.FAST)(
  "converting postgres to highAvailability and back keeps its rows and leaves no members, volumes or groups",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (highAvailability: boolean) =>
        Effect.gen(function* () {
          const { project } = yield* sharedPartition;
          const environment = yield* Railway.Environment("ClusteredEnv", { project });
          return yield* Railway.Postgres("Clustered", {
            project,
            environment,
            public: true,
            highAvailability,
          });
        });

      const standalone = yield* stack.deploy(program(false));
      const { environmentId, projectId, serviceId } = standalone;
      expect(yield* forkMarkers(standalone.publicConnectionUri, true)).toContain("kept");
      const groupsBefore = (yield* childrenOf(environmentId, serviceId)).groupIds;

      const clustered = yield* stack.deploy(program(true));
      const members = yield* childrenOf(environmentId, serviceId);
      expect({
        sameService: clustered.serviceId === serviceId,
        hasReplicas: members.roles.includes("replica"),
        hasProxy: members.roles.includes("edge"),
        rowsKept: (yield* forkMarkers(clustered.publicConnectionUri, false)).includes("kept"),
      }).toEqual({ sameService: true, hasReplicas: true, hasProxy: true, rowsKept: true });
      const memberNames = yield* Effect.forEach(members.ids, (id) =>
        readService(id).pipe(Effect.map((service) => service.name)),
      );
      expect(new Set(memberNames).size).toEqual(memberNames.length);
      const clusterGroups = members.groupIds.filter((id) => !groupsBefore.includes(id));
      const provider = yield* Provider.findProvider(Railway.Postgres);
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
          ...clustered.highAvailability.coordinatorServiceIds.map((id) => ({
            name: id,
            type: "Railway.Service",
          })),
          ...clustered.highAvailability.volumeIds.map((id) => ({
            name: id,
            type: "Railway.Volume",
          })),
        ],
      });

      const reverted = yield* stack.deploy(program(false));
      expect((yield* forkMarkers(reverted.publicConnectionUri, false)).includes("kept")).toEqual(
        true,
      );
      const gone = yield* Effect.forEach(members.ids, (id) => waitUntilServiceGone(id, 30));
      const rows = yield* distilled(readEnvironmentVolumes(environmentId, projectId));
      const leftVolumes = rows.filter(
        (row) => members.volumeIds.includes(row.volumeId) && row.deletedAt == null,
      );
      const liveGroups = yield* Effect.forEach(clusterGroups, (id) =>
        liveInConfig(environmentId, "groups", id),
      );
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
      "provider:railway:postgres",
      "provider:railway:projectenvironment",
      "live",
    ],
    // Covers Patroni HA conversion, replica boot, revert, and cleanup deploys.
    timeout: 1_200_000,
  },
);

inPartition.skipIf(!!process.env.FAST)(
  "pointInTimeRecovery, backups and volumeSizeMB on postgres read back from Railway, and delete leaves no bucket",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { project, environment } = yield* sharedPartition;

      const program = (props: {
        pointInTimeRecovery?: boolean;
        backups?: ReadonlyArray<Railway.PostgresBackupSchedule>;
        volumeSizeMB?: number;
      }) =>
        Railway.Postgres("Extras", {
          project,
          environment,
          public: true,
          ...props,
        });

      const initial = yield* stack.deploy(program({}));
      const grown = (yield* readVolumeInstance(initial.volumeInstanceId)).sizeMB + 10_000;

      const on = yield* stack.deploy(
        program({ pointInTimeRecovery: true, backups: ["daily", "weekly"], volumeSizeMB: grown }),
      );
      const vars = yield* readServiceVariables(on.projectId, on.environmentId, on.serviceId);
      expect({
        archiveVariables: Object.keys(vars).some((name) => name.startsWith("WAL_ARCHIVE_")),
        bucket: on.pointInTimeRecoveryBucketId !== undefined,
        backups: [...(yield* distilled(readBackupKinds(on.volumeInstanceId)))].sort(),
        sizeMB: (yield* readVolumeInstance(on.volumeInstanceId)).sizeMB,
      }).toEqual({
        archiveVariables: true,
        bucket: true,
        backups: ["DAILY", "WEEKLY"],
        sizeMB: grown,
      });

      const keepPitrPlan = yield* stack.plan(
        program({ pointInTimeRecovery: true, backups: ["daily", "weekly"], volumeSizeMB: grown }),
      );
      expect(keepPitrPlan.resources.Extras?.action).toEqual("noop");

      const shrink = yield* stack
        .deploy(
          program({
            pointInTimeRecovery: true,
            backups: ["daily", "weekly"],
            volumeSizeMB: grown - 5_000,
          }),
        )
        .pipe(Effect.flip);
      expect({
        error: shrink._tag,
        sizeMB: (yield* readVolumeInstance(on.volumeInstanceId)).sizeMB,
      }).toEqual({ error: "Railway.PostgresVolumeSizeCannotShrink", sizeMB: grown });

      const offPitrPlan = yield* stack.plan(program({ backups: [], volumeSizeMB: grown }));
      expect(offPitrPlan.resources.Extras).toMatchObject({
        action: "update",
        deletes: [
          {
            name: `WAL archive bucket ${on.pointInTimeRecoveryBucketId}`,
            type: "Railway.Bucket",
          },
        ],
      });

      const off = yield* stack.deploy(program({ backups: [], volumeSizeMB: grown }));
      const offVars = yield* readServiceVariables(off.projectId, off.environmentId, off.serviceId);
      expect({
        archiveVariables: Object.keys(offVars).some((name) => name.startsWith("WAL_ARCHIVE_")),
        bucketLive: yield* liveInConfig(
          off.environmentId,
          "buckets",
          on.pointInTimeRecoveryBucketId ?? "",
        ),
        backups: yield* distilled(readBackupKinds(off.volumeInstanceId)),
      }).toEqual({ archiveVariables: false, bucketLive: false, backups: [] });

      const withBucket = yield* stack.deploy(
        program({ pointInTimeRecovery: true, volumeSizeMB: grown }),
      );
      yield* stack.destroy();
      expect({
        service: yield* waitUntilServiceGone(withBucket.serviceId),
        volume: yield* waitUntilVolumeGone(withBucket.volumeInstanceId),
        bucketLive: yield* liveInConfig(
          withBucket.environmentId,
          "buckets",
          withBucket.pointInTimeRecoveryBucketId ?? "",
        ),
      }).toEqual({ service: "gone", volume: "gone", bucketLive: false });
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: ["provider:railway", "provider:railway:postgres", "provider:railway:project", "live"],
    // Covers PITR enable, volume growth, disable, re-enable, and destroy deploys.
    timeout: 1_200_000,
  },
);

inPartition(
  "a postgres the earlier alchemy provider made fails with the migration error and is left as it was",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { project, environment } = yield* sharedPartition;
      const projectId = project.projectId;
      const environmentId = environment.environmentId;
      const name = testName("earlier-pg");
      const image = "ghcr.io/railwayapp-templates/postgres-ssl:16";

      const outcome = yield* Effect.scoped(
        Effect.gen(function* () {
          const earlier = yield* Effect.acquireRelease(
            distilled(
              createImageService({
                projectId,
                environmentId,
                name,
                image,
                variables: {
                  POSTGRES_USER: "postgres",
                  POSTGRES_DB: "railway",
                  POSTGRES_PASSWORD: randomBytes(18).toString("hex"),
                },
              }),
            ),
            (service) => distilled(deleteService(service.id)).pipe(Effect.ignore),
          );
          const refused = yield* stack
            .deploy(
              Effect.gen(function* () {
                const { project, environment } = yield* sharedPartition;
                return yield* Railway.Postgres("Earlier", { project, environment, name }).pipe(
                  adopt(true),
                );
              }),
            )
            .pipe(Effect.flip);
          const after = yield* distilled(readService(earlier.id));
          const instance = yield* distilled(readServiceInstance(environmentId, earlier.id));
          yield* stack.destroy();
          return {
            error: refused._tag,
            serviceId: after.id,
            deleted: after.deletedAt != null,
            image: instance.image,
            templateLink: after.templateId ?? "",
            earlierId: earlier.id,
          };
        }),
      );
      expect(outcome).toEqual({
        error: "Railway.PostgresTemplateMismatch",
        serviceId: outcome.earlierId,
        deleted: false,
        image,
        templateLink: "",
        earlierId: outcome.earlierId,
      });
      expect(yield* waitUntilServiceGone(outcome.earlierId, 30)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:postgres",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 240_000,
  },
);

inPartition(
  "declaring a second postgres with the same name in a blank sibling environment fails fast",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const name = testName("pg-xenv");
      const first = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const other = yield* Railway.Environment("Other", { project });
          const primary = yield* Railway.Postgres("Primary", {
            project,
            environment,
            name,
            public: false,
          });
          return { project, other, primary };
        }),
      );

      const refused = yield* stack
        .deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const other = yield* Railway.Environment("Other", { project });
            yield* Railway.Postgres("Primary", {
              project,
              environment,
              name,
              public: false,
            });
            yield* Railway.Postgres("Second", {
              project,
              environment: other,
              name,
              public: false,
            });
          }),
        )
        .pipe(Effect.flip);
      expect(refused).toMatchObject({
        _tag: "Railway.DatabaseServiceInOtherEnvironment",
        resourceType: "Railway.Postgres",
        resourceName: name,
        projectId: first.project.projectId,
        environmentId: first.other.environmentId,
        serviceId: first.primary.serviceId,
      });

      yield* stack.destroy();
      expect(yield* waitUntilServiceGone(first.primary.serviceId)).toEqual("gone");
      expect(yield* waitUntilVolumeGone(first.primary.volumeInstanceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:postgres",
      "provider:railway:projectenvironment",
      "live",
    ],
    exclusive: environmentCreate,
    timeout: 240_000,
  },
);

const deployForeignTemplatePostgres = Effect.fn(function* (input: {
  projectId: string;
  environmentId: string;
}) {
  const env8 = input.environmentId.slice(0, 8);
  const name = `foreign-${env8}-pg1`;
  const customVolumeName = `pg-existing-${env8}`;
  const template = yield* distilled(readPostgresTemplate());
  const raw =
    typeof template.serializedConfig === "string"
      ? (JSON.parse(template.serializedConfig) as Record<string, unknown>)
      : (template.serializedConfig as Record<string, unknown>);
  const rawServices = (raw.services ?? {}) as Record<string, Record<string, unknown>>;
  const entries = Object.entries(rawServices);
  const rootKey =
    entries.find(([, service]) => service.clusterRole === "root")?.[0] ?? entries[0]?.[0];
  assert(rootKey !== undefined, "Postgres template has no services");
  const serializedConfig = {
    ...raw,
    services: Object.fromEntries(
      entries.map(([key, service]) => {
        const rawVars = (service.variables ?? {}) as Record<string, Record<string, unknown>>;
        const variables = Object.fromEntries(
          Object.entries(rawVars).map(([varKey, variable]) => [
            varKey,
            variable?.value != null || variable?.defaultValue == null
              ? variable
              : { ...variable, value: variable.defaultValue },
          ]),
        );
        return [key, { ...service, variables, ...(key === rootKey ? { name } : {}) }];
      }),
    ),
  };
  let deployed = false;
  let serviceId: string | undefined;
  let volumeId: string | undefined;
  return yield* Effect.gen(function* () {
    yield* distilled(
      deployForeignTemplate({
        templateId: template.id,
        projectId: input.projectId,
        environmentId: input.environmentId,
        serializedConfig,
      }),
    );
    deployed = true;
    const service = yield* distilled(listProjectServices(input.projectId)).pipe(
      Effect.map((rows) => rows.find((row) => row.deletedAt == null && row.name === name)),
      Effect.repeat({
        schedule: Schedule.spaced("2 seconds"),
        until: (row) => row !== undefined,
        times: 30,
      }),
    );
    assert(service !== undefined, `Foreign template Postgres "${name}" did not appear`);
    serviceId = service.id;
    const instance = yield* distilled(readServiceInstance(input.environmentId, service.id)).pipe(
      Effect.catchTag("RailwayNotFound", () => Effect.succeed(undefined)),
      Effect.repeat({
        schedule: Schedule.spaced("2 seconds"),
        until: (row) => (row?.image ?? "").length > 0,
        times: 30,
      }),
    );
    assert(
      instance !== undefined && instance.image != null && instance.image.length > 0,
      `Foreign template Postgres "${name}" instance did not materialize`,
    );
    const volume = yield* distilled(
      readEnvironmentVolumes(input.environmentId, input.projectId),
    ).pipe(
      Effect.map((rows) =>
        rows.find((row) => row.deletedAt == null && row.serviceId === service.id),
      ),
      Effect.repeat({
        schedule: Schedule.spaced("2 seconds"),
        until: (row) => row !== undefined,
        times: 30,
      }),
    );
    assert(volume !== undefined, `Foreign template Postgres "${name}" volume did not materialize`);
    volumeId = volume.volumeId;
    yield* distilled(renameForeignVolume(volume.volumeId, customVolumeName));
    return {
      name,
      serviceId: service.id,
      volumeId: volume.volumeId,
      volumeInstanceId: volume.id,
      image: instance.image,
      customVolumeName,
    };
  }).pipe(
    Effect.onExit((exit) =>
      Exit.isFailure(exit) && deployed
        ? Effect.uninterruptible(
            Effect.gen(function* () {
              let targetServiceId = serviceId;
              if (targetServiceId === undefined) {
                const servicesExit = yield* Effect.exit(
                  distilled(listProjectServices(input.projectId)),
                );
                if (Exit.isSuccess(servicesExit)) {
                  targetServiceId = servicesExit.value.find(
                    (row) => row.deletedAt == null && row.name === name,
                  )?.id;
                }
              }
              let targetVolumeId = volumeId;
              if (targetVolumeId === undefined && targetServiceId !== undefined) {
                const volumesExit = yield* Effect.exit(
                  distilled(readEnvironmentVolumes(input.environmentId, input.projectId)),
                );
                if (Exit.isSuccess(volumesExit)) {
                  targetVolumeId = volumesExit.value.find(
                    (row) => row.deletedAt == null && row.serviceId === targetServiceId,
                  )?.volumeId;
                }
              }
              if (targetServiceId !== undefined) {
                yield* distilled(deleteService(targetServiceId)).pipe(Effect.ignore);
              }
              if (targetVolumeId !== undefined) {
                yield* distilled(deleteForeignVolume(targetVolumeId)).pipe(Effect.ignore);
              }
            }),
          )
        : Effect.void,
    ),
  );
});

inPartition(
  "preserves adopted template postgres image and custom volume name, and manages imageUpdates",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { project, environment } = yield* sharedPartition;
      const foreign = yield* deployForeignTemplatePostgres({
        projectId: project.projectId,
        environmentId: environment.environmentId,
      });

      const policy: Railway.ImageUpdates = {
        type: "patch",
        tagMode: "semver",
        schedule: [{ day: 6, startHour: 2, endHour: 6 }],
      };

      const program = (imageUpdates: Railway.ImageUpdates) =>
        Effect.gen(function* () {
          const { project: p, environment: e } = yield* sharedPartition;
          return yield* Railway.Postgres("ForeignTemplate", {
            project: p,
            environment: e,
            name: foreign.name,
            public: false,
            imageUpdates,
          }).pipe(adopt(true));
        });

      yield* Effect.gen(function* () {
        const adopted = yield* stack.deploy(program(policy));
        const liveVolume = yield* distilled(readVolumeInstance(adopted.volumeInstanceId));
        const liveConfig = yield* distilled(readEnvironmentConfig(adopted.environmentId));
        const livePolicy = yield* serviceImageUpdates(liveConfig.config, adopted.serviceId);
        expect({
          serviceId: adopted.serviceId,
          volumeId: adopted.volumeId,
          image: adopted.image,
          imageUpdates: adopted.imageUpdates,
          volumeName: liveVolume.name,
          livePolicy,
        }).toEqual({
          serviceId: foreign.serviceId,
          volumeId: foreign.volumeId,
          image: foreign.image,
          imageUpdates: policy,
          volumeName: foreign.customVolumeName,
          livePolicy: policy,
        });
        expect((yield* stack.plan(program(policy))).resources.ForeignTemplate?.action).toEqual(
          "noop",
        );

        const disabled = yield* stack.deploy(program({ type: "disabled" }));
        const liveVolumeAfter = yield* distilled(readVolumeInstance(disabled.volumeInstanceId));
        expect({
          serviceId: disabled.serviceId,
          image: disabled.image,
          volumeName: liveVolumeAfter.name,
          imageUpdatesType: disabled.imageUpdates?.type,
        }).toEqual({
          serviceId: foreign.serviceId,
          image: foreign.image,
          volumeName: foreign.customVolumeName,
          imageUpdatesType: "disabled",
        });
        expect(
          (yield* stack.plan(program({ type: "disabled" }))).resources.ForeignTemplate?.action,
        ).toEqual("noop");

        yield* stack.destroy();
        expect(yield* waitUntilServiceGone(foreign.serviceId)).toEqual("gone");
        expect(yield* waitUntilVolumeGone(foreign.volumeInstanceId)).toEqual("gone");
      }).pipe(
        Effect.ensuring(
          Effect.gen(function* () {
            yield* stack.destroy().pipe(Effect.ignore);
            yield* distilled(deleteService(foreign.serviceId)).pipe(Effect.ignore);
            yield* distilled(deleteForeignVolume(foreign.volumeId)).pipe(Effect.ignore);
          }),
        ),
      );
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:postgres",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 420_000,
  },
);

const pgRows = <A extends object>(uri: Redacted.Redacted<string>, statement: string) =>
  Effect.gen(function* () {
    const sql = yield* PgClient.PgClient;
    return yield* sql.unsafe<A>(statement);
  }).pipe(
    Effect.provide(pgLayer(uri)),
    Effect.retry({ schedule: Schedule.spaced("5 seconds"), times: 10 }),
  );

/** The `runs` rows the migration files inserted and the file names the database records as applied. */
const pgApplied = (db: Railway.Postgres["Attributes"]) =>
  Effect.gen(function* () {
    const sql = yield* PgClient.PgClient;
    const runs = yield* sql.unsafe<{ file: string }>("SELECT file FROM runs ORDER BY file");
    const recorded = yield* sql.unsafe<{ name: string }>(
      `SELECT name FROM "${db.migrationsTable}" ORDER BY name`,
    );
    return {
      runs: runs.map((row) => row.file),
      recorded: recorded.map((row) => row.name),
    };
  }).pipe(
    Effect.provide(pgLayer(db.publicDirectConnectionUri)),
    Effect.retry({ schedule: Schedule.spaced("5 seconds"), times: 10 }),
  );

const migratedPostgres = (props: {
  migrations?: string;
  importFiles?: string[];
  public?: boolean;
}) =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const db = yield* Railway.Postgres("Migrated", { project, environment, ...props });
    return { db };
  });

inPartition(
  "postgres migrations and import files apply in order, rerun only changed files, and roll back a failing migration",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped({ prefix: "railway-pg-migrations-" });
      const seedDir = yield* fs.makeTempDirectoryScoped({ prefix: "railway-pg-seed-" });
      const seed = path.join(seedDir, "seed.sql");
      yield* fs.writeFileString(
        path.join(dir, "0001_runs.sql"),
        "CREATE TABLE runs (file text NOT NULL);\nINSERT INTO runs VALUES ('0001');\n",
      );
      yield* fs.writeFileString(seed, "INSERT INTO runs VALUES ('seed');\n");
      const program = migratedPostgres({ migrations: dir, importFiles: [seed], public: true });

      const created = yield* stack.deploy(program);
      expect(yield* pgApplied(created.db)).toEqual({
        runs: ["0001", "seed"],
        recorded: ["0001_runs.sql"],
      });
      yield* expectSettled(stack, program);

      const unchanged = yield* stack.deploy(program);
      expect(yield* pgApplied(unchanged.db)).toEqual({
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
        ...(yield* pgApplied(updated.db)),
      }).toEqual({
        serviceId: created.db.serviceId,
        runs: ["0001", "0002", "seed"],
        recorded: ["0001_runs.sql", "0002_more.sql"],
      });
      yield* expectSettled(stack, program);

      yield* fs.writeFileString(seed, "INSERT INTO runs VALUES ('seed-2');\n");
      expect((yield* stack.plan(program)).resources.Migrated?.action).toEqual("update");
      const reseeded = yield* stack.deploy(program);
      expect(yield* pgApplied(reseeded.db)).toEqual({
        runs: ["0001", "0002", "seed", "seed-2"],
        recorded: ["0001_runs.sql", "0002_more.sql"],
      });
      yield* expectSettled(stack, program);

      yield* fs.writeFileString(
        path.join(dir, "0003_fails.sql"),
        "CREATE TABLE half (id int);\nINSERT INTO runs VALUES ('0003');\nSELECT * FROM missing_table;\n",
      );
      const failed = yield* stack.deploy(program).pipe(Effect.flip);
      const half = yield* pgRows<{ half: string | null }>(
        created.db.publicDirectConnectionUri,
        "SELECT to_regclass('half')::text AS half",
      );
      expect({
        error: failed._tag,
        half: half[0]?.half,
        ...(yield* pgApplied(created.db)),
      }).toEqual({
        error: "MigrationError",
        half: null,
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
      "provider:railway:postgres",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 360_000,
  },
);

inPartition(
  "postgres migrations or import files without public fail before anything is created",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped({ prefix: "railway-pg-migrations-" });
      yield* fs.writeFileString(
        path.join(dir, "0001_runs.sql"),
        "CREATE TABLE runs (file text);\n",
      );
      const { project, environment } = yield* sharedPartition;

      const refused = yield* stack.deploy(migratedPostgres({ migrations: dir })).pipe(Effect.flip);
      const refusedImports = yield* stack
        .deploy(migratedPostgres({ importFiles: [path.join(dir, "0001_runs.sql")] }))
        .pipe(Effect.flip);
      const contents = yield* readPartitionContents(environment.environmentId, project.projectId);
      expect({
        errors: [refused._tag, refusedImports._tag],
        left: partitionLeftovers(contents),
      }).toEqual({
        errors: ["Railway.PostgresMigrationsNeedPublic", "Railway.PostgresMigrationsNeedPublic"],
        left: [],
      });
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:postgres",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 180_000,
  },
);

inPartition(
  "postgres applies Drizzle.Schema migrations on deploy and updates in place on schema changes",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      // Stage inside the workspace so dynamic import() resolves drizzle-orm/pg-core.
      const cwd = yield* Effect.sync(() => process.cwd());
      const tempParent = path.join(cwd, ".alchemy", "tmp");
      yield* fs.makeDirectory(tempParent, { recursive: true });
      const root = yield* fs.makeTempDirectoryScoped({
        directory: tempParent,
        prefix: "railway-pg-drizzle-",
      });
      const out = path.join(root, "migrations");
      const v1Path = path.join(root, "schema-v1.ts");
      const v2Path = path.join(root, "schema-v2.ts");
      yield* fs.writeFileString(
        v1Path,
        `import { pgTable, serial, text } from "drizzle-orm/pg-core";
export const items = pgTable("items", {
  id: serial("id").primaryKey(),
  label: text("label").notNull(),
});
`,
      );
      yield* fs.writeFileString(
        v2Path,
        `import { pgTable, serial, text } from "drizzle-orm/pg-core";
export const items = pgTable("items", {
  id: serial("id").primaryKey(),
  label: text("label").notNull(),
  notes: text("notes"),
});
`,
      );
      const deployWith = (schema: string) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const generated = yield* Drizzle.Schema("Schema", {
            schema,
            out,
            dialect: "postgres",
          });
          const db = yield* Railway.Postgres("DrizzleMigrated", {
            project,
            environment,
            public: true,
            migrations: generated,
          });
          return { db };
        });

      const created = yield* stack.deploy(deployWith(v1Path));
      const historyAfterV1 = yield* pgRows<{ name: string }>(
        created.db.publicDirectConnectionUri,
        "SELECT name FROM __alchemy_migrations ORDER BY name",
      );
      expect(historyAfterV1).toHaveLength(1);
      yield* pgRows(
        created.db.publicDirectConnectionUri,
        "INSERT INTO items (label) VALUES ('first')",
      );

      const updated = yield* stack.deploy(deployWith(v2Path));
      const historyAfterV2 = yield* pgRows<{ name: string }>(
        updated.db.publicDirectConnectionUri,
        "SELECT name FROM __alchemy_migrations ORDER BY name",
      );
      const rows = yield* pgRows<{ label: string; notes: string | null }>(
        updated.db.publicDirectConnectionUri,
        "SELECT label, notes FROM items ORDER BY id",
      );
      expect({
        sameService: updated.db.serviceId === created.db.serviceId,
        migrations: historyAfterV2.length,
        rows,
      }).toEqual({
        sameService: true,
        migrations: 2,
        rows: [{ label: "first", notes: null }],
      });

      yield* stack.destroy();
      expect(yield* waitUntilServiceGone(created.db.serviceId)).toEqual("gone");
      expect(yield* waitUntilVolumeGone(created.db.volumeInstanceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:postgres",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 360_000,
  },
);

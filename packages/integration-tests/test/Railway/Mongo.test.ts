import * as Railway from "@alchemy.run/railway";
import { RailwayAuth } from "@alchemy.run/railway/AuthProvider";
import { fromAuthProvider } from "@alchemy.run/railway/Credentials";
import { environmentVolumes, projectGroups, waitForPatches } from "@alchemy.run/railway/GraphQL";
import type { Environment } from "@alchemy.run/railway/ProjectEnvironment";
import { describe, expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import {
  GraphQLLive,
  Railway as RailwayApi,
  type EnvironmentConfig,
} from "@distilled.cloud/railway";
import * as Alchemy from "alchemy";
import { adopt } from "alchemy/AdoptPolicy";
import * as Provider from "alchemy/Provider";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as HttpClient from "effect/http/HttpClient";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import { testName } from "../names.ts";
import { readBackupKinds, readTemplateId } from "./databaseQueries.ts";
import MongoApi, { Db, Site } from "./fixtures/mongo-api.ts";
import { expectFound } from "./lookup.ts";
import { makeRailwayPartitionTest, makeRailwayTest } from "./railwayTest.ts";
import { expectSealedRow, forgetRow, writeLegacyRow } from "./redactedState.ts";
import {
  deleteService,
  readPrivateDomain,
  waitUntilGone as waitUntilServiceGone,
} from "./serviceQueries.ts";
import { suitePartition } from "./suiteProject.ts";
import { readVariables as readServiceVariables } from "./variableQueries.ts";
import { waitUntilVolumeGone } from "./waitUntilVolumeGone.ts";

const {
  test,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest({ providers: Railway.providers() }, "Mongo", { ownProject: true });

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const distilled = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.provide(Layer.merge(GraphQLLive, fromAuthProvider().pipe(Layer.provide(RailwayAuth)))),
  );

/** Host of a `Redacted` URI, or the value's `typeof`, so a failure never prints the password. */
const redactedHost = (uri: unknown): string | undefined =>
  Redacted.isRedacted(uri) ? /@([^@:/]+):\d+/.exec(String(Redacted.value(uri)))?.[1] : typeof uri;

const ping = (uri: Redacted.Redacted<string>) =>
  Railway.pingMongo(Redacted.value(uri)).pipe(
    Effect.retry({ schedule: Schedule.spaced("5 seconds"), times: 10 }),
  );

// Railway's redeploy after a rotation takes a while to replace the running mongod.
const refused = (uri: Redacted.Redacted<string>) =>
  Railway.pingMongo(Redacted.value(uri)).pipe(
    Effect.exit,
    Effect.repeat({
      schedule: Schedule.spaced("5 seconds"),
      until: (exit) => Exit.isFailure(exit),
      times: 24,
    }),
    Effect.map(Exit.isFailure),
  );

const stageChanges = Query.fn((environmentId: string, input: EnvironmentConfig, merge: boolean) =>
  RailwayApi.environmentStageChanges({ environmentId, input, merge }).pipe(
    Query.map((staged) => staged.id),
  ),
);

const readService = Query.fn((id: string) => {
  const service = RailwayApi.service({ id });
  return {
    id: service.id,
    name: service.name,
    projectId: service.projectId,
    deletedAt: service.deletedAt,
    templateId: service.templateId,
    templateServiceId: service.templateServiceId,
  };
});

const readServiceInstance = Query.fn((environmentId: string, serviceId: string) => {
  const instance = RailwayApi.serviceInstance({ environmentId, serviceId });
  return {
    serviceId: instance.serviceId,
    image: instance.source.image,
    latestDeploymentId: instance.latestDeployment.pipe(Query.map((d) => d.id)),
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

const readTcpProxies = Query.fn((environmentId: string, serviceId: string) =>
  RailwayApi.tcpProxies({ environmentId, serviceId }).pipe(
    Query.map((proxy) => ({
      id: proxy.id,
      domain: proxy.domain,
      applicationPort: proxy.applicationPort,
      deletedAt: proxy.deletedAt,
      syncStatus: proxy.syncStatus,
    })),
  ),
);

const readEnvironmentConfig = Query.fn((id: string) => ({
  config: RailwayApi.environment({ id }).config,
}));

const readIacPartials = Query.fn((id: string) => ({
  iacPartials: RailwayApi.environment({ id }).iacPartials,
}));

const owners = (environmentId: string) =>
  readIacPartials(environmentId).pipe(Effect.map((environment) => environment.iacPartials ?? {}));

const listVolumes = (environmentId: string, projectId: string) =>
  environmentVolumes(environmentId, projectId, (volume) => ({
    id: volume.id,
    volumeId: volume.volumeId,
    name: volume.volume.name,
    serviceId: volume.serviceId,
    deletedAt: volume.deletedAt,
  })).pipe(Effect.map((rows) => rows.filter((row) => row.deletedAt == null)));

class NotReady extends Data.TaggedError("NotReady")<{ status: number; body?: unknown }> {
  override get message() {
    return this.body === undefined
      ? `status ${this.status}`
      : `status ${this.status}: ${JSON.stringify(this.body)}`;
  }
}

const probeJson = (url: string, path: string) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    return yield* client.get(`${url}${path}`).pipe(
      Effect.timeoutOrElse({
        duration: "20 seconds",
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
      Effect.retry({
        while: (e) => e._tag === "HttpClientError" || e._tag === "NotReady",
        schedule: Schedule.spaced("6 seconds"),
        times: 12,
      }),
    );
  });

/** A Mongo and a Function that logs in with its private `connectionUri`. */
const probedProgram = <E, R>(
  logicalId: string,
  props: Omit<Railway.MongoProps, "project" | "environment">,
  partition: Effect.Effect<
    {
      readonly project: Railway.MongoProps["project"];
      readonly environment: Railway.MongoEnvironment | Environment;
    },
    E,
    R
  >,
) =>
  Effect.gen(function* () {
    const { project, environment } = yield* partition;
    const db = yield* Railway.Mongo(logicalId, { project, environment, ...props });
    const probe = yield* Railway.Function(`${logicalId}Probe`, {
      project,
      environment,
      main: `${import.meta.dirname}/fixtures/mongo-ha.ts`,
      build: { install: ["mongodb"] },
      env: { MONGO_URL: db.connectionUri },
    });
    return { db, url: probe.url };
  });

const FixtureStack = Alchemy.Stack(
  "RailwayMongoFixture",
  { providers: Railway.providers(), state: Alchemy.localState() },
  Effect.gen(function* () {
    const project = yield* Site;
    const db = yield* Db;
    const api = yield* MongoApi;
    return {
      projectId: project.projectId,
      environmentId: db.environmentId,
      serviceId: api.serviceId,
      url: api.url,
      publicConnectionUri: db.publicConnectionUri,
    };
  }),
);

inPartition(
  "a mongo deploys railway's template, logs in, rotates, renames, lists and deletes",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(probedProgram("Db", { public: true }, sharedPartition));
      const { db } = created;
      yield* expectFound(
        Railway.Mongo.lookup({
          projectId: db.projectId,
          environmentId: db.environmentId,
          serviceId: db.serviceId,
        }),
        db,
      );

      const service = yield* readService(db.serviceId);
      expect({
        templateId: service.templateId,
        templated: (service.templateServiceId ?? "").length > 0,
        deletedAt: service.deletedAt,
      }).toEqual({
        templateId: (yield* readTemplateId("mongo")).id,
        templated: true,
        deletedAt: null,
      });
      expect(yield* probeJson(created.url!, "/hello")).toEqual({ setName: null, primary: true });
      expect(yield* probeJson(created.url!, "/write?value=kept")).toEqual({ ok: true });

      const volume = yield* readVolumeInstance(db.volumeInstanceId);
      expect({ volumeId: volume.volumeId, serviceId: volume.serviceId }).toEqual({
        volumeId: db.volumeId,
        serviceId: db.serviceId,
      });

      const proxies = yield* readTcpProxies(db.environmentId, db.serviceId);
      const liveProxy = proxies.find(
        (proxy) => proxy.deletedAt == null && proxy.syncStatus !== "DELETED",
      );
      expect(liveProxy?.id).toEqual(db.tcpProxyId);
      expect(redactedHost(db.publicConnectionUri)).toEqual(liveProxy?.domain);
      expect((yield* ping(db.publicConnectionUri)).ok).toEqual(1);

      const provider = yield* Provider.findProvider(Railway.Mongo);
      const listed = (yield* provider.list()).find((row) => row.serviceId === db.serviceId);
      expect(listed?.name).toEqual(db.name);

      const initialPassword = decodeURIComponent(
        new URL(Redacted.value(db.publicConnectionUri)).password,
      );
      expect(initialPassword.length).toBeGreaterThan(0);
      yield* expectSealedRow(stack, "Db", initialPassword);
      yield* writeLegacyRow(stack, "Db", initialPassword, ["connectionUri", "publicConnectionUri"]);
      expect(
        (yield* stack.plan(probedProgram("Db", { public: true }, sharedPartition))).resources.Db
          ?.action,
      ).toEqual("update");

      const rotated = yield* stack.deploy(
        probedProgram("Db", { public: true, passwordRotation: 1 }, sharedPartition),
      );
      const rotatedPassword = decodeURIComponent(
        new URL(Redacted.value(rotated.db.publicConnectionUri)).password,
      );
      expect(rotatedPassword.length).toBeGreaterThan(0);
      yield* expectSealedRow(stack, "Db", rotatedPassword);
      expect({
        sameService: rotated.db.serviceId === db.serviceId,
        oldRefused: yield* refused(db.publicConnectionUri),
        newLogsIn: (yield* ping(rotated.db.publicConnectionUri)).ok,
        row: yield* probeJson(rotated.url!, "/read"),
      }).toEqual({ sameService: true, oldRefused: true, newLogsIn: 1, row: { value: "kept" } });

      const nextName = db.name.slice(0, -1) + (db.name.endsWith("z") ? "y" : "z");
      const renamedProgram = probedProgram(
        "Db",
        { name: nextName, passwordRotation: 1 },
        sharedPartition,
      );
      const renamed = yield* stack.deploy(renamedProgram);
      const liveAfter = (yield* readTcpProxies(db.environmentId, db.serviceId)).filter(
        (proxy) => proxy.deletedAt == null && proxy.syncStatus !== "DELETED",
      );
      expect({
        sameService: renamed.db.serviceId === db.serviceId,
        name: (yield* readService(db.serviceId)).name,
        proxies: liveAfter,
        publicUri: Redacted.value(renamed.db.publicConnectionUri),
        // Railway pins the private endpoint to the old name across a rename.
        privateHost: redactedHost(renamed.db.connectionUri),
      }).toEqual({
        sameService: true,
        name: nextName,
        proxies: [],
        publicUri: "",
        privateHost: yield* readPrivateDomain(db.projectId, db.environmentId, db.serviceId),
      });
      yield* expectSealedRow(stack, "Db", rotatedPassword);

      yield* forgetRow(stack, "Db");
      const adopted = yield* stack.deploy(renamedProgram);
      expect(adopted.db.serviceId).toEqual(db.serviceId);
      expect(adopted.db.volumeId).toEqual(db.volumeId);
      yield* expectSealedRow(stack, "Db", rotatedPassword);
      expect((yield* stack.plan(renamedProgram)).resources.Db?.action).toEqual("noop");

      yield* stack.destroy();
      expect({
        service: yield* waitUntilServiceGone(db.serviceId),
        volume: yield* waitUntilVolumeGone(db.volumeInstanceId),
      }).toEqual({ service: "gone", volume: "gone" });
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:mongo",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 420_000,
  },
);

const clusterOf = (environmentId: string, rootId: string) =>
  readEnvironmentConfig(environmentId).pipe(
    Effect.map(({ config }) => {
      const services = config?.services ?? {};
      const members = Object.entries(services).filter(
        ([id, service]) =>
          id !== rootId && service?.isDeleted !== true && service?.parentServiceId === rootId,
      );
      return {
        rootRole: services[rootId]?.clusterRole ?? null,
        replicas: members
          .filter(([, service]) => service.clusterRole === "replica")
          .map(([id]) => id)
          .sort(),
        proxies: members.filter(([, service]) => service.clusterRole === "edge").map(([id]) => id),
      };
    }),
  );

const liveGroups = (environmentId: string) =>
  readEnvironmentConfig(environmentId).pipe(
    Effect.map(({ config }) =>
      Object.entries(config?.groups ?? {})
        .filter(([, group]) => group?.isDeleted !== true)
        .map(([id]) => id)
        .sort(),
    ),
  );

inPartition.skipIf(!!process.env.FAST)(
  "converting mongo to highAvailability and back in a user group keeps documents, claims the cluster, and cleans up",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (options: {
        withDb: boolean;
        highAvailability?: Railway.MongoProps["highAvailability"];
      }) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const keep = yield* Railway.Service("Keep", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
          });
          const db = options.withDb
            ? yield* Railway.Mongo("HaLifecycle", {
                project,
                environment,
                public: true,
                ...(options.highAvailability !== undefined
                  ? { highAvailability: options.highAvailability }
                  : {}),
              })
            : undefined;
          const probe =
            db !== undefined
              ? yield* Railway.Function("HaLifecycleProbe", {
                  project,
                  environment,
                  main: `${import.meta.dirname}/fixtures/mongo-ha.ts`,
                  build: { install: ["mongodb"] },
                  env: { MONGO_URL: db.connectionUri },
                })
              : undefined;
          const group = yield* Railway.Group("Backend", {
            project,
            environment,
            resources: db === undefined ? [keep] : [keep, db],
          });
          return { keep, db, group, url: probe?.url };
        });

      const plain = yield* stack.deploy(program({ withDb: true }));
      const plainDb = plain.db!;
      expect(plainDb.highAvailability).toBeUndefined();
      expect([...plain.group.serviceIds].sort()).toEqual(
        [plain.keep.serviceId, plainDb.serviceId].sort(),
      );
      expect(yield* probeJson(plain.url!, "/hello")).toEqual({ setName: null, primary: true });
      expect(yield* probeJson(plain.url!, "/write?id=before-ha&value=standalone")).toEqual({
        ok: true,
      });
      expect(yield* probeJson(plain.url!, "/read?rows=1")).toEqual({
        rows: [{ id: "before-ha", value: "standalone" }],
      });

      const converted = yield* stack.deploy(program({ withDb: true, highAvailability: true }));
      const db = converted.db!;
      const haGroupId = db.highAvailability?.groupId;
      expect(haGroupId).toBeDefined();
      expect(haGroupId).not.toEqual(converted.group.groupId);

      const cluster = yield* clusterOf(db.environmentId, db.serviceId);
      const proxyName =
        db.highAvailability !== undefined
          ? (yield* readService(db.highAvailability.proxyServiceId)).name
          : undefined;
      const entryProxy =
        db.highAvailability !== undefined
          ? (yield* readTcpProxies(db.environmentId, db.highAvailability.proxyServiceId)).find(
              (proxy) => proxy.deletedAt == null && proxy.syncStatus !== "DELETED",
            )
          : undefined;
      expect({
        sameService: db.serviceId === plainDb.serviceId,
        sameVolume: db.volumeId === plainDb.volumeId,
        cluster: { ...cluster, replicaCount: cluster.replicas.length },
        uriHost: redactedHost(db.connectionUri),
        publicHost: redactedHost(db.publicConnectionUri),
        userGroupMembers: [...converted.group.serviceIds].sort(),
      }).toEqual({
        sameService: true,
        sameVolume: true,
        cluster: {
          rootRole: "root",
          replicas: cluster.replicas,
          proxies: [db.highAvailability?.proxyServiceId],
          replicaCount: 2,
        },
        uriHost: `${proxyName}.railway.internal`,
        publicHost: entryProxy?.domain,
        userGroupMembers: [plain.keep.serviceId, plainDb.serviceId].sort(),
      });
      expect(yield* probeJson(converted.url!, "/hello")).toEqual({ setName: "rs0", primary: true });
      expect(yield* probeJson(converted.url!, "/rs-status")).toEqual({
        set: "rs0",
        primaries: 1,
        secondaries: 2,
        total: 3,
      });
      expect(yield* probeJson(converted.url!, "/read?rows=1")).toEqual({
        rows: [{ id: "before-ha", value: "standalone" }],
      });
      expect(yield* probeJson(converted.url!, "/write?id=during-ha&value=replica-set")).toEqual({
        ok: true,
      });
      expect(yield* probeJson(converted.url!, "/read?rows=1")).toEqual({
        rows: [
          { id: "before-ha", value: "standalone" },
          { id: "during-ha", value: "replica-set" },
        ],
      });
      expect((yield* ping(db.publicConnectionUri)).ok).toEqual(1);

      const provider = yield* Provider.findProvider(Railway.Mongo);
      const listedIds = (yield* provider.list()).map((row) => row.serviceId);
      expect({
        rootListed: listedIds.includes(db.serviceId),
        membersListed: [...cluster.proxies, ...cluster.replicas].filter((id) =>
          listedIds.includes(id),
        ),
      }).toEqual({ rootListed: true, membersListed: [] });

      const clusterIds = [db.serviceId, ...cluster.proxies, ...cluster.replicas];
      const serviceNames = yield* Effect.forEach(clusterIds, (id) =>
        readService(id).pipe(Effect.map((service) => service.name)),
      );
      const allVolumes = yield* listVolumes(db.environmentId, db.projectId);
      const clusterVolumeNames = allVolumes
        .filter((row) => row.serviceId != null && clusterIds.includes(row.serviceId))
        .map((row) => row.name);
      const claims = yield* owners(db.environmentId);
      const stageClaim = claims[`service.${db.name}`];
      expect(stageClaim).toMatch(/^alchemy-/);
      expect(
        [
          ...serviceNames.map((name) => `service.${name}`),
          ...clusterVolumeNames.map((name) => `volume.${name}`),
          `groupId.${haGroupId}`,
        ].filter((address) => claims[address] !== stageClaim),
      ).toEqual([]);

      const keepHaPlan = yield* stack.plan(program({ withDb: true, highAvailability: true }));
      expect(keepHaPlan.resources.HaLifecycle?.action).toEqual("noop");

      const resized = yield* stack
        .deploy(program({ withDb: true, highAvailability: { replicas: 4 } }))
        .pipe(Effect.flip);
      expect({
        resized: resized instanceof Railway.MongoHighAvailabilityReplicasImmutable,
        replicasAfter: (yield* clusterOf(db.environmentId, db.serviceId)).replicas.length,
      }).toEqual({ resized: true, replicasAfter: 2 });

      const memberIds = [...cluster.proxies, ...cluster.replicas];
      const memberVolumeIds = allVolumes
        .filter((row) => row.serviceId != null && memberIds.includes(row.serviceId))
        .map((row) => row.volumeId);

      const ha = db.highAvailability!;
      const offHaPlan = yield* stack.plan(program({ withDb: true, highAvailability: false }));
      expect(offHaPlan.resources.HaLifecycle).toMatchObject({
        action: "update",
        deletes: [
          { name: ha.proxyServiceId, type: "Railway.Service" },
          ...ha.replicaServiceIds.map((id) => ({ name: id, type: "Railway.Service" })),
          ...ha.volumeIds.map((id) => ({ name: id, type: "Railway.Volume" })),
        ],
      });

      const reverted = yield* stack.deploy(program({ withDb: true, highAvailability: false }));
      const revertedDb = reverted.db!;
      const leftVolumes = (yield* listVolumes(db.environmentId, db.projectId)).filter((row) =>
        memberVolumeIds.includes(row.volumeId),
      );
      const groupsAfterRevert = yield* liveGroups(db.environmentId);
      expect({
        sameService: revertedDb.serviceId === db.serviceId,
        highAvailability: revertedDb.highAvailability,
        hello: yield* probeJson(reverted.url!, "/hello"),
        rows: yield* probeJson(reverted.url!, "/read?rows=1"),
        userGroupMembers: [...reverted.group.serviceIds].sort(),
        userGroupLive: groupsAfterRevert.includes(reverted.group.groupId),
        haGroupLive: groupsAfterRevert.includes(haGroupId!),
        members: yield* Effect.forEach(memberIds, waitUntilServiceGone),
        leftVolumes,
        memberVolumes: memberVolumeIds.length,
      }).toEqual({
        sameService: true,
        highAvailability: undefined,
        hello: { setName: null, primary: true },
        rows: {
          rows: [
            { id: "before-ha", value: "standalone" },
            { id: "during-ha", value: "replica-set" },
          ],
        },
        userGroupMembers: [plain.keep.serviceId, plainDb.serviceId].sort(),
        userGroupLive: true,
        haGroupLive: false,
        members: ["gone", "gone", "gone"],
        leftVolumes: [],
        memberVolumes: 2,
      });
      expect((yield* ping(revertedDb.publicConnectionUri)).ok).toEqual(1);

      const withoutDb = yield* stack.deploy(program({ withDb: false }));
      const groupsAfterDbDelete = yield* liveGroups(db.environmentId);
      expect({
        dbService: yield* waitUntilServiceGone(db.serviceId),
        dbVolume: yield* waitUntilVolumeGone(db.volumeInstanceId),
        keepDeletedAt: (yield* readService(plain.keep.serviceId)).deletedAt,
        userGroupId: withoutDb.group.groupId,
        userGroupMembers: withoutDb.group.serviceIds,
        userGroupLive: groupsAfterDbDelete.includes(withoutDb.group.groupId),
      }).toEqual({
        dbService: "gone",
        dbVolume: "gone",
        keepDeletedAt: null,
        userGroupId: plain.group.groupId,
        userGroupMembers: [plain.keep.serviceId],
        userGroupLive: true,
      });

      yield* stack.destroy();
      const remainingGroups = (yield* projectGroups(db.projectId, (group) => group.id)).filter(
        (id) => id === plain.group.groupId || id === haGroupId,
      );
      expect({
        keepService: yield* waitUntilServiceGone(plain.keep.serviceId),
        remainingGroups,
      }).toEqual({
        keepService: "gone",
        remainingGroups: [],
      });
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:group",
      "provider:railway:mongo",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    // Covers replica-set conversion, Function probe, revert, and cleanup deploys.
    timeout: 1_200_000,
  },
);

const STAGED_MARK = "RM_STAGED_MARK";

const readStagedPatch = Query.fn((environmentId: string) => {
  const staged = RailwayApi.environmentStagedChanges({ environmentId });
  return { status: staged.status, patch: staged.patch };
});

const deleteSharedVariable = Query.fn((projectId: string, environmentId: string, name: string) =>
  RailwayApi.variableDelete({ input: { projectId, environmentId, name } }),
);

const readSharedVariables = Query.fn((projectId: string, environmentId: string) =>
  RailwayApi.variables({ projectId, environmentId, unrendered: true }),
);

const stagedMark = (environmentId: string) =>
  readStagedPatch(environmentId).pipe(
    Effect.map(({ status, patch }) =>
      status === "STAGED" && patch.sharedVariables?.[STAGED_MARK] != null ? "staged" : "gone",
    ),
  );

const removeStagedMark = (projectId: string, environmentId: string) =>
  Effect.gen(function* () {
    const { status, patch } = yield* readStagedPatch(environmentId);
    if (status === "STAGED" && patch.sharedVariables?.[STAGED_MARK] != null) {
      const { [STAGED_MARK]: _mark, ...sharedVariables } = patch.sharedVariables ?? {};
      const { sharedVariables: _all, ...rest } = patch;
      yield* stageChanges(
        environmentId,
        {
          ...rest,
          ...(Object.keys(sharedVariables).length > 0 ? { sharedVariables } : {}),
        },
        false,
      );
    }
    yield* deleteSharedVariable(projectId, environmentId, STAGED_MARK).pipe(
      Effect.catchTag("RailwayNotFound", () => Effect.void),
    );
  }).pipe(Effect.ignore);

test.provider.skipIf(!!process.env.FAST)(
  "converting mongo to highAvailability refuses when unrelated changes are staged and keeps them",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (highAvailability?: boolean) =>
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const db = yield* Railway.Mongo("StagedGuard", {
            project,
            environment,
            ...(highAvailability !== undefined ? { highAvailability } : {}),
          });
          return { db };
        });

      const { db } = yield* stack.deploy(program());
      const { environmentId, projectId } = db;

      yield* Effect.gen(function* () {
        yield* stageChanges(
          environmentId,
          { sharedVariables: { [STAGED_MARK]: { value: "kept" } } },
          true,
        );

        const refused = yield* stack.deploy(program(true)).pipe(Effect.flip);
        const rawShared = yield* readSharedVariables(projectId, environmentId);
        const shared = Redacted.isRedacted(rawShared) ? Redacted.value(rawShared) : rawShared;
        expect({
          refused:
            refused instanceof Railway.MongoStagedChangesPending ? refused._tag : String(refused),
          mark: yield* stagedMark(environmentId),
          committed: shared != null && typeof shared === "object" && STAGED_MARK in shared,
        }).toEqual({
          refused: "Railway.MongoStagedChangesPending",
          mark: "staged",
          committed: false,
        });
      }).pipe(Effect.ensuring(removeStagedMark(projectId, environmentId)));

      yield* stack.destroy();
      expect({
        service: yield* waitUntilServiceGone(db.serviceId),
        volume: yield* waitUntilVolumeGone(db.volumeInstanceId),
      }).toEqual({ service: "gone", volume: "gone" });
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: ["provider:railway", "provider:railway:mongo", "live"],
    timeout: 420_000,
  },
);

const ExtrasProgram = (props: Pick<Railway.MongoProps, "backups" | "volumeSizeMB">) =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const db = yield* Railway.Mongo("Extras", { project, environment, ...props });
    return { db };
  });

inPartition.skipIf(!!process.env.FAST)(
  "backups set railway's schedules and volumeSizeMB grows the volume but never shrinks it",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const { db } = yield* stack.deploy(ExtrasProgram({ backups: ["daily", "weekly"] }));
      const initial = (yield* readVolumeInstance(db.volumeInstanceId)).sizeMB;
      expect([...(yield* readBackupKinds(db.volumeInstanceId))].sort()).toEqual([
        "DAILY",
        "WEEKLY",
      ]);

      const grown = initial * 2;
      yield* stack.deploy(ExtrasProgram({ backups: [], volumeSizeMB: grown }));
      expect({
        kinds: yield* readBackupKinds(db.volumeInstanceId),
        sizeMB: (yield* readVolumeInstance(db.volumeInstanceId)).sizeMB,
      }).toEqual({ kinds: [], sizeMB: grown });

      const shrunk = yield* stack
        .deploy(ExtrasProgram({ volumeSizeMB: initial }))
        .pipe(Effect.flip);
      expect({
        shrunk: shrunk instanceof Railway.MongoVolumeSizeCannotShrink,
        sizeMB: (yield* readVolumeInstance(db.volumeInstanceId)).sizeMB,
      }).toEqual({ shrunk: true, sizeMB: grown });

      yield* stack.destroy();
      expect({
        service: yield* waitUntilServiceGone(db.serviceId),
        volume: yield* waitUntilVolumeGone(db.volumeInstanceId),
      }).toEqual({ service: "gone", volume: "gone" });
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: ["provider:railway", "provider:railway:mongo", "live"],
    timeout: 420_000,
  },
);

const EARLIER_USER = "mongo";
const EARLIER_PASSWORD = "alchemy-earlier-provider";

const createMongoImageService = Query.fn(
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

inPartition.skipIf(!!process.env.FAST)(
  "a mongo the earlier provider made from a plain image fails with the migration error and is left unchanged",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { project, environment } = yield* sharedPartition;
      const name = testName("earlier-mongo");
      const image = "mongo:8.0";

      const earlier = yield* distilled(
        createMongoImageService({
          projectId: project.projectId,
          environmentId: environment.environmentId,
          name,
          image,
          variables: {
            MONGO_INITDB_ROOT_USERNAME: EARLIER_USER,
            MONGO_INITDB_ROOT_PASSWORD: EARLIER_PASSWORD,
          },
        }),
      );

      const observed = yield* Effect.gen(function* () {
        const failed = yield* stack
          .deploy(
            Effect.gen(function* () {
              const { project, environment } = yield* sharedPartition;
              return yield* Railway.Mongo("Db", { project, environment, name }).pipe(adopt(true));
            }),
          )
          .pipe(Effect.flip);
        const service = yield* distilled(readService(earlier.id));
        const after = yield* distilled(readServiceInstance(environment.environmentId, earlier.id));
        yield* stack.destroy();
        return {
          error:
            failed instanceof Railway.MongoTemplateMismatch ? failed.serviceId : String(failed),
          deleted: service.deletedAt != null,
          templateId: service.templateId ?? "",
          image: after.image,
        };
      }).pipe(
        Effect.ensuring(
          distilled(
            waitForPatches(environment.environmentId).pipe(
              Effect.andThen(deleteService(earlier.id)),
            ),
          ).pipe(Effect.ignore),
        ),
      );
      expect(yield* waitUntilServiceGone(earlier.id)).toEqual("gone");
      expect(observed).toEqual({
        error: earlier.id,
        deleted: false,
        templateId: "",
        image,
      });
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:mongo",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 240_000,
  },
);

describe.skipIf(!!process.env.FAST)(
  "ConnectMongo runtime integrations",
  {
    tags: [
      "provider:railway",
      "provider:railway:mongo",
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

    // Db provisioning (32-60s) then the service build and deploy (58-90s+) run serially.
    const fixture = beforeAll(deploy(FixtureStack), { timeout: 300_000 });
    afterAll.skipIf(!!process.env.NO_DESTROY)(destroy(FixtureStack), { timeout: 240_000 });

    test(
      "a Service connects and pings through ConnectMongo",
      Effect.gen(function* () {
        const out = yield* fixture;
        expect(out.serviceId.length).toBeGreaterThan(0);
        expect(out.url).toContain("up.railway.app");

        const fetched = yield* distilled(readService(out.serviceId));
        expect({ id: fetched.id, deletedAt: fetched.deletedAt }).toEqual({
          id: out.serviceId,
          deletedAt: null,
        });

        const vars = yield* distilled(
          readServiceVariables(out.projectId, out.environmentId, out.serviceId),
        );
        expect((vars[Railway.MONGO_URL_SECRET] ?? "").length).toBeGreaterThan(0);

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

        const pingBody = (yield* get("/ping")) as { ok?: boolean };
        expect(pingBody.ok).toEqual(true);

        const health = (yield* get("/health")) as { ok?: number };
        expect(health.ok).toEqual(1);

        const pong = yield* ping(out.publicConnectionUri);
        expect(pong.ok).toEqual(1);
      }).pipe(logLevel),
      { timeout: 120_000 },
    );
  },
);

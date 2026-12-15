import * as Railway from "@alchemy.run/railway";
import { matchesAlchemyPhysicalName } from "@alchemy.run/railway/Metadata";
import { retryVolumeCreateRateLimit } from "@alchemy.run/railway/transient";
import { assert, expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import { adopt, OwnedBySomeoneElse } from "alchemy/AdoptPolicy";
import * as Drift from "alchemy/Drift";
import * as Provider from "alchemy/Provider";
import * as RemovalPolicy from "alchemy/RemovalPolicy";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as Option from "effect/Option";
import { MinimumLogLevel } from "effect/References";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import { testName } from "../names.ts";
import { expectSettled } from "./expectSettled.ts";
import VolumeApiMoved, { MOVED_PATH } from "./fixtures/volume-api-moved.ts";
import VolumeApi, { Data, MARKER, MARKER_FILE, VOLUME_PATH } from "./fixtures/volume-api.ts";
import { expectFound } from "./lookup.ts";
import { makeRailwayPartitionTest } from "./railwayTest.ts";
import { suitePartition, suiteProject } from "./suiteProject.ts";
import { deleteVolumeAndWait, deleteVolumeIfExists, readVolumeInstance } from "./volumeQueries.ts";
import { waitUntilVolumeGone } from "./waitUntilVolumeGone.ts";

const {
  test,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest({ providers: Railway.providers() }, "Volume");

const readPlanLimit = Query.fn((projectId: string) => ({
  limit: RailwayApi.project({ id: projectId }).subscriptionPlanLimit,
}));

const readLatestDeploymentId = Query.fn((environmentId: string, serviceId: string) => ({
  id: RailwayApi.serviceInstance({ environmentId, serviceId }).latestDeployment.pipe(
    Query.map((deployment) => deployment.id),
  ),
}));

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const readProjectVolumes = (projectId: string) =>
  Stream.runCollect(
    Query.items(
      RailwayApi.project({ id: projectId })
        .volumes({ first: 50 })
        .pipe(
          Query.map((volume) => ({
            id: volume.id,
            name: volume.name,
            environmentIds: volume
              .volumeInstances({ first: 10 })
              .pipe(Query.map((instance) => instance.environmentId)),
          })),
        ),
    ),
  ).pipe(Effect.map((volumes) => Array.from(volumes)));

test.provider(
  "create, update, and delete a volume",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (
        mountPath: string,
        placement: "partition" | "primary" | "omitted" = "partition",
        region?: string,
        name?: string,
      ) =>
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const volume = yield* Railway.Volume("Data", {
            project,
            ...(placement === "partition"
              ? { environment }
              : placement === "primary"
                ? { environment: project }
                : {}),
            mountPath,
            ...(region !== undefined ? { region } : {}),
            ...(name !== undefined ? { name } : {}),
          });
          return { project, environment, volume };
        });

      const created = yield* stack.deploy(program("/data"));
      yield* expectSettled(stack, program("/data"));
      yield* expectFound(
        Railway.Volume.lookup({
          projectId: created.volume.projectId,
          environmentId: created.volume.environmentId,
          volumeId: created.volume.volumeId,
        }),
        created.volume,
      );

      expect(created.volume.volumeId).toEqual(expect.any(String));
      expect(created.volume.volumeId.length).toBeGreaterThan(0);
      expect(created.volume.volumeInstanceId).toEqual(expect.any(String));
      expect(created.volume.volumeInstanceId.length).toBeGreaterThan(0);
      expect(created.volume.projectId).toEqual(created.project.projectId);
      expect(created.volume.environmentId).toEqual(created.environment.environmentId);
      expect(created.volume.mountPath).toEqual("/data");
      expect(created.volume.serviceId).toBeUndefined();
      expect(created.volume.name).toEqual(expect.any(String));
      expect(created.volume.name.length).toBeGreaterThan(0);
      expect(created.volume.name.length).toBeLessThanOrEqual(32);
      expect(created.volume.name).toMatch(/^[a-z][a-z0-9-]*$/);
      expect(created.volume.sizeMB).toEqual(expect.any(Number));
      expect(created.volume.createdAt).toEqual(expect.any(String));

      const fetched = yield* readVolumeInstance(created.volume.volumeInstanceId);
      expect(fetched.id).toEqual(created.volume.volumeInstanceId);
      expect(fetched.volumeId).toEqual(created.volume.volumeId);
      expect(fetched.mountPath).toEqual("/data");
      expect(fetched.environmentId).toEqual(created.volume.environmentId);
      expect(fetched.volume.name).toEqual(created.volume.name);
      expect(fetched.volume.projectId).toEqual(created.volume.projectId);
      expect(fetched.serviceId).toBeNull();

      const updated = yield* stack.deploy(program("/app/data"));

      expect(updated.volume.volumeId).toEqual(created.volume.volumeId);
      expect(updated.volume.volumeInstanceId).toEqual(created.volume.volumeInstanceId);
      expect(updated.volume.projectId).toEqual(created.volume.projectId);
      expect(updated.volume.environmentId).toEqual(created.volume.environmentId);
      expect(updated.volume.mountPath).toEqual("/app/data");
      expect(updated.volume.name).toEqual(created.volume.name);

      const fetchedUpdate = yield* readVolumeInstance(updated.volume.volumeInstanceId);
      expect(fetchedUpdate.id).toEqual(updated.volume.volumeInstanceId);
      expect(fetchedUpdate.mountPath).toEqual("/app/data");
      expect(fetchedUpdate.volume.name).toEqual(updated.volume.name);

      const renamedName = testName("vol-ren");
      const renamePlan = yield* stack.plan(
        program("/app/data", "partition", undefined, renamedName),
      );
      expect(renamePlan.resources.Data?.action).toEqual("update");
      const renamed = yield* stack.deploy(
        program("/app/data", "partition", undefined, renamedName),
      );
      expect({
        volumeId: renamed.volume.volumeId,
        volumeInstanceId: renamed.volume.volumeInstanceId,
        createdAt: renamed.volume.createdAt,
        name: renamed.volume.name,
      }).toEqual({
        volumeId: created.volume.volumeId,
        volumeInstanceId: created.volume.volumeInstanceId,
        createdAt: created.volume.createdAt,
        name: renamedName,
      });
      expect((yield* readVolumeInstance(renamed.volume.volumeInstanceId)).volume.name).toEqual(
        renamedName,
      );

      const keepNamePlan = yield* stack.plan(program("/app/data"));
      expect(keepNamePlan.resources.Data?.action).toEqual("update");
      const keptName = yield* stack.deploy(program("/app/data"));
      expect({
        volumeId: keptName.volume.volumeId,
        volumeInstanceId: keptName.volume.volumeInstanceId,
        name: keptName.volume.name,
      }).toEqual({
        volumeId: created.volume.volumeId,
        volumeInstanceId: created.volume.volumeInstanceId,
        name: renamedName,
      });
      expect((yield* readVolumeInstance(keptName.volume.volumeInstanceId)).volume.name).toEqual(
        renamedName,
      );
      yield* expectSettled(stack, program("/app/data"));

      const explicit = yield* stack.plan(program("/app/data", "primary"));
      const fallback = yield* stack.plan(program("/app/data", "omitted"));
      expect({
        explicit: explicit.resources.Data?.action,
        fallback: fallback.resources.Data?.action,
      }).toEqual({ explicit: "replace", fallback: "replace" });

      // No Service mounts this Volume, so Railway cannot move it, and a replace would delete its data.
      expect(updated.volume.region).toEqual(expect.any(String));
      const otherRegion = updated.volume.region === TO_REGION ? FROM_REGION : TO_REGION;
      const moved = yield* stack
        .deploy(program("/app/data", "partition", otherRegion))
        .pipe(Effect.flip);
      expect(moved).toMatchObject({
        _tag: "Railway.VolumeRegionImmutable",
        volumeId: created.volume.volumeId,
        region: updated.volume.region,
        requested: otherRegion,
      });

      const attached = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
          });
          const volume = yield* Railway.Volume("Data", {
            project,
            environment,
            mountPath: "/app/data",
            service: api,
          });
          return { api, volume };
        }),
      );
      expect(attached.volume.volumeId).toEqual(created.volume.volumeId);
      expect(attached.volume.serviceId).toEqual(attached.api.serviceId);
      expect((yield* readVolumeInstance(created.volume.volumeInstanceId)).serviceId).toEqual(
        attached.api.serviceId,
      );

      const onWorker = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          yield* Railway.Service("Api", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
          });
          const worker = yield* Railway.Service("Worker", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
          });
          const volume = yield* Railway.Volume("Data", {
            project,
            environment,
            mountPath: "/app/data",
            service: worker,
          });
          return { worker, volume };
        }),
      );
      expect(onWorker.volume.volumeId).toEqual(created.volume.volumeId);
      expect(onWorker.volume.serviceId).toEqual(onWorker.worker.serviceId);
      expect((yield* readVolumeInstance(created.volume.volumeInstanceId)).serviceId).toEqual(
        onWorker.worker.serviceId,
      );

      const replaced = yield* stack.deploy(
        Effect.gen(function* () {
          const { project } = yield* suitePartition;
          const other = yield* Railway.Environment("Other", { project });
          const volume = yield* Railway.Volume("Data", {
            project,
            environment: other,
            mountPath: "/app/data",
          });
          return { other, volume };
        }),
      );
      expect(replaced.volume.environmentId).toEqual(replaced.other.environmentId);
      expect(replaced.volume.volumeId).not.toEqual(created.volume.volumeId);
      expect((yield* readVolumeInstance(replaced.volume.volumeInstanceId)).environmentId).toEqual(
        replaced.other.environmentId,
      );
      expect(yield* waitUntilVolumeGone(created.volume.volumeInstanceId)).toEqual("gone");

      yield* stack.destroy();

      const gone = yield* waitUntilVolumeGone(replaced.volume.volumeInstanceId);
      expect(gone).toEqual("gone");
      // Deleting Other releases the volume instance Railway kept pending deletion.
      expect(
        yield* waitUntilProjectDropsVolume(created.volume.projectId, replaced.volume.volumeId),
      ).toEqual(false);
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:volume",
      "live",
    ],
    timeout: 360_000,
  },
);

test.provider(
  "list() returns a volume with its instance, mount path and name",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { volume } = yield* stack.deploy(
        Effect.gen(function* () {
          const project = yield* Railway.Project("Listed");
          const volume = yield* Railway.Volume("Data", {
            project,
            environment: project,
            mountPath: "/data",
          });
          return { volume };
        }),
      );

      const provider = yield* Provider.findProvider(Railway.Volume);
      const found = (yield* provider.list()).find((row) => row.volumeId === volume.volumeId);
      expect(found).toMatchObject({
        volumeInstanceId: volume.volumeInstanceId,
        mountPath: "/data",
        name: volume.name,
      });

      yield* stack.destroy();
    }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:project", "provider:railway:volume", "live"],
    timeout: 120_000,
  },
);

inPartition(
  "refuse a second volume on a service",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const mounted = Effect.gen(function* () {
        const { project, environment } = yield* sharedPartition;
        const api = yield* Railway.Service("Api", {
          project,
          environment,
          image: "hashicorp/http-echo",
          port: 5678,
          publicDomain: false,
        });
        const data = yield* Railway.Volume("Data", {
          project,
          environment,
          mountPath: "/data",
          service: api,
        });
        return { project, environment, api, data };
      });
      const created = yield* stack.deploy(mounted);

      // Attaching the Volume makes Railway roll a deployment the Service never recorded; that is not drift.
      const latest = yield* readLatestDeploymentId(
        created.api.environmentId,
        created.api.serviceId,
      ).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (latest) => latest.id != null && latest.id !== created.api.deploymentId,
          times: 10,
        }),
      );
      expect(latest.id).toEqual(expect.any(String));
      expect(latest.id).not.toEqual(created.api.deploymentId);
      yield* expectSettled(stack, mounted);

      const projectId = created.project.projectId;
      const cacheName = testName("cache");
      const before = new Set((yield* readProjectVolumes(projectId)).map((volume) => volume.id));
      const result = yield* Effect.result(
        stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const api = yield* Railway.Service("Api", {
              project,
              environment,
              image: "hashicorp/http-echo",
              port: 5678,
              publicDomain: false,
            });
            const data = yield* Railway.Volume("Data", {
              project,
              environment,
              mountPath: "/data",
              service: api,
            });
            const cache = yield* Railway.Volume("Cache", {
              project,
              environment,
              name: cacheName,
              mountPath: "/cache",
              service: api,
            });
            return { project, environment, api, data, cache };
          }),
        ),
      );

      expect(created.data.serviceId).toEqual(created.api.serviceId);
      expect(Result.isFailure(result)).toEqual(true);
      if (Result.isFailure(result)) {
        expect(result.failure._tag).toEqual("Railway.MultipleVolumes");
      }
      // Railway can create the refused volume anyway, in no environment, so the project would keep it.
      const unattached = yield* readProjectVolumes(projectId).pipe(
        Effect.map((volumes) =>
          volumes
            .filter(
              (volume) =>
                !before.has(volume.id) &&
                volume.environmentIds.length === 0 &&
                (volume.name === cacheName || !matchesAlchemyPhysicalName(volume.name)),
            )
            .map((volume) => volume.id),
        ),
        Effect.repeat({
          until: (ids) => ids.length === 0,
          schedule: Schedule.spaced("2 seconds"),
          times: 5,
        }),
      );
      expect(unattached).toEqual([]);

      expect(created.data.region).toEqual(expect.any(String));
      const otherRegion = created.data.region === TO_REGION ? FROM_REGION : TO_REGION;
      const moving = yield* stack.plan(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
            region: otherRegion,
          });
          const data = yield* Railway.Volume("Data", {
            project,
            environment,
            mountPath: "/data",
            service: api,
            region: otherRegion,
          });
          return { project, environment, api, data };
        }),
      );
      expect(moving.resources.Data?.action).toEqual("update");

      yield* stack.destroy();
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:volume",
      "live",
    ],
    timeout: 180_000,
  },
);

const HostedVolume = (mountPath: string) =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const api = yield* Railway.Service("Api", {
      project,
      environment,
      image: "hashicorp/http-echo",
      publicDomain: false,
    });
    const volume = yield* Railway.Volume("Data", { project, environment, mountPath, service: api });
    return { project, environment, api, volume };
  });

const waitUntilVolumeReady = (volumeInstanceId: string) =>
  readVolumeInstance(volumeInstanceId).pipe(
    Effect.repeat({
      schedule: Schedule.spaced("5 seconds"),
      until: (instance) => instance.state === "READY",
      times: 24,
    }),
  );

const readVolumeMounts = Query.fn((environmentId: string, projectId: string) =>
  RailwayApi.environment({ id: environmentId, projectId })
    .volumeInstances({ first: 50 })
    .pipe(
      Query.map((instance) => ({
        volumeId: instance.volumeId,
        volumeName: instance.volume.name,
        serviceId: instance.serviceId,
        state: instance.state,
        deletedAt: instance.deletedAt,
      })),
    ),
);

const createVolume = (input: { projectId: string; environmentId: string; mountPath: string }) =>
  Query.fn(() => {
    const volume = RailwayApi.volumeCreate({ input });
    return { id: volume.id, name: volume.name };
  })().pipe(retryVolumeCreateRateLimit);

const mountVolume = Query.fn((volumeId: string, environmentId: string, serviceId: string | null) =>
  RailwayApi.volumeInstanceUpdate({ volumeId, environmentId, input: { serviceId } }),
);

inPartition(
  "a Volume change does not follow a volume attached by hand in place of its own",
  (stack) => {
    const strays: Array<{ volumeId: string; environmentId: string; projectId: string }> = [];
    const cleanup = Effect.suspend(() =>
      Effect.forEach(strays, (volume) => deleteVolumeIfExists(volume).pipe(Effect.ignore)),
    );
    return Effect.gen(function* () {
      yield* stack.destroy();

      const base = yield* stack.deploy(HostedVolume("/data"));
      const ready = yield* waitUntilVolumeReady(base.volume.volumeInstanceId);
      expect(ready.state).toEqual("READY");
      const { environmentId } = base.environment;
      const { projectId } = base.project;

      const { id: foreign } = yield* createVolume({
        projectId,
        environmentId,
        mountPath: "/data",
      });
      strays.push({ volumeId: foreign, environmentId, projectId });
      const mountedOn = (serviceId: string, until: (ids: ReadonlyArray<string>) => boolean) =>
        readVolumeMounts(environmentId, projectId).pipe(
          Effect.map((rows) =>
            rows
              .filter((row) => row.deletedAt == null && row.serviceId === serviceId)
              .map((row) => row.volumeId),
          ),
          Effect.repeat({ schedule: Schedule.spaced("6 seconds"), until, times: 10 }),
        );
      yield* mountVolume(base.volume.volumeId, environmentId, null);
      expect(yield* mountedOn(base.api.serviceId, (ids) => ids.length === 0)).toEqual([]);
      yield* mountVolume(foreign, environmentId, base.api.serviceId);
      expect(
        yield* mountedOn(base.api.serviceId, (ids) => ids.length === 1 && ids[0] === foreign),
      ).toEqual([foreign]);

      const refused = yield* stack.deploy(HostedVolume("/data2")).pipe(Effect.flip);
      expect(refused._tag).toEqual("Railway.MultipleVolumes");
      const rows = (yield* readVolumeMounts(environmentId, projectId)).filter(
        (row) => row.deletedAt == null,
      );
      expect(
        rows.filter((row) => row.serviceId === base.api.serviceId).map((row) => row.volumeId),
      ).toEqual([foreign]);
      expect(rows.find((row) => row.volumeId === base.volume.volumeId)?.volumeName).toEqual(
        base.volume.name,
      );

      yield* cleanup;
      yield* stack.destroy();
    }).pipe(
      Effect.ensuring(
        cleanup.pipe(Effect.ignore, Effect.andThen(stack.destroy().pipe(Effect.ignore))),
      ),
      logLevel,
    );
  },
  {
    tags: ["provider:railway", "provider:railway:service", "provider:railway:volume", "live"],
    timeout: 300_000,
  },
);

// Builds and redeploys a hosted Service across two stacks, so skip under FAST=1 quick runs.
test.provider.skipIf(!!process.env.FAST)(
  "MountVolume attaches a disk to a hosted Service",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const data = yield* Data;
          const api = yield* VolumeApi;
          return { data, api };
        }),
      );

      expect(created.data.volumeId.length).toBeGreaterThan(0);
      // Volume is created disconnected; MountVolume attaches it from
      // the Service. Resource attrs are not refreshed after that bind.
      expect(created.data.serviceId).toBeUndefined();
      expect(created.data.mountPath).toEqual(VOLUME_PATH);
      expect(created.api.url).toEqual(expect.any(String));
      expect(created.api.url).toContain("up.railway.app");

      const fetched = yield* readVolumeInstance(created.data.volumeInstanceId);
      expect(fetched.serviceId).toEqual(created.api.serviceId);
      expect(fetched.mountPath).toEqual(VOLUME_PATH);
      expect(fetched.volumeId).toEqual(created.data.volumeId);

      // The attach belongs to the host Service, so the Volume does not report it.
      const drift = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      yield* Effect.log(`Volume reads back ${drift.resources.Data?.action}`);
      expect(drift.resources.Data?.attr?.serviceId).toBeUndefined();

      // Diff is pure over props/output, so passing the host service plans a region update, never a replace.
      expect(fetched.region).toEqual(expect.any(String));
      const otherRegion = fetched.region === TO_REGION ? FROM_REGION : TO_REGION;
      const moving = yield* stack.plan(
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const data = yield* Railway.Volume("Data", {
            project,
            environment,
            service: created.api,
            mountPath: VOLUME_PATH,
            region: otherRegion,
          });
          return { data };
        }),
      );
      expect(moving.resources.Data?.action).toEqual("update");

      const client = yield* HttpClient.HttpClient;
      const health = yield* client.get(`${created.api.url}/health`).pipe(
        Effect.retry({ schedule: Schedule.spaced("4 seconds"), times: 10 }),
        Effect.repeat({
          schedule: Schedule.spaced("4 seconds"),
          until: (res) => res.status === 200,
          times: 10,
        }),
      );
      expect(health.status).toEqual(200);

      const put = yield* client.execute(
        HttpClientRequest.put(`${created.api.url}/${MARKER_FILE}`).pipe(
          HttpClientRequest.bodyText(MARKER),
        ),
      );
      expect(put.status).toEqual(204);

      const got = yield* client.get(`${created.api.url}/${MARKER_FILE}`);
      expect(got.status).toEqual(200);
      expect(yield* got.text).toEqual(MARKER);

      const moved = yield* stack.deploy(
        Effect.gen(function* () {
          const data = yield* Data;
          const api = yield* VolumeApiMoved;
          return { data, api };
        }),
      );
      expect(moved.api.serviceId).toEqual(created.api.serviceId);
      const remounted = yield* readVolumeInstance(created.data.volumeInstanceId);
      expect(remounted.volumeId).toEqual(created.data.volumeId);
      expect(remounted.serviceId).toEqual(created.api.serviceId);
      expect(remounted.mountPath).toEqual(MOVED_PATH);

      yield* stack.destroy();

      const gone = yield* waitUntilVolumeGone(created.data.volumeInstanceId);
      expect(gone).toEqual("gone");
      expect(
        yield* waitUntilProjectDropsVolume(created.data.projectId, created.data.volumeId),
      ).toEqual(false);
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:mountvolume",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:volume",
      "live",
    ],
    timeout: 360_000,
  },
);

const environmentVolumeRows = Query.fn((environmentId: string, projectId: string) =>
  RailwayApi.environment({ id: environmentId, projectId })
    .volumeInstances({ first: 50 })
    .pipe(
      Query.map((instance) => ({
        id: instance.id,
        volumeId: instance.volumeId,
        name: instance.volume.name,
        state: instance.state,
        deletedAt: instance.deletedAt,
        isPendingDeletion: instance.isPendingDeletion,
      })),
    ),
);

const findVolumeRow = (environmentId: string, projectId: string, volumeId: string) =>
  environmentVolumeRows(environmentId, projectId).pipe(
    Effect.map((rows) => rows.find((row) => row.volumeId === volumeId && row.deletedAt == null)),
  );

const projectVolumeInstances = (projectId: string, volumeId: string) =>
  Stream.runCollect(
    Query.items(
      RailwayApi.project({ id: projectId })
        .volumes({ first: 50 })
        .pipe(
          Query.map((volume) => ({
            id: volume.id,
            instances: volume.volumeInstances({ first: 50 }).pipe(
              Query.map((instance) => ({
                deletedAt: instance.deletedAt,
                isPendingDeletion: instance.isPendingDeletion,
                state: instance.state,
              })),
            ),
          })),
        ),
    ),
  ).pipe(
    Effect.map((volumes) => {
      const volume = Array.from(volumes).find((listed) => listed.id === volumeId);
      return volume === undefined ? undefined : (volume.instances ?? []);
    }),
  );

// Railway keeps a removed instance pending deletion (READY, `isPendingDeletion`, `deletedAt` 48 hours
// ahead), and like the provider's volume delete this counts it as still holding the volume.
const projectHoldsVolume = (projectId: string, volumeId: string) =>
  projectVolumeInstances(projectId, volumeId).pipe(
    Effect.map(
      (instances) =>
        instances !== undefined &&
        (instances.length === 0 ||
          instances.some(
            (instance) =>
              instance.state !== "DELETED" &&
              instance.state !== "DELETING" &&
              (instance.isPendingDeletion || instance.deletedAt == null),
          )),
    ),
  );

const waitUntilProjectDropsVolume = (projectId: string, volumeId: string) =>
  projectHoldsVolume(projectId, volumeId).pipe(
    Effect.repeat({
      schedule: Schedule.spaced("3 seconds"),
      until: (held) => !held,
      times: 10,
    }),
    Effect.tap((held) =>
      held
        ? projectVolumeInstances(projectId, volumeId).pipe(
            Effect.flatMap((instances) =>
              Effect.logInfo(`volume ${volumeId} still held: ${JSON.stringify(instances)}`),
            ),
          )
        : Effect.void,
    ),
  );

// `volumeDelete` drops the volume from every environment, the fork's copy included.
test.provider(
  "removing a volume from its environment keeps a fork's copy",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (stage: "source" | "fork" | "sourceRemoved" | "forkRemoved") =>
        Effect.gen(function* () {
          const project = yield* suiteProject;
          const environment = yield* Railway.Environment("Source", { project });
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
          });
          const data =
            stage === "sourceRemoved" || stage === "forkRemoved"
              ? undefined
              : yield* Railway.Volume("Data", {
                  project,
                  environment,
                  mountPath: "/data",
                  service: api,
                });
          const fork =
            stage === "source" || stage === "forkRemoved"
              ? undefined
              : yield* Railway.Environment("Fork", {
                  project,
                  sourceEnvironmentId: environment.environmentId,
                });
          return { project, environment, api, data, fork };
        });

      const source = yield* stack.deploy(program("source"));
      assert(source.data !== undefined);
      const { projectId, environmentId, volumeId } = source.data;

      const forked = yield* stack.deploy(program("fork"));
      assert(forked.fork !== undefined);
      const forkEnvironmentId = forked.fork.environmentId;
      // Railway can take over 20 s to list the fork's copy.
      const forkCopy = yield* findVolumeRow(forkEnvironmentId, projectId, volumeId).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("6 seconds"),
          until: (row) => row !== undefined,
          times: 10,
        }),
      );
      assert(forkCopy !== undefined);

      yield* stack.deploy(program("sourceRemoved"));

      const sourceRow = yield* findVolumeRow(environmentId, projectId, volumeId);
      const forkRow = yield* findVolumeRow(forkEnvironmentId, projectId, volumeId).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("5 seconds"),
          until: (row) => row === undefined || row.state === "READY",
          times: 24,
        }),
      );
      expect({
        sourceRow,
        forkRow: forkRow === undefined ? undefined : { id: forkRow.id, state: forkRow.state },
      }).toEqual({
        sourceRow: undefined,
        forkRow: { id: forkCopy.id, state: "READY" },
      });
      // A project-wide delete can reach the fork's copy a moment after it first reads READY.
      const laterStates = yield* Effect.forEach([1, 2, 3], () =>
        findVolumeRow(forkEnvironmentId, projectId, volumeId).pipe(
          Effect.delay("3 seconds"),
          Effect.map((row) => row?.state),
        ),
      );
      expect({
        laterStates,
        held: yield* projectHoldsVolume(projectId, volumeId),
      }).toEqual({ laterStates: ["READY", "READY", "READY"], held: true });

      yield* stack.deploy(program("forkRemoved"));
      // Railway can take over 10 s to mark the fork's copy gone.
      expect(yield* waitUntilVolumeGone(forkCopy.id, "3 seconds", 20)).toEqual("gone");

      yield* stack.destroy();
      expect(yield* waitUntilProjectDropsVolume(projectId, volumeId)).toEqual(false);
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:volume",
      "live",
    ],
    timeout: 300_000,
  },
);

// Railway's volumeCreate takes no size and silently clamps one above the plan's `volumes.maxSizeMB`.
inPartition(
  "sizeMB above the plan maximum is refused before any Volume is created",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const sized = (sizeMB: number | undefined) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const volume = yield* Railway.Volume("Data", {
            project,
            environment,
            mountPath: "/data",
            ...(sizeMB !== undefined ? { sizeMB } : {}),
          });
          return { volume };
        });

      const { project, environment } = yield* sharedPartition;
      const { limit } = yield* readPlanLimit(project.projectId);
      const maxSizeMB = (limit as { volumes?: { maxSizeMB?: unknown } } | null)?.volumes?.maxSizeMB;
      assert(typeof maxSizeMB === "number", "the project's plan reports volumes.maxSizeMB");
      const requestedMB = maxSizeMB + 1000;

      const overCreate = yield* Effect.result(stack.deploy(sized(requestedMB)));
      const left = yield* environmentVolumeRows(environment.environmentId, project.projectId);
      expect({
        failure: Result.isFailure(overCreate) ? overCreate.failure : "succeeded",
        volumes: left.filter((volume) => volume.deletedAt == null),
      }).toMatchObject({
        failure: { _tag: "Railway.VolumeSizeOverPlanLimit", requestedMB, maxSizeMB },
        volumes: [],
      });

      const created = yield* stack.deploy(sized(undefined));
      const overUpdate = yield* Effect.result(stack.deploy(sized(requestedMB)));
      expect(Result.isFailure(overUpdate) ? overUpdate.failure : "succeeded").toMatchObject({
        _tag: "Railway.VolumeSizeOverPlanLimit",
        requestedMB,
        maxSizeMB,
      });
      const fetched = yield* readVolumeInstance(created.volume.volumeInstanceId);
      expect(fetched.sizeMB).toEqual(created.volume.sizeMB);

      yield* stack.destroy();
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:volume",
      "live",
    ],
    timeout: 180_000,
  },
);

// A mounted Volume migrates with its Service's deploy; Railway ignores a region change on an unmounted one.
const FROM_REGION = "us-east4-eqdc4a";
const TO_REGION = "europe-west4-drams3a";

// Slow: Railway migrates the mounted volume and redeploys its Service in the new region.
inPartition.skipIf(!!process.env.FAST)(
  "changing region moves a mounted Volume with its Service",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (region: string) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
            region,
          });
          const data = yield* Railway.Volume("Data", {
            project,
            environment,
            mountPath: "/data",
            service: api,
            region,
          });
          return { api, data };
        });

      const created = yield* stack.deploy(program(FROM_REGION));
      const moved = yield* stack.deploy(program(TO_REGION));
      const fetched = yield* readVolumeInstance(moved.data.volumeInstanceId);
      expect({
        volumeId: moved.data.volumeId,
        serviceId: fetched.serviceId,
        region: fetched.region,
        state: fetched.state,
      }).toEqual({
        volumeId: created.data.volumeId,
        serviceId: created.api.serviceId,
        region: TO_REGION,
        state: "READY",
      });

      yield* stack.destroy();
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:volume",
      "live",
    ],
    timeout: 360_000,
  },
);

const renameVolume = Query.fn((volumeId: string, name: string) => ({
  id: RailwayApi.volumeUpdate({ volumeId, input: { name } }).id,
}));

inPartition(
  "a Volume deleted outside alchemy reads missing and a forced redeploy makes a new one",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = Effect.gen(function* () {
        const { project, environment } = yield* sharedPartition;
        const volume = yield* Railway.Volume("Data", { project, environment, mountPath: "/data" });
        return { volume };
      });
      const created = yield* stack.deploy(program);
      const { volumeId, volumeInstanceId, name } = created.volume;

      yield* renameVolume(volumeId, `${name}-gone`);
      expect(yield* deleteVolumeAndWait(volumeId, volumeInstanceId)).toEqual("gone");
      const detected = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(detected.resources.Data?.action).toEqual("missing");

      const redeployed = yield* stack.deploy(program, { force: true });
      expect(redeployed.volume.volumeId).not.toEqual(volumeId);
      expect(redeployed.volume.name).toEqual(name);
      expect((yield* readVolumeInstance(redeployed.volume.volumeInstanceId)).volumeId).toEqual(
        redeployed.volume.volumeId,
      );

      yield* stack.destroy();
      expect(yield* waitUntilVolumeGone(redeployed.volume.volumeInstanceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:volume",
      "live",
    ],
    timeout: 180_000,
  },
);

inPartition(
  "a Volume deleted outside alchemy keeps its name held, and a redeploy fails with VolumeNamePendingDeletion",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = Effect.gen(function* () {
        const { project, environment } = yield* sharedPartition;
        const volume = yield* Railway.Volume("Held", { project, environment, mountPath: "/data" });
        return { environment, volume };
      });
      const created = yield* stack.deploy(program);
      const { volumeId, volumeInstanceId, name, projectId } = created.volume;
      const environmentId = created.environment.environmentId;

      expect(yield* deleteVolumeAndWait(volumeId, volumeInstanceId)).toEqual("gone");

      const refused = yield* stack.deploy(program, { force: true }).pipe(Effect.flip);
      assert(refused instanceof Railway.VolumeNamePendingDeletion);
      yield* Effect.logInfo(
        `held name ${refused.resourceName}: volumeId=${refused.volumeId ?? "unlisted"} deletedAt=${refused.deletedAt ?? "unlisted"}`,
      );
      expect(refused.resourceName).toEqual(name);
      if (refused.volumeId !== undefined) {
        expect(refused.volumeId).toEqual(volumeId);
        expect(refused.environmentId).toEqual(environmentId);
        expect(Option.isSome(DateTime.make(refused.deletedAt ?? ""))).toBe(true);
      }

      const live = yield* environmentVolumeRows(environmentId, projectId).pipe(
        Effect.map((rows) => rows.filter((row) => row.deletedAt == null && !row.isPendingDeletion)),
      );
      expect(live).toEqual([]);

      yield* stack.destroy();
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:volume",
      "live",
    ],
    timeout: 180_000,
  },
);

inPartition(
  "Volumes created together in one deploy all land, past Railway's volume-create throttle",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const volumes = yield* Effect.all(
            ["A", "B", "C", "D", "E"].map((id) =>
              Railway.Volume(`Burst${id}`, { project, environment, mountPath: `/burst-${id}` }),
            ),
            { concurrency: "unbounded" },
          );
          return { volumes };
        }),
      );
      expect(created.volumes).toHaveLength(5);
      for (const volume of created.volumes) {
        expect((yield* readVolumeInstance(volume.volumeInstanceId)).volumeId).toEqual(
          volume.volumeId,
        );
      }

      yield* stack.destroy();
      for (const volume of created.volumes) {
        expect(yield* waitUntilVolumeGone(volume.volumeInstanceId)).toEqual("gone");
      }
    }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:volume", "live"],
    timeout: 180_000,
  },
);

test.provider(
  "renaming the Volume's Environment keeps the Volume",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (name?: string) =>
        Effect.gen(function* () {
          const project = yield* suiteProject;
          const environment = yield* Railway.Environment(
            "VolumeHome",
            name === undefined ? { project } : { project, name },
          );
          const data = yield* Railway.Volume("Data", { project, environment, mountPath: "/data" });
          return { environment, data };
        });

      const created = yield* stack.deploy(program());
      const renamed =
        created.environment.name.slice(0, -1) +
        (created.environment.name.endsWith("z") ? "y" : "z");
      const plan = yield* stack.plan(program(renamed));
      expect(plan.resources.VolumeHome?.action).toEqual("update");

      const updated = yield* stack.deploy(program(renamed));
      expect(updated.environment.environmentId).toEqual(created.environment.environmentId);
      expect(updated.data.volumeInstanceId).toEqual(created.data.volumeInstanceId);
      const fetched = yield* readVolumeInstance(created.data.volumeInstanceId);
      expect(fetched.volumeId).toEqual(created.data.volumeId);
      expect(fetched.environmentId).toEqual(created.environment.environmentId);

      yield* stack.destroy();
      expect(yield* waitUntilVolumeGone(created.data.volumeInstanceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:volume",
      "live",
    ],
    timeout: 240_000,
  },
);

// With `moved`, the Volume goes to an environment the same deploy creates, so its
// environment id is still unknown when the plan is made.
const protectedMoveProgram = (options: { moved: boolean; protect: boolean }) =>
  Effect.gen(function* () {
    const { project, environment } = yield* suitePartition;
    const target = options.moved ? yield* Railway.Environment("Target", { project }) : environment;
    yield* Railway.Volume("Moved", { project, environment: target, mountPath: "/data" }).pipe(
      RemovalPolicy.protect(options.protect),
    );
  });

test.provider(
  "protect() refuses moving a Volume to an environment created in the same deploy",
  (stack) => {
    let isProtected = false;
    return Effect.gen(function* () {
      yield* stack.destroy();
      isProtected = true;
      yield* stack.deploy(protectedMoveProgram({ moved: false, protect: true }));

      const outcome = yield* stack.plan(protectedMoveProgram({ moved: true, protect: true })).pipe(
        Effect.map((plan) => ({ planned: plan.resources.Moved?.action })),
        Effect.catchIf(
          (error): error is RemovalPolicy.ProtectedResource =>
            error instanceof RemovalPolicy.ProtectedResource,
          (error) => Effect.succeed({ refused: error.resources }),
        ),
      );
      expect(outcome).toEqual({ refused: [{ fqn: "Moved", action: "replace" }] });

      yield* stack.deploy(protectedMoveProgram({ moved: false, protect: false }));
      isProtected = false;
      yield* stack.destroy();
    }).pipe(
      Effect.ensuring(
        Effect.suspend(() =>
          isProtected
            ? stack
                .deploy(protectedMoveProgram({ moved: false, protect: false }))
                .pipe(Effect.ignore, Effect.andThen(stack.destroy().pipe(Effect.ignore)))
            : stack.destroy().pipe(Effect.ignore),
        ),
      ),
      logLevel,
    );
  },
  {
    tags: ["provider:railway", "provider:railway:volume", "live"],
    timeout: 240_000,
  },
);

inPartition(
  "adopting a volume created outside alchemy keeps its name and attaches with MountVolume",
  (stack) => {
    const strays: Array<{ volumeId: string; environmentId: string; projectId: string }> = [];
    const cleanup = Effect.suspend(() =>
      Effect.forEach(strays, (volume) => deleteVolumeIfExists(volume).pipe(Effect.ignore)),
    );
    return Effect.gen(function* () {
      yield* stack.destroy();

      const { project, environment } = yield* sharedPartition;
      const { projectId } = project;
      const { environmentId } = environment;

      const created = yield* createVolume({
        projectId,
        environmentId,
        mountPath: "/data",
      });
      strays.push({ volumeId: created.id, environmentId, projectId });

      const foreignRow = yield* findVolumeRow(environmentId, projectId, created.id).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("5 seconds"),
          until: (row) => row !== undefined && row.state === "READY",
          times: 24,
        }),
      );
      assert(foreignRow !== undefined);
      const foreignName = foreignRow.name;
      expect(foreignName.length).toBeGreaterThan(0);

      const missingVolumeId = "00000000-0000-0000-0000-000000000000";
      const missingResult = yield* Effect.result(
        stack.deploy(
          Effect.gen(function* () {
            const data = yield* Railway.Volume("Data", {
              project,
              environment,
              mountPath: "/data",
              volumeId: missingVolumeId,
            });
            return { data };
          }),
        ),
      );
      const missingFailure = Result.isFailure(missingResult) ? missingResult.failure : "succeeded";
      expect(missingFailure).toBeInstanceOf(Railway.AdoptedVolumeNotFound);
      expect((missingFailure as Railway.AdoptedVolumeNotFound)._tag).toEqual(
        "Railway.AdoptedVolumeNotFound",
      );
      yield* stack.destroy();

      const refusedByName = yield* Effect.result(
        stack.deploy(
          Effect.gen(function* () {
            const data = yield* Railway.Volume("Data", {
              project,
              environment,
              mountPath: "/data",
              name: foreignName,
            });
            return { data };
          }),
        ),
      );
      expect(Result.isFailure(refusedByName) ? refusedByName.failure : "succeeded").toBeInstanceOf(
        OwnedBySomeoneElse,
      );

      const liveBeforeAdopt = (yield* environmentVolumeRows(environmentId, projectId)).filter(
        (row) => row.deletedAt == null && !row.isPendingDeletion,
      );
      expect(liveBeforeAdopt.map((row) => ({ volumeId: row.volumeId, name: row.name }))).toEqual([
        { volumeId: created.id, name: foreignName },
      ]);

      const adoptedByIdProgram = Effect.gen(function* () {
        const partition = yield* sharedPartition;
        const data = yield* Railway.Volume("Data", {
          project: partition.project,
          environment: partition.environment,
          mountPath: "/app/data",
          volumeId: created.id,
        }).pipe(RemovalPolicy.retain());
        const api = yield* Railway.Service(
          "Api",
          {
            project: partition.project,
            environment: partition.environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
          },
          Railway.MountVolume(data, { path: "/app/data" }).pipe(
            Effect.as({}),
            Effect.provide(Railway.MountVolumeLive),
          ),
        );
        return { data, api };
      });

      const adopted = yield* stack.deploy(adoptedByIdProgram);
      expect({
        volumeId: adopted.data.volumeId,
        volumeInstanceId: adopted.data.volumeInstanceId,
        name: adopted.data.name,
        mountPath: adopted.data.mountPath,
      }).toEqual({
        volumeId: created.id,
        volumeInstanceId: foreignRow.id,
        name: foreignName,
        mountPath: "/app/data",
      });

      const mountedInstance = yield* readVolumeInstance(adopted.data.volumeInstanceId);
      expect({
        volumeId: mountedInstance.volumeId,
        name: mountedInstance.volume.name,
        serviceId: mountedInstance.serviceId,
        mountPath: mountedInstance.mountPath,
      }).toEqual({
        volumeId: created.id,
        name: foreignName,
        serviceId: adopted.api.serviceId,
        mountPath: "/app/data",
      });

      const liveAfterAdopt = (yield* environmentVolumeRows(environmentId, projectId)).filter(
        (row) => row.deletedAt == null && !row.isPendingDeletion,
      );
      expect(liveAfterAdopt.map((row) => row.volumeId)).toEqual([created.id]);

      yield* expectSettled(stack, adoptedByIdProgram);

      yield* stack.destroy();
      const retainedRow = yield* findVolumeRow(environmentId, projectId, created.id);
      expect(
        retainedRow === undefined
          ? undefined
          : { volumeId: retainedRow.volumeId, name: retainedRow.name },
      ).toEqual({ volumeId: created.id, name: foreignName });

      const adoptedByNameProgram = Effect.gen(function* () {
        const partition = yield* sharedPartition;
        const data = yield* Railway.Volume("Data", {
          project: partition.project,
          environment: partition.environment,
          mountPath: "/app/data",
          name: foreignName,
        }).pipe(adopt(true));
        return { data };
      });

      const reAdopted = yield* stack.deploy(adoptedByNameProgram);
      expect({
        volumeId: reAdopted.data.volumeId,
        name: reAdopted.data.name,
      }).toEqual({
        volumeId: created.id,
        name: foreignName,
      });
      yield* expectSettled(stack, adoptedByNameProgram);

      yield* stack.destroy();
      expect(yield* waitUntilVolumeGone(foreignRow.id)).toEqual("gone");
    }).pipe(
      Effect.ensuring(
        Effect.all([stack.destroy().pipe(Effect.ignore), cleanup.pipe(Effect.ignore)], {
          discard: true,
        }),
      ),
      logLevel,
    );
  },
  {
    tags: [
      "provider:railway",
      "provider:railway:mountvolume",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:volume",
      "live",
    ],
    timeout: 120_000,
  },
);

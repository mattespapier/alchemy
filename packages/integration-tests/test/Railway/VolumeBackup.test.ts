import * as Railway from "@alchemy.run/railway";
import { assert, describe, expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { type EnvironmentConfig, Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Alchemy from "alchemy";
import { adopt } from "alchemy/AdoptPolicy";
import * as Drift from "alchemy/Drift";
import * as Provider from "alchemy/Provider";
import * as Effect from "effect/Effect";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import { testName } from "../names.ts";
import { expectSettled } from "./expectSettled.ts";
import { makeRailwayPartitionTest, type SharedPartition } from "./railwayTest.ts";
import { suitePartition } from "./suiteProject.ts";
import { deleteVolume, deleteVolumeIfExists } from "./volumeQueries.ts";

const {
  test,
  beforeAll,
  afterAll,
  deploy,
  destroy,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest({ providers: Railway.providers() }, "VolumeBackup");

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

type Partition = Effect.Success<typeof suitePartition> | SharedPartition;

// restoreVolumeBackup commits the environment's staged changes, so a case that restores, stages or forks gets its own Partition.
const volumeStackIn = <E, R>(where: Effect.Effect<Partition, E, R>) =>
  Effect.gen(function* () {
    const { project, environment } = yield* where;
    const api = yield* Railway.Service("Api", {
      project,
      environment,
      image: "hashicorp/http-echo",
      publicDomain: false,
    });
    const volume = yield* Railway.Volume("Data", {
      project,
      environment,
      mountPath: "/data",
      service: api,
    });
    return { project, environment, api, volume };
  });

const VolumeStack = volumeStackIn(sharedPartition);
const IsolatedVolumeStack = volumeStackIn(suitePartition);

const BackupStack = Effect.gen(function* () {
  const base = yield* VolumeStack;
  const backup = yield* Railway.VolumeBackup("Snapshot", {
    volume: base.volume,
    environment: base.environment,
  });
  return { ...base, backup };
});

const IsolatedBackupStack = Effect.gen(function* () {
  const base = yield* IsolatedVolumeStack;
  const backup = yield* Railway.VolumeBackup("Snapshot", {
    volume: base.volume,
    environment: base.environment,
  });
  return { ...base, backup };
});

const listVolumeInstanceBackups = Query.fn((volumeInstanceId: string) =>
  RailwayApi.volumeInstanceBackupList({ volumeInstanceId }).pipe(
    Query.map((backup) => ({
      id: backup.id,
      name: backup.name,
      createdAt: backup.createdAt,
    })),
  ),
);

const readVolumeInstanceState = Query.fn((id: string) => {
  const instance = RailwayApi.volumeInstance({ id });
  return { deletedAt: instance.deletedAt, state: instance.state };
});

const volumeInstanceBackupDelete = Query.fn(
  (volumeInstanceBackupId: string, volumeInstanceId: string) => {
    const deleted = RailwayApi.volumeInstanceBackupDelete({
      volumeInstanceBackupId,
      volumeInstanceId,
    });
    return { workflowId: deleted.workflowId };
  },
);

const readWorkflowStatus = Query.fn((workflowId: string) => ({
  status: RailwayApi.workflowStatus({ workflowId }).status,
}));

// Railway answers workflowStatus with Not Authorized for workspace tokens; callers
// follow up by polling waitUntilBackupGone on the backup list.
const waitForWorkflow = (workflowId: string) =>
  readWorkflowStatus(workflowId).pipe(
    Effect.map((workflow) =>
      workflow.status === "Complete" ||
      workflow.status === "Error" ||
      workflow.status === "NotFound"
        ? ("done" as const)
        : ("running" as const),
    ),
    Effect.catchTag("RailwayForbidden", () => Effect.succeed("unknown" as const)),
    Effect.repeat({
      schedule: Schedule.spaced("2 seconds"),
      until: (status) => status !== "running",
      times: 10,
    }),
  );

const createVolumeInstanceBackup = Query.fn((volumeInstanceId: string, name: string) => {
  const created = RailwayApi.volumeInstanceBackupCreate({ volumeInstanceId, name });
  return { workflowId: created.workflowId };
});

const readInstanceDeletion = Query.fn((id: string) => {
  const instance = RailwayApi.volumeInstance({ id });
  return {
    deletedAt: instance.deletedAt,
    isPendingDeletion: instance.isPendingDeletion,
    state: instance.state,
  };
});

const instanceDeleted = (volumeInstanceId: string) =>
  readInstanceDeletion(volumeInstanceId).pipe(
    Effect.map(
      (instance) =>
        instance.deletedAt != null ||
        instance.isPendingDeletion === true ||
        instance.state === "DELETED" ||
        instance.state === "DELETING",
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
  );

const listLive = (volumeInstanceId: string) =>
  listVolumeInstanceBackups(volumeInstanceId).pipe(
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([])),
    // Railway answers Not Authorized for a destroyed instance's backups; only a read showing it deleted means an empty list.
    Effect.catchTag("RailwayForbidden", (error) =>
      instanceDeleted(volumeInstanceId).pipe(
        Effect.flatMap((deleted) => (deleted ? Effect.succeed([]) : Effect.fail(error))),
      ),
    ),
  );

const waitUntilReady = (volumeInstanceId: string) =>
  readVolumeInstanceState(volumeInstanceId).pipe(
    Effect.map((instance) =>
      instance.deletedAt == null &&
      instance.state !== "DELETED" &&
      instance.state !== "DELETING" &&
      instance.state !== "UPDATING" &&
      instance.state !== "MIGRATING" &&
      instance.state !== "MIGRATION_PENDING" &&
      instance.state !== "RESTORING" &&
      instance.state !== "ERROR"
        ? ("ready" as const)
        : ("pending" as const),
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed("pending" as const)),
    Effect.repeat({
      schedule: Schedule.spaced("5 seconds"),
      until: (status) => status === "ready",
      times: 24,
    }),
  );

const waitUntilBackupGone = (volumeInstanceId: string, volumeInstanceBackupId: string) =>
  listLive(volumeInstanceId).pipe(
    Effect.map((items) =>
      items.some((backup) => backup.id === volumeInstanceBackupId)
        ? ("found" as const)
        : ("gone" as const),
    ),
    Effect.repeat({
      schedule: Schedule.spaced("2 seconds"),
      until: (status) => status === "gone",
      times: 10,
    }),
  );

const sendBackupDelete = (volumeInstanceBackupId: string, volumeInstanceId: string) =>
  Effect.gen(function* () {
    const items = yield* listLive(volumeInstanceId);
    if (!items.some((backup) => backup.id === volumeInstanceBackupId)) return false;
    const deleted = yield* volumeInstanceBackupDelete(
      volumeInstanceBackupId,
      volumeInstanceId,
    ).pipe(
      Effect.retry({
        while: (error) => error._tag === "RailwayVolumeBackupDeletionInProgress",
        schedule: Schedule.spaced("3 seconds"),
        times: 8,
      }),
      Effect.catchTag("RailwayNotFound", () =>
        Effect.succeed({ workflowId: null as string | null }),
      ),
    );
    if (deleted.workflowId != null && deleted.workflowId.length > 0) {
      yield* waitForWorkflow(deleted.workflowId);
    }
    return true;
  });

const deleteVolumeInstanceBackup = (volumeInstanceBackupId: string, volumeInstanceId: string) =>
  Effect.gen(function* () {
    if (!(yield* sendBackupDelete(volumeInstanceBackupId, volumeInstanceId))) return;
    if ((yield* waitUntilBackupGone(volumeInstanceId, volumeInstanceBackupId)) === "found") {
      yield* sendBackupDelete(volumeInstanceBackupId, volumeInstanceId);
    }
  });

// Volume backup workflows take minutes per case; skip under --fast.
inPartition.skipIf(!!process.env.FAST)(
  "create, list, and delete a volume backup",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const base = yield* stack.deploy(VolumeStack);
      expect(yield* waitUntilReady(base.volume.volumeInstanceId)).toEqual("ready");

      const byHandName = testName("taken-by-hand");
      yield* createVolumeInstanceBackup(base.volume.volumeInstanceId, byHandName);
      const byHand = yield* listLive(base.volume.volumeInstanceId).pipe(
        Effect.map((items) => items.find((backup) => backup.name === byHandName)),
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (backup) => backup !== undefined,
          times: 10,
        }),
      );
      assert(byHand !== undefined);

      const created = yield* stack.deploy(BackupStack);
      yield* expectSettled(stack, BackupStack);

      expect(created.backup.volumeInstanceBackupId).toEqual(expect.any(String));
      expect(created.backup.volumeInstanceBackupId.length).toBeGreaterThan(0);
      expect(created.backup.volumeInstanceId).toEqual(created.volume.volumeInstanceId);
      expect(created.backup.volumeId).toEqual(created.volume.volumeId);
      expect(created.backup.projectId).toEqual(created.project.projectId);
      expect(created.backup.environmentId).toEqual(created.environment.environmentId);
      expect(created.backup.name).toEqual(expect.any(String));
      expect(created.backup.name.length).toBeGreaterThan(0);
      expect(created.backup.createdAt).toEqual(expect.any(String));

      const listed = yield* listLive(created.volume.volumeInstanceId);
      const fetched = listed.find((backup) => backup.id === created.backup.volumeInstanceBackupId);
      expect(fetched).toBeDefined();
      expect(fetched?.name).toEqual(created.backup.name);
      expect(fetched?.createdAt).toEqual(created.backup.createdAt);

      const provider = yield* Provider.findProvider(Railway.VolumeBackup);
      const fromProvider = yield* provider.list();
      const found = fromProvider.find(
        (backup) => backup.volumeInstanceBackupId === created.backup.volumeInstanceBackupId,
      );
      expect(found).toBeDefined();
      expect(found?.volumeInstanceId).toEqual(created.volume.volumeInstanceId);
      expect(found?.name).toEqual(created.backup.name);
      expect(fromProvider.map((backup) => backup.volumeInstanceBackupId)).not.toContain(byHand.id);

      yield* stack.deploy(VolumeStack);

      const backupGone = yield* waitUntilBackupGone(
        created.volume.volumeInstanceId,
        created.backup.volumeInstanceBackupId,
      );
      expect(backupGone).toEqual("gone");

      // Railway answers a delete of a missing backup with Not Authorized, so destroy must find it gone first.
      const again = yield* stack.deploy(BackupStack);
      yield* deleteVolumeInstanceBackup(
        again.backup.volumeInstanceBackupId,
        again.volume.volumeInstanceId,
      );
      expect(
        yield* waitUntilBackupGone(
          again.volume.volumeInstanceId,
          again.backup.volumeInstanceBackupId,
        ),
      ).toEqual("gone");
      yield* stack.destroy();
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:volume",
      "provider:railway:volumebackup",
      "live",
    ],
    timeout: 270_000,
  },
);

// Volume backup workflows take minutes per case; skip under --fast.
inPartition.skipIf(!!process.env.FAST)(
  "destroy succeeds after the volume is deleted out of band",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const base = yield* stack.deploy(VolumeStack);
      expect(yield* waitUntilReady(base.volume.volumeInstanceId)).toEqual("ready");
      const created = yield* stack.deploy(BackupStack);

      yield* deleteVolume(created.volume.volumeId);
      const deleted = yield* instanceDeleted(created.volume.volumeInstanceId).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (done) => done,
          times: 10,
        }),
      );
      expect(deleted).toBe(true);

      yield* stack.destroy();
    }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:volume", "provider:railway:volumebackup", "live"],
    timeout: 180_000,
  },
);

const readVolumeMounts = Query.fn((environmentId: string, projectId: string) =>
  RailwayApi.environment({ id: environmentId, projectId })
    .volumeInstances({ first: 50 })
    .pipe(
      Query.map((instance) => ({
        volumeId: instance.volumeId,
        volumeName: instance.volume.name,
        serviceId: instance.serviceId,
        mountPath: instance.mountPath,
        state: instance.state,
        deletedAt: instance.deletedAt,
      })),
    ),
);

const readStagedPatch = Query.fn(
  (environmentId: string) => RailwayApi.environmentStagedChanges({ environmentId }).patch,
);

const stageChanges = Query.fn((environmentId: string, input: EnvironmentConfig) => ({
  id: RailwayApi.environmentStageChanges({ environmentId, input, merge: true }).id,
}));

const mountedVolumeIds = (environmentId: string, projectId: string, serviceId: string) =>
  readVolumeMounts(environmentId, projectId).pipe(
    Effect.map((rows) =>
      rows
        .filter((row) => row.deletedAt == null && row.serviceId === serviceId)
        .map((row) => row.volumeId),
    ),
  );

// Railway restores a backup into a new volume and only stages the swap; restoreVolumeBackup commits it, as Railway's CLI does.
// Volume backup restore workflows take minutes; skip under --fast.
test.provider.skipIf(!!process.env.FAST)(
  "restoreVolumeBackup mounts the restored volume on the service in place of the old one",
  (stack) => {
    const strays: Array<{ volumeId: string; environmentId: string; projectId: string }> = [];
    const cleanup = Effect.suspend(() =>
      Effect.forEach(strays, (volume) => deleteVolumeIfExists(volume).pipe(Effect.ignore)),
    );
    return Effect.gen(function* () {
      yield* stack.destroy();

      const base = yield* stack.deploy(IsolatedVolumeStack);
      expect(yield* waitUntilReady(base.volume.volumeInstanceId)).toEqual("ready");
      const created = yield* stack.deploy(IsolatedBackupStack);
      const { environmentId } = created.environment;
      const { projectId } = created.project;
      const { serviceId } = created.api;
      strays.push({ volumeId: created.volume.volumeId, environmentId, projectId });

      const result = yield* Railway.restoreVolumeBackup({
        volumeInstanceId: created.volume.volumeInstanceId,
        volumeInstanceBackupId: created.backup.volumeInstanceBackupId,
      });
      strays.push({ volumeId: result.volumeId, environmentId, projectId });

      const mounts = (yield* readVolumeMounts(environmentId, projectId)).filter(
        (row) => row.deletedAt == null,
      );
      expect(
        mounts
          .filter((row) => row.serviceId === serviceId)
          .map((row) => ({ volumeId: row.volumeId, mountPath: row.mountPath })),
      ).toEqual([{ volumeId: result.volumeId, mountPath: "/data" }]);
      expect(result.volumeId).not.toEqual(created.volume.volumeId);
      expect(
        mounts.find((row) => row.volumeId === created.volume.volumeId)?.serviceId ?? null,
      ).toBeNull();
      expect((yield* readStagedPatch(environmentId)).volumes?.[result.volumeId]).toBeUndefined();
      expect(result.deploymentId).toEqual(expect.any(String));

      // Railway names the restored volume after the source, so read() detects the restore and drift repair follows it.
      const detected = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(detected.resources.Data?.action).toEqual("drifted");
      expect(detected.resources.Data?.attr?.volumeId).toEqual(result.volumeId);
      yield* Drift.repair(stack).pipe(Effect.provide(stack.state));
      const redeployed = yield* stack.deploy(IsolatedBackupStack);
      expect(redeployed.volume.volumeId).toEqual(result.volumeId);
      expect(redeployed.volume.name).toEqual(created.volume.name);
      expect(redeployed.backup.volumeInstanceId).toEqual(redeployed.volume.volumeInstanceId);
      expect(
        (yield* listLive(redeployed.volume.volumeInstanceId)).map((backup) => backup.id),
      ).toContain(redeployed.backup.volumeInstanceBackupId);
      expect(
        (yield* listLive(created.volume.volumeInstanceId)).map((backup) => backup.id),
      ).not.toContain(created.backup.volumeInstanceBackupId);
      const rows = (yield* readVolumeMounts(environmentId, projectId)).filter(
        (row) => row.deletedAt == null,
      );
      expect(
        rows
          .filter((row) => row.serviceId === serviceId)
          .map((row) => ({ volumeId: row.volumeId, mountPath: row.mountPath })),
      ).toEqual([{ volumeId: result.volumeId, mountPath: "/data" }]);
      const old = rows.find((row) => row.volumeId === created.volume.volumeId);
      expect(old?.serviceId ?? null).toBeNull();

      // Railway's CLI commits the environment's whole staged patch with a restore; Alchemy refuses instead.
      yield* stageChanges(environmentId, {
        services: { [serviceId]: { variables: { MODE: { value: "draft" } } } },
      });
      const refused = yield* Railway.restoreVolumeBackup({
        volumeInstanceId: redeployed.volume.volumeInstanceId,
        volumeInstanceBackupId: redeployed.backup.volumeInstanceBackupId,
      }).pipe(Effect.flip);
      expect(refused).toMatchObject({
        _tag: "Railway.VolumeBackupRestoreBlocked",
        environmentId,
        staged: [`services.${serviceId}.variables.MODE.value`],
      });
      const staged = yield* readStagedPatch(environmentId);
      // Railway masks a staged variable's value ("*****"), so check it is still staged.
      expect(staged.services?.[serviceId]?.variables?.MODE?.value).toEqual(expect.any(String));
      expect(Object.keys(staged.volumes ?? {})).toEqual([]);
      expect(yield* mountedVolumeIds(environmentId, projectId, serviceId)).toEqual([
        result.volumeId,
      ]);

      yield* stack.destroy();
      const after = (yield* readVolumeMounts(environmentId, projectId)).filter(
        (row) => row.deletedAt == null && row.state !== "DELETED" && row.state !== "DELETING",
      );
      expect(after.map((row) => row.volumeId)).not.toContain(result.volumeId);
      yield* cleanup;
    }).pipe(
      Effect.ensuring(
        stack.destroy().pipe(Effect.ignore, Effect.andThen(cleanup.pipe(Effect.ignore))),
      ),
      logLevel,
    );
  },
  {
    tags: [
      "provider:railway",
      "provider:railway:service",
      "provider:railway:volume",
      "provider:railway:volumebackup",
      "live",
    ],
    timeout: 240_000,
  },
);

const readVolumeInstanceRows = Query.fn((environmentId: string, projectId: string) =>
  RailwayApi.environment({ id: environmentId, projectId })
    .volumeInstances({ first: 50 })
    .pipe(
      Query.map((instance) => ({
        id: instance.id,
        volumeId: instance.volumeId,
        state: instance.state,
        deletedAt: instance.deletedAt,
      })),
    ),
);

const ForkStack = Effect.gen(function* () {
  const base = yield* IsolatedVolumeStack;
  const fork = yield* Railway.Environment("Fork", {
    project: base.project,
    sourceEnvironmentId: base.environment.environmentId,
  });
  return { ...base, fork };
});

const ForkBackupStack = Effect.gen(function* () {
  const base = yield* ForkStack;
  const backup = yield* Railway.VolumeBackup("ForkSnapshot", {
    volume: base.volume,
    environment: base.fork,
  });
  return { ...base, backup };
});

// Forking an environment and snapshotting its volume takes minutes; skip under --fast.
test.provider.skipIf(!!process.env.FAST)(
  "a VolumeBackup with another environment snapshots that environment's instance",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const base = yield* stack.deploy(IsolatedVolumeStack);
      expect(yield* waitUntilReady(base.volume.volumeInstanceId)).toEqual("ready");
      const forked = yield* stack.deploy(ForkStack);
      // Railway can take over 20 s to list the fork's copy.
      const forkInstance = yield* readVolumeInstanceRows(
        forked.fork.environmentId,
        forked.project.projectId,
      ).pipe(
        Effect.map((rows) =>
          rows.find((row) => row.volumeId === forked.volume.volumeId && row.deletedAt == null),
        ),
        Effect.repeat({
          schedule: Schedule.spaced("6 seconds"),
          until: (row) => row !== undefined,
          times: 10,
        }),
      );
      assert(forkInstance !== undefined, "the fork lists its copy of the volume");
      yield* Effect.log(`The fork's copy is ${forkInstance.state}`);
      expect(forkInstance.id).not.toEqual(forked.volume.volumeInstanceId);

      const created = yield* stack.deploy(ForkBackupStack);
      expect(created.backup.environmentId).toEqual(forked.fork.environmentId);
      expect(created.backup.volumeInstanceId).toEqual(forkInstance.id);
      expect((yield* listLive(forkInstance.id)).map((backup) => backup.id)).toContain(
        created.backup.volumeInstanceBackupId,
      );
      expect(
        (yield* listLive(forked.volume.volumeInstanceId)).map((backup) => backup.id),
      ).not.toContain(created.backup.volumeInstanceBackupId);
      yield* expectSettled(stack, ForkBackupStack);

      // Railway: "Backups can only be restored into the same project + environment."
      const { environmentId } = created.environment;
      const refused = yield* Railway.restoreVolumeBackup({
        volumeInstanceId: created.volume.volumeInstanceId,
        volumeInstanceBackupId: created.backup.volumeInstanceBackupId,
      }).pipe(Effect.flip);
      expect(refused).toMatchObject({
        _tag: "Railway.VolumeBackupNotInEnvironment",
        volumeInstanceId: created.volume.volumeInstanceId,
        volumeInstanceBackupId: created.backup.volumeInstanceBackupId,
        environmentId,
      });
      expect(Object.keys((yield* readStagedPatch(environmentId)).volumes ?? {})).toEqual([]);
      expect(
        yield* mountedVolumeIds(environmentId, created.project.projectId, created.api.serviceId),
      ).toEqual([created.volume.volumeId]);

      yield* stack.destroy();
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:volume",
      "provider:railway:volumebackup",
      "live",
    ],
    timeout: 300_000,
  },
);

const SharedScheduleVolumeStack = Alchemy.Stack(
  "RailwayVolumeBackupSchedules",
  { providers: Railway.providers(), state: Alchemy.localState() },
  Effect.gen(function* () {
    const { project, environment } = yield* suitePartition;
    const api = yield* Railway.Service("Api", {
      project,
      environment,
      image: "hashicorp/http-echo",
      publicDomain: false,
    });
    const volume = yield* Railway.Volume("Data", {
      project,
      environment,
      mountPath: "/data",
      service: api,
    });
    return { project, environment, api, volume };
  }),
);

const listScheduleKinds = Query.fn((volumeInstanceId: string) =>
  RailwayApi.volumeInstanceBackupScheduleList({ volumeInstanceId }).pipe(
    Query.map((schedule) => schedule.kind),
  ),
);

const sortedKinds = (volumeInstanceId: string) =>
  listScheduleKinds(volumeInstanceId).pipe(Effect.map((kinds) => [...new Set(kinds)].sort()));

const setScheduleKinds = Query.fn(
  (volumeInstanceId: string, kinds: ReadonlyArray<"DAILY" | "WEEKLY" | "MONTHLY">) =>
    RailwayApi.volumeInstanceBackupScheduleUpdate({ volumeInstanceId, kinds }),
);

// Volume backup schedule lifecycle tests take minutes; skip under --fast.
describe.sequential.skipIf(!!process.env.FAST)(
  "VolumeBackup schedules",
  {
    tags: ["provider:railway", "provider:railway:volume", "provider:railway:volumebackup", "live"],
  },
  () => {
    const baseFixture = beforeAll(deploy(SharedScheduleVolumeStack), { timeout: 240_000 });
    afterAll.skipIf(!!process.env.NO_DESTROY)(destroy(SharedScheduleVolumeStack), {
      timeout: 180_000,
    });

    test.provider(
      "removing a VolumeBackup turns off the schedules it set; a rename keeps them",
      (stack) =>
        Effect.gen(function* () {
          yield* stack.destroy();

          const base = yield* baseFixture;
          const volumeInstanceId = base.volume.volumeInstanceId;
          expect(yield* waitUntilReady(volumeInstanceId)).toEqual("ready");
          const program = (name: string) =>
            Effect.gen(function* () {
              const backup = yield* Railway.VolumeBackup("Snapshot", {
                volume: base.volume,
                environment: base.environment,
                name,
                schedules: ["DAILY"],
              }).pipe(adopt(true));
              return { backup };
            });

          const first = yield* stack.deploy(program(testName("nightly-a")));
          expect(yield* sortedKinds(volumeInstanceId)).toEqual(["DAILY"]);

          // The old snapshot's delete leaves the schedule the new one sets.
          const renamed = yield* stack.deploy(program(testName("nightly-b")));
          expect(renamed.backup.volumeInstanceBackupId).not.toEqual(
            first.backup.volumeInstanceBackupId,
          );
          expect(yield* sortedKinds(volumeInstanceId)).toEqual(["DAILY"]);
          const remaining = (yield* listLive(volumeInstanceId)).map((backup) => backup.id);
          expect(remaining).toContain(renamed.backup.volumeInstanceBackupId);
          expect(remaining).not.toContain(first.backup.volumeInstanceBackupId);

          yield* stack.destroy();
          expect(yield* sortedKinds(volumeInstanceId)).toEqual([]);
        }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
      { timeout: 180_000 },
    );

    // Railway takes a volume instance's schedules as one list, so a backup writing only its own kinds turns the others off.
    test.provider(
      "two VolumeBackups of one volume keep each other's schedules and one set out of band",
      (stack) =>
        Effect.gen(function* () {
          yield* stack.destroy();

          const base = yield* baseFixture;
          const volumeInstanceId = base.volume.volumeInstanceId;
          expect(yield* waitUntilReady(volumeInstanceId)).toEqual("ready");
          yield* setScheduleKinds(volumeInstanceId, ["MONTHLY"]);
          const program = (weekly: ReadonlyArray<"WEEKLY">) =>
            Effect.gen(function* () {
              const nightly = yield* Railway.VolumeBackup("Nightly", {
                volume: base.volume,
                environment: base.environment,
                schedules: ["DAILY"],
              }).pipe(adopt(true));
              const weeklyBackup = yield* Railway.VolumeBackup("Weekly", {
                volume: base.volume,
                environment: base.environment,
                schedules: weekly,
              }).pipe(adopt(true));
              return { nightly, weekly: weeklyBackup };
            });

          const created = yield* stack.deploy(program(["WEEKLY"]));
          expect(yield* sortedKinds(volumeInstanceId)).toEqual(["DAILY", "MONTHLY", "WEEKLY"]);
          expect(created.nightly.volumeInstanceBackupId).not.toEqual(
            created.weekly.volumeInstanceBackupId,
          );
          const listed = yield* listLive(volumeInstanceId);
          expect(
            [created.nightly, created.weekly].map(
              (backup) => listed.find((row) => row.id === backup.volumeInstanceBackupId)?.name,
            ),
          ).toEqual([created.nightly.name, created.weekly.name]);

          yield* stack.deploy(program([]));
          expect(yield* sortedKinds(volumeInstanceId)).toEqual(["DAILY", "MONTHLY"]);

          yield* stack.destroy();
          yield* setScheduleKinds(volumeInstanceId, []);
        }).pipe(
          Effect.ensuring(stack.destroy().pipe(Effect.ignore)),
          Effect.ensuring(
            baseFixture.pipe(
              Effect.flatMap((base) => setScheduleKinds(base.volume.volumeInstanceId, [])),
              Effect.ignore,
            ),
          ),
          logLevel,
        ),
      { timeout: 180_000 },
    );

    test.provider(
      "a schedule kind two VolumeBackups list stays on when one drops it or is removed",
      (stack) =>
        Effect.gen(function* () {
          yield* stack.destroy();

          const base = yield* baseFixture;
          const volumeInstanceId = base.volume.volumeInstanceId;
          expect(yield* waitUntilReady(volumeInstanceId)).toEqual("ready");
          const program = (second: ReadonlyArray<"DAILY"> | undefined) =>
            Effect.gen(function* () {
              const first = yield* Railway.VolumeBackup("First", {
                volume: base.volume,
                environment: base.environment,
                schedules: ["DAILY"],
              }).pipe(adopt(true));
              const other =
                second === undefined
                  ? undefined
                  : yield* Railway.VolumeBackup("Second", {
                      volume: base.volume,
                      environment: base.environment,
                      schedules: second,
                    }).pipe(adopt(true));
              return { first, second: other };
            });

          const created = yield* stack.deploy(program(["DAILY"]));
          expect(yield* sortedKinds(volumeInstanceId)).toEqual(["DAILY"]);
          const secondId = created.second?.volumeInstanceBackupId;
          expect(secondId).toBeDefined();

          yield* stack.deploy(program([]));
          expect(yield* sortedKinds(volumeInstanceId)).toEqual(["DAILY"]);

          yield* stack.deploy(program(["DAILY"]));
          yield* stack.deploy(program(undefined));
          expect(yield* sortedKinds(volumeInstanceId)).toEqual(["DAILY"]);
          const remaining = (yield* listLive(volumeInstanceId)).map((backup) => backup.id);
          expect(remaining).toContain(created.first.volumeInstanceBackupId);
          expect(remaining).not.toContain(secondId);

          yield* stack.destroy();
          expect(yield* sortedKinds(volumeInstanceId)).toEqual([]);
        }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
      { timeout: 180_000 },
    );
  },
);

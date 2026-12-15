import { Query } from "@distilled.cloud/core/query";
import { Railway, type EnvironmentConfig } from "@distilled.cloud/railway";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Schedule from "effect/Schedule";
import { deleteServiceInEnvironment, projectGroups, waitForPatches } from "../GraphQL.ts";
import { createRailwayName } from "../Metadata.ts";
import { withEnvironmentConfigLock } from "../transient.ts";
import {
  clusterMemberTargets,
  deleteDatabaseGroups,
  discardStagedDatabaseChanges,
  hasStagedPatchContent,
  readStagedBucketNames,
  readStagedChanges,
  splitStagedChanges,
  stagesDatabaseConversion,
} from "./databaseDelete.ts";
import {
  clipDatabaseName,
  type CloudInstance,
  deployFailed,
  deployReady,
  getDatabaseInstance,
  isJsonRecord,
  listVolumeInstances,
  namedGroupIdsIn,
  readOptionalEnvironmentConfig,
  readTemplateByCode,
  refuseDatabaseVolumeShrink,
  type TemplateConfig,
  templateDeployV2,
  templateRevertV2,
  type TemplateServiceConfig,
} from "./databaseService.ts";
import { deleteVolumeInEnvironment } from "./environmentVolume.ts";
import * as ownership from "./ownershipClaims.ts";
import { type CloudService, getById, listLiveProjectServices } from "./serviceQueries.ts";

const PRE_CLUSTER_BACKUP_NAME = "alchemy-before-ha";
const RESUME_STAGED_MESSAGE = "Alchemy: commit the change an interrupted run staged";

const listVolumeBackupsQuery = Query.fn((volumeInstanceId: string) =>
  Railway.volumeInstanceBackupList({ volumeInstanceId }).pipe(
    Query.map((backup) => ({ id: backup.id, name: backup.name })),
  ),
);

const createVolumeBackupQuery = Query.fn((volumeInstanceId: string, name: string) => ({
  workflowId: Railway.volumeInstanceBackupCreate({ volumeInstanceId, name }).workflowId,
}));

const listVolumeBackups = (volumeInstanceId: string) =>
  listVolumeBackupsQuery(volumeInstanceId).pipe(
    Effect.catchTags({
      RailwayForbidden: () => Effect.undefined,
      RailwayNotFound: () => Effect.undefined,
    }),
  );

/**
 * Takes a best-effort `"alchemy-before-ha"` volume snapshot before a high-availability
 * conversion and waits until `volumeInstanceBackupList` lists the new entry.
 * Workspace tokens receive `RailwayForbidden` from `workflowStatus` while the
 * snapshot is still running, so polling the backup list avoids racing
 * `templateDeployV2` against an in-flight snapshot.
 */
const backupRootVolume = <AwaitError, AwaitRequirements, WorkflowFailedError>(input: {
  readonly volumeInstanceId: string;
  readonly awaitWorkflow: (
    workflowId: string | null,
  ) => Effect.Effect<void, AwaitError, AwaitRequirements>;
  readonly onWorkflowFailed: (failure: {
    readonly workflowId?: string;
    readonly error: string;
  }) => WorkflowFailedError;
}) =>
  Effect.gen(function* () {
    if (input.volumeInstanceId.length === 0) return;
    const started = yield* Effect.gen(function* () {
      const before = yield* listVolumeBackups(input.volumeInstanceId);
      const previousIds =
        before === undefined ? undefined : new Set(before.map((backup) => backup.id));
      const created = yield* createVolumeBackupQuery(
        input.volumeInstanceId,
        PRE_CLUSTER_BACKUP_NAME,
      );
      return { previousIds, workflowId: created.workflowId };
    }).pipe(
      Effect.retry({
        while: (error) => error._tag === "RailwayVolumeBackupInProgress",
        times: 6,
        schedule: Schedule.spaced("3 seconds"),
      }),
      Effect.catchTags({
        RailwayForbidden: () => Effect.undefined,
        RailwayNotFound: () => Effect.undefined,
        RailwayVolumeBackupInProgress: () => Effect.undefined,
      }),
    );
    if (started === undefined) return;
    yield* input.awaitWorkflow(started.workflowId ?? null);
    const { previousIds } = started;
    if (previousIds === undefined) return;
    const hasCompletedSnapshot = (
      backups: ReadonlyArray<{ readonly id: string; readonly name: string | null }> | undefined,
    ) =>
      backups === undefined ||
      backups.some(
        (backup) => !previousIds.has(backup.id) && backup.name === PRE_CLUSTER_BACKUP_NAME,
      );
    yield* listVolumeBackups(input.volumeInstanceId).pipe(
      Effect.repeat({
        until: hasCompletedSnapshot,
        times: 20,
        schedule: Schedule.spaced("2 seconds"),
      }),
      Effect.filterOrFail(hasCompletedSnapshot, () =>
        input.onWorkflowFailed({
          ...(started.workflowId != null ? { workflowId: started.workflowId } : {}),
          error: `volume backup "${PRE_CLUSTER_BACKUP_NAME}" did not appear in volumeInstanceBackupList within 40 seconds`,
        }),
      ),
    );
  });

/**
 * Serializes multi-step staged environment mutations (`environmentStageChanges`
 * -> `environmentPatchCommitStaged`) per environment under a `"staging:"` lock
 * namespace so nested `withEnvironmentConfigLock(environmentId, ...)` calls do
 * not deadlock.
 */
const withEnvironmentStagingLock = <A, E, R>(
  environmentId: string,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> => withEnvironmentConfigLock(`staging:${environmentId}`, effect);

/**
 * Runs a multi-step environment staging mutation under
 * {@link withEnvironmentStagingLock} and rolls back staged changes uninterruptibly
 * if `effect` exits unsuccessfully after calling `markStaged`. Rollback errors
 * are logged as warnings without masking the primary failure or interruption.
 */
const withStagedEnvironmentRollback = <A, E, R, RollbackA, RollbackE, R2>(options: {
  readonly environmentId: string;
  readonly resource: string;
  readonly rollback: Effect.Effect<RollbackA, RollbackE, R2>;
  readonly effect: (
    markStaged: Effect.Effect<void>,
    disarmRollback: Effect.Effect<void>,
  ) => Effect.Effect<A, E, R>;
}): Effect.Effect<A, E, R | R2> =>
  withEnvironmentStagingLock(
    options.environmentId,
    Effect.gen(function* () {
      let staged = false;
      const markStaged = Effect.sync(() => {
        staged = true;
      });
      const disarmRollback = Effect.sync(() => {
        staged = false;
      });
      return yield* options.effect(markStaged, disarmRollback).pipe(
        Effect.onExit((exit) =>
          !Exit.isSuccess(exit) && staged
            ? Effect.uninterruptible(
                options.rollback.pipe(
                  Effect.asVoid,
                  Effect.catchCause((cause) =>
                    Effect.logWarning(
                      `Failed to roll back staged environment changes for ${options.resource} in environment ${options.environmentId}`,
                      cause,
                    ),
                  ),
                ),
              )
            : Effect.void,
        ),
      );
    }),
  );

export const mergeStagedChanges = Query.fn((environmentId: string, input: EnvironmentConfig) => ({
  id: Railway.environmentStageChanges({ environmentId, input, merge: true }).id,
}));

const commitStagedChanges = Query.fn((environmentId: string, commitMessage: string) =>
  Railway.environmentPatchCommitStaged({ environmentId, commitMessage }),
);

// Railway refuses to convert a service with a custom start command; clearing it
// resets the service to its template default before HA conversion.
const clearDatabaseStartCommand = Query.fn((environmentId: string, serviceId: string) =>
  Railway.environmentPatchCommit({
    environmentId,
    commitMessage: "Alchemy: clear the start command before converting to HA",
    patch: { services: { [serviceId]: { deploy: { startCommand: null } } } },
    skipDeploys: true,
  }),
);

const readWorkflowStatus = Query.fn((workflowId: string) => {
  const workflow = Railway.workflowStatus({ workflowId });
  return { status: workflow.status, error: workflow.error };
});

const readCommitPatches = Query.fn((environmentId: string) =>
  Railway.environmentPatches({ environmentId, first: 20 }).pipe(
    Query.map((patch) => ({
      id: patch.id,
      status: patch.status,
      lastAppliedError: patch.lastAppliedError,
    })),
  ),
);

const parseCommitWorkflow = (workflowId: string) => {
  const parts = workflowId.split("/");
  return parts.length === 3 &&
    parts[0] === "commitChanges" &&
    parts[1].length > 0 &&
    parts[2].length > 0
    ? { environmentId: parts[1], patchId: parts[2] }
    : undefined;
};

const MAX_MISSING_COMMIT_PATCH_POLLS = 3;

const readCommitPatch = (environmentId: string, patchId: string) =>
  readCommitPatches(environmentId).pipe(
    Effect.map((patches) => ({
      patch: patches.find((patch) => patch.id === patchId),
      pageFull: patches.length >= 20,
    })),
  );

// Railway's `workflowStatus` can stall on `Running` or return `Not Authorized`
// after a `commitChanges` patch has already reached `COMMITTED` in
// `environmentPatches`, so poll the patch record directly and fall back to
// `workflowStatus` only when the patch is not in the latest page.
const readWorkflowState = (workflowId: string, missingPatchPolls: { count: number }) => {
  const commit = parseCommitWorkflow(workflowId);
  if (commit === undefined) {
    return readWorkflowStatus(workflowId);
  }
  return readCommitPatch(commit.environmentId, commit.patchId).pipe(
    Effect.flatMap(({ patch, pageFull }) => {
      if (patch === undefined) {
        missingPatchPolls.count += 1;
        return readWorkflowStatus(workflowId).pipe(
          Effect.catchTag("RailwayForbidden", (error) =>
            pageFull || missingPatchPolls.count >= MAX_MISSING_COMMIT_PATCH_POLLS
              ? Effect.fail(error)
              : Effect.succeed({ status: "Running" as const, error: null }),
          ),
        );
      }
      missingPatchPolls.count = 0;
      if (patch.status === "COMMITTED") {
        return Effect.succeed({ status: "Complete" as const, error: null });
      }
      if (
        patch.status === "FAILED" ||
        (typeof patch.lastAppliedError === "string" && patch.lastAppliedError.length > 0)
      ) {
        return Effect.succeed({
          status: "Error" as const,
          error:
            typeof patch.lastAppliedError === "string" && patch.lastAppliedError.length > 0
              ? patch.lastAppliedError
              : patch.status,
        });
      }
      return Effect.succeed({ status: "Running" as const, error: null });
    }),
  );
};

const workflowPollSchedule = Schedule.min([
  Schedule.exponential("2 seconds", 1.5),
  Schedule.spaced("5 seconds"),
]);

/**
 * Poll a Railway workflow until `Complete` or `Error` (75 reads over ~6m).
 * Workspace tokens receive `RailwayForbidden` from `workflowStatus`; treat that as
 * settled so callers proceed to observe actual cloud state.
 */
export const waitForWorkflow = <E>(input: {
  readonly workflowId: string | null | undefined;
  readonly step: string;
  readonly onFailed: (failure: {
    readonly workflowId: string;
    readonly step: string;
    readonly status: string;
    readonly error: string | null | undefined;
  }) => E;
}) => {
  const { workflowId, step, onFailed } = input;
  if (workflowId == null || workflowId.length === 0) return Effect.void;
  return Effect.suspend(() => {
    const missingPatchPolls = { count: 0 };
    return readWorkflowState(workflowId, missingPatchPolls).pipe(
      Effect.repeat({
        until: (workflow) => workflow.status === "Complete" || workflow.status === "Error",
        times: 75,
        schedule: workflowPollSchedule,
      }),
      Effect.filterOrFail(
        (workflow) => workflow.status === "Complete",
        (workflow) =>
          onFailed({
            workflowId,
            step,
            status: workflow.status,
            error: workflow.error,
          }),
      ),
      Effect.asVoid,
      Effect.catchTag("RailwayForbidden", () => Effect.void),
    );
  });
};

const stagedMatchesOnlyResource = Effect.fn(function* (input: {
  readonly projectId: string | undefined;
  readonly patch: EnvironmentConfig | null | undefined;
  readonly serviceId: string;
  readonly groupName?: string;
  readonly extraServiceIds?: ReadonlyArray<string>;
  readonly extraVolumeIds?: ReadonlyArray<string>;
  readonly extraGroupIds?: ReadonlyArray<string>;
  readonly recoveryArchiveVars?: ReadonlyArray<string>;
}) {
  const bucketNamesById = yield* readStagedBucketNames(
    input.projectId,
    input.patch,
    input.recoveryArchiveVars,
  );
  const parts = splitStagedChanges(input.patch, input.serviceId, {
    groupName: input.groupName,
    extraServiceIds: input.extraServiceIds,
    extraVolumeIds: input.extraVolumeIds,
    extraGroupIds: input.extraGroupIds,
    recoveryArchiveVars: input.recoveryArchiveVars,
    bucketNamesById,
  });
  const matched =
    parts.serviceIds.length > 0 ||
    parts.volumeIds.length > 0 ||
    parts.groupIds.length > 0 ||
    parts.bucketIds.length > 0;
  return matched && !hasStagedPatchContent(parts.rest);
});

/** Polls `check` until it returns `true`, or fails with `onTimeout`. */
export const settleDatabaseCondition = <E, R, TimeoutE>(
  check: Effect.Effect<boolean, E, R>,
  input: {
    readonly times: number;
    readonly interval?: Duration.Input;
    readonly onTimeout: () => TimeoutE;
  },
) =>
  check.pipe(
    Effect.repeat({
      until: (done) => done,
      times: input.times,
      schedule: Schedule.spaced(input.interval ?? "5 seconds"),
    }),
    Effect.filterOrFail((done) => done, input.onTimeout),
    Effect.asVoid,
  );

/**
 * Stages a database change, commits it, and waits for its workflow. Any prior
 * staged change on the same root is committed first; unrelated staged changes
 * fail with `onForeignStaged`. Post-commit workflow waiting runs outside
 * {@link withStagedEnvironmentRollback} so a wait timeout or interrupt never
 * rolls back an already-committed change.
 */
export const stageAndCommitDatabaseChange = <
  StageE,
  StageR,
  AwaitE,
  AwaitR,
  ForeignE,
  RollbackA,
  RollbackE,
  RollbackR,
  AppliedE = never,
  AppliedR = never,
  NothingStagedE = never,
>(input: {
  readonly environmentId: string;
  readonly projectId?: string;
  readonly snapshotBeforeStage?: boolean;
  readonly serviceId: string;
  readonly resource: string;
  readonly step: string;
  readonly commitMessage: string;
  readonly commitStep?: string;
  readonly groupName?: string;
  readonly extraServiceIds?: ReadonlyArray<string>;
  readonly extraVolumeIds?: ReadonlyArray<string>;
  readonly extraGroupIds?: ReadonlyArray<string>;
  readonly recoveryArchiveVars?: ReadonlyArray<string>;
  readonly verifyStaged?: {
    readonly onNothingStaged: () => NothingStagedE;
  };
  readonly rollback: (
    volumesBefore: ReadonlySet<string>,
    groupsBefore: ReadonlySet<string>,
  ) => Effect.Effect<RollbackA, RollbackE, RollbackR>;
  readonly stage:
    | Effect.Effect<string | null | undefined | void, StageE, StageR>
    | ((context: {
        readonly groupsBefore: ReadonlySet<string>;
      }) => Effect.Effect<string | null | undefined | void, StageE, StageR>);
  readonly applied?: Effect.Effect<boolean, AppliedE, AppliedR>;
  readonly awaitWorkflow: (
    workflowId: string | null | undefined,
    step: string,
  ) => Effect.Effect<void, AwaitE, AwaitR>;
  readonly onForeignStaged: () => ForeignE;
}) =>
  Effect.gen(function* () {
    const projectId =
      input.projectId !== undefined && input.projectId.length > 0 ? input.projectId : undefined;
    let volumesBefore: ReadonlySet<string> = new Set();
    let groupsBefore: ReadonlySet<string> = new Set();
    const outcome = yield* withStagedEnvironmentRollback({
      environmentId: input.environmentId,
      resource: input.resource,
      rollback: Effect.suspend(() => input.rollback(volumesBefore, groupsBefore)),
      effect: (markStaged) =>
        withEnvironmentConfigLock(
          input.environmentId,
          Effect.gen(function* () {
            const before = yield* readStagedChanges(input.environmentId);
            if (before.status === "STAGED" && hasStagedPatchContent(before.patch)) {
              const resumable = yield* stagedMatchesOnlyResource({
                projectId,
                patch: before.patch,
                serviceId: input.serviceId,
                groupName: input.groupName,
                extraServiceIds: input.extraServiceIds,
                extraVolumeIds: input.extraVolumeIds,
                extraGroupIds: input.extraGroupIds,
                recoveryArchiveVars: input.recoveryArchiveVars,
              });
              if (!resumable) {
                return yield* Effect.fail(input.onForeignStaged());
              }
              const resumed = yield* commitStagedChanges(
                input.environmentId,
                RESUME_STAGED_MESSAGE,
              );
              yield* input.awaitWorkflow(resumed, RESUME_STAGED_MESSAGE);
              yield* waitForPatches(input.environmentId);
              if (input.applied !== undefined && (yield* input.applied)) {
                return { done: true as const, committed: undefined };
              }
            }
            if (projectId !== undefined && input.snapshotBeforeStage !== false) {
              const existingVolumes = yield* listVolumeInstances(input.environmentId, projectId);
              volumesBefore = new Set(existingVolumes.map((row) => row.volumeId));
              const existingGroups = yield* projectGroups(projectId, (group) => group.id).pipe(
                Effect.catchTag("RailwayNotFound", () => Effect.succeed([])),
              );
              groupsBefore = new Set(existingGroups);
            }
            yield* markStaged;
            const stageWorkflowId = yield* typeof input.stage === "function"
              ? input.stage({ groupsBefore })
              : input.stage;
            if (typeof stageWorkflowId === "string" && stageWorkflowId.length > 0) {
              yield* input.awaitWorkflow(stageWorkflowId, input.step);
            }
            if (input.verifyStaged !== undefined) {
              const staged = yield* readStagedChanges(input.environmentId).pipe(
                Effect.repeat({
                  schedule: Schedule.spaced("1 second"),
                  until: (next) => next.status === "STAGED" && hasStagedPatchContent(next.patch),
                  times: 20,
                }),
              );
              if (staged.status !== "STAGED" || !hasStagedPatchContent(staged.patch)) {
                return yield* Effect.fail(input.verifyStaged.onNothingStaged());
              }
              if (input.groupName !== undefined) {
                const groupIds = Object.entries(staged.patch?.groups ?? {})
                  .filter(
                    ([id, group]) =>
                      !groupsBefore.has(id) &&
                      group?.isDeleted !== true &&
                      group?.name !== input.groupName,
                  )
                  .map(([id]) => id);
                if (groupIds.length > 0) {
                  yield* mergeStagedChanges(input.environmentId, {
                    groups: Object.fromEntries(
                      groupIds.map((id) => [id, { name: input.groupName }]),
                    ),
                  });
                }
              }
            }
            const committed = yield* commitStagedChanges(input.environmentId, input.commitMessage);
            return { done: false as const, committed };
          }),
        ),
    });
    if (outcome.done) return true;
    yield* input.awaitWorkflow(outcome.committed, input.commitStep ?? input.step);
    return false;
  });

/** The HA cluster around a database primary as Railway's environment config shows it. */
export interface ObservedCluster {
  readonly groupId: string | undefined;
  readonly proxyServiceId: string | undefined;
  readonly proxies: number;
  readonly proxyRegions: Readonly<Record<string, { readonly numReplicas?: number | null } | null>>;
  readonly replicaServiceIds: ReadonlyArray<string>;
  readonly memberVolumeIds: ReadonlyArray<string>;
}

export const countServiceReplicas = (
  service:
    | {
        readonly deploy?: {
          readonly multiRegionConfig?: Readonly<
            Record<string, { readonly numReplicas?: number | null } | null>
          > | null;
        } | null;
      }
    | null
    | undefined,
): number =>
  Object.values(service?.deploy?.multiRegionConfig ?? {}).reduce(
    (sum, region) => sum + (region?.numReplicas ?? 0),
    0,
  ) || 1;

export const observeCluster = (
  services: EnvironmentConfig["services"] | undefined,
  rootId: string,
): ObservedCluster | undefined => {
  const rootGroup = services?.[rootId]?.groupId ?? undefined;
  const members = Object.entries(services ?? {}).filter(
    ([id, service]) =>
      id !== rootId &&
      service != null &&
      service.isDeleted !== true &&
      (service.parentServiceId === rootId ||
        (service.parentServiceId == null &&
          rootGroup !== undefined &&
          service.groupId === rootGroup &&
          (service.clusterRole === "replica" || service.clusterRole === "edge"))),
  );
  if (members.length === 0) return undefined;
  const proxy = members.find(([, service]) => service?.clusterRole === "edge");
  // The root may sit in a user's Group, so the cluster's group is read from its members.
  const grouped =
    (proxy?.[1]?.groupId != null ? proxy : undefined) ??
    members.find(([, service]) => service?.groupId != null);
  const proxyRegions = proxy?.[1]?.deploy?.multiRegionConfig ?? {};
  return {
    groupId: grouped?.[1]?.groupId ?? undefined,
    proxyServiceId: proxy?.[0],
    proxies: countServiceReplicas(proxy?.[1]),
    proxyRegions,
    replicaServiceIds: members
      .filter(([, service]) => service?.clusterRole === "replica")
      .map(([id]) => id)
      .sort(),
    memberVolumeIds: members.flatMap(([, service]) => Object.keys(service?.volumeMounts ?? {})),
  };
};

interface ObservedDatabaseCluster {
  readonly groupId: string | undefined;
  readonly proxyServiceId: string;
  readonly proxyName: string;
  readonly proxies: number;
  readonly replicaServiceIds: ReadonlyArray<string>;
  readonly volumeIds: ReadonlyArray<string>;
}

export const desiredClusterShape = <T extends object>(
  highAvailability: boolean | T | undefined,
): T | undefined =>
  highAvailability === undefined || highAvailability === false
    ? undefined
    : highAvailability === true
      ? ({} as T)
      : highAvailability;

export const readDatabaseCluster = (environmentId: string, rootId: string) =>
  readOptionalEnvironmentConfig(environmentId).pipe(
    Effect.map((config) => observeCluster(config?.services, rootId)),
  );

export const observeDatabaseCluster = (
  environmentId: string,
  rootId: string,
  knownConfig?: EnvironmentConfig,
) =>
  Effect.gen(function* () {
    const config = knownConfig ?? (yield* readOptionalEnvironmentConfig(environmentId));
    const cluster = observeCluster(config?.services, rootId);
    if (cluster?.proxyServiceId === undefined) {
      return { config, cluster, resolved: undefined as ObservedDatabaseCluster | undefined };
    }
    const proxy = yield* getById(cluster.proxyServiceId);
    const resolved: ObservedDatabaseCluster | undefined =
      proxy === undefined
        ? undefined
        : {
            groupId: cluster.groupId,
            proxyServiceId: proxy.id,
            proxyName: proxy.name,
            proxies: cluster.proxies,
            replicaServiceIds: [...cluster.replicaServiceIds],
            volumeIds: [...cluster.memberVolumeIds],
          };
    return { config, cluster, resolved };
  });

/** The name an HA conversion gives its staged group, by which delete finds it. */
export const clusterGroupName = (id: string) => createRailwayName(`${id}-ha`);

const TEMPLATE_REF = /\$\{\{\s*([^.{}\r\n]+?)\.([^}\r\n]+?)\s*\}\}/g;

const rewriteTemplateString = (value: string, renames: ReadonlyMap<string, string>): string =>
  value.replace(TEMPLATE_REF, (match, serviceName: string, rest: string) => {
    const target = renames.get(serviceName.trim());
    return target !== undefined ? `\${{${target}.${rest.trim()}}}` : match;
  });

/**
 * Recursively rewrites Railway `${{OldService.VAR}}` template references across
 * strings, arrays, and plain objects in a single pass without JSON round-trips.
 */
const rewriteTemplateRefs = <T>(value: T, renames: ReadonlyMap<string, string>): T => {
  if (renames.size === 0) return value;
  if (typeof value === "string") {
    return rewriteTemplateString(value, renames) as T;
  }
  if (Array.isArray(value)) {
    return value.map((item) => rewriteTemplateRefs(item, renames)) as T;
  }
  if (value !== null && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const [key, entry] of Object.entries(value)) {
      out[key] = rewriteTemplateRefs(entry, renames);
    }
    return out as T;
  }
  return value;
};

export const templateRoleOf = (service: TemplateServiceConfig) =>
  typeof service.clusterRole === "string" ? service.clusterRole : undefined;

const templateNameOf = (service: TemplateServiceConfig) =>
  typeof service.name === "string" ? service.name : "";

export const withTemplateVariable = (
  service: TemplateServiceConfig,
  name: string,
  value: string,
): TemplateServiceConfig => ({
  ...service,
  variables: {
    ...(isJsonRecord(service.variables) ? service.variables : {}),
    [name]: { defaultValue: value },
  },
});

const trailingNumber = (name: string | null | undefined) =>
  Number(/(\d+)$/.exec(name ?? "")?.[1] ?? 0);

const withoutTrailingNumber = (name: string) => name.replace(/-\d+$/, "");

const privateDomainRef = (name: string) => `\${{${name}.RAILWAY_PRIVATE_DOMAIN}}`;

const cloneTemplateService = (
  service: TemplateServiceConfig,
  suffix: string,
): TemplateServiceConfig => ({
  ...service,
  ...(service.name != null
    ? { name: `${withoutTrailingNumber(templateNameOf(service))}-${suffix}` }
    : {}),
  ...(isJsonRecord(service.volumeMounts)
    ? {
        volumeMounts: Object.fromEntries(
          Object.entries(service.volumeMounts).map(([id, mount]) => [`${id}-${suffix}`, mount]),
        ),
      }
    : {}),
});

/** Clones or removes the role's highest-numbered services until it has `count`, as Railway's CLI does. */
const scaleTemplateRole = (
  services: Record<string, TemplateServiceConfig>,
  role: "replica" | "internal",
  count: number,
): Record<string, TemplateServiceConfig> => {
  const existing = Object.entries(services)
    .filter(([, service]) => templateRoleOf(service) === role)
    .sort(([, a], [, b]) => trailingNumber(templateNameOf(a)) - trailingNumber(templateNameOf(b)));
  const template = existing[0]?.[1];
  if (template === undefined || existing.length === count) return services;
  if (count < existing.length) {
    const dropped = new Set(existing.slice(count).map(([key]) => key));
    return Object.fromEntries(Object.entries(services).filter(([key]) => !dropped.has(key)));
  }
  const start =
    Math.max(0, ...existing.map(([, service]) => trailingNumber(templateNameOf(service)))) + 1;
  const base = withoutTrailingNumber(templateNameOf(template)).toLowerCase() || role;
  const prefix = role === "replica" && !base.includes("replica") ? `${base}-replica` : base;
  const added = Array.from({ length: count - existing.length }, (_, index) => {
    const number = start + index;
    return [`${prefix}${number}`, cloneTemplateService(template, String(number))] as const;
  });
  return { ...services, ...Object.fromEntries(added) };
};

const withEdgeProxyCount = (
  services: Record<string, TemplateServiceConfig>,
  proxies: number,
): Record<string, TemplateServiceConfig> =>
  Object.fromEntries(
    Object.entries(services).map(([key, service]) => [
      key,
      templateRoleOf(service) === "edge"
        ? {
            ...service,
            deploy: {
              ...(isJsonRecord(service.deploy) ? service.deploy : {}),
              numReplicas: proxies,
            },
          }
        : service,
    ]),
  );

const allowedTemplateSizes = (
  root: TemplateServiceConfig | undefined,
  field: "replica" | "internal" | "edge",
): ReadonlyArray<number> | undefined => root?.haConversionConfig?.[field]?.options ?? undefined;

export interface ClusterWiringConfig {
  readonly replicaNodeNameVariable?: string;
  readonly dataNodesVariable?: string;
  readonly dataNodesEntryFormat?: string;
  readonly peerHostsVariable?: string;
  readonly peerHostsEntryFormat?: string;
  readonly internalNodeNameVariable?: string;
  readonly coordinatorHostsVariable?: string;
  readonly coordinatorPort?: number;
  readonly quorumVariable?: string;
}

const clusterWiringOf = (
  root: TemplateServiceConfig,
  defaultWiring?: ClusterWiringConfig,
): ClusterWiringConfig | undefined =>
  root.clusterWiring != null
    ? {
        replicaNodeNameVariable: root.clusterWiring.replicaNodeNameVariable ?? undefined,
        dataNodesVariable: root.clusterWiring.dataNodesVariable ?? undefined,
        dataNodesEntryFormat: root.clusterWiring.dataNodesEntryFormat ?? undefined,
        peerHostsVariable: root.clusterWiring.peerHostsVariable ?? undefined,
        peerHostsEntryFormat: root.clusterWiring.peerHostsEntryFormat ?? undefined,
        internalNodeNameVariable: root.clusterWiring.internalNodeNameVariable ?? undefined,
        coordinatorHostsVariable: root.clusterWiring.coordinatorHostsVariable ?? undefined,
        coordinatorPort: root.clusterWiring.coordinatorPort ?? undefined,
        quorumVariable: root.clusterWiring.quorumVariable ?? undefined,
      }
    : defaultWiring;

/** Restamps node names, data-node lists, peer lists, coordinator hosts, and quorum after sizing/renaming. */
const restampClusterWiring = (
  services: Record<string, TemplateServiceConfig>,
  options: { readonly defaultWiring?: ClusterWiringConfig } = {},
): Record<string, TemplateServiceConfig> => {
  const root = Object.values(services).find((service) => templateRoleOf(service) === "root");
  if (root === undefined) return services;
  const wiring = clusterWiringOf(root, options.defaultWiring);
  if (wiring === undefined) return services;
  const rootName = templateNameOf(root);
  const entry = (format: string, name: string) =>
    format.replaceAll("{host}", privateDomainRef(name)).replaceAll("{rootName}", rootName);
  const dataEntries = Object.entries(services).filter(([, service]) => {
    const role = templateRoleOf(service);
    return role === "root" || role === "replica";
  });
  const dataNodes = dataEntries.map(([, service]) => templateNameOf(service)).sort();
  const coordinators = Object.values(services)
    .filter((service) => templateRoleOf(service) === "internal")
    .map(templateNameOf)
    .sort();
  const peers =
    wiring.peerHostsEntryFormat !== undefined
      ? dataNodes.map((name) => entry(wiring.peerHostsEntryFormat!, name)).join(",")
      : undefined;
  const nodes =
    wiring.dataNodesEntryFormat !== undefined
      ? dataNodes.map((name) => entry(wiring.dataNodesEntryFormat!, name)).join(",")
      : undefined;
  const quorum = String(Math.floor(dataEntries.length / 2) + 1);
  return Object.fromEntries(
    Object.entries(services).map(([key, service]) => {
      let next = service;
      const role = templateRoleOf(service);
      if (role === "replica" && wiring.replicaNodeNameVariable !== undefined) {
        next = withTemplateVariable(
          next,
          wiring.replicaNodeNameVariable,
          (templateNameOf(service) || key).toLowerCase(),
        );
      }
      if (role === "internal" && wiring.internalNodeNameVariable !== undefined) {
        next = withTemplateVariable(
          next,
          wiring.internalNodeNameVariable,
          templateNameOf(service).toLowerCase(),
        );
      }
      if (role === "edge" && wiring.dataNodesVariable !== undefined && nodes !== undefined) {
        next = withTemplateVariable(next, wiring.dataNodesVariable, nodes);
      }
      if (
        (role === "root" || role === "replica") &&
        wiring.peerHostsVariable !== undefined &&
        peers !== undefined
      ) {
        next = withTemplateVariable(next, wiring.peerHostsVariable, peers);
      }
      if (
        (role === "root" || role === "replica") &&
        wiring.coordinatorHostsVariable !== undefined &&
        wiring.coordinatorPort !== undefined
      ) {
        const port = wiring.coordinatorPort;
        next = withTemplateVariable(
          next,
          wiring.coordinatorHostsVariable,
          coordinators.map((name) => `${privateDomainRef(name)}:${port}`).join(","),
        );
      }
      if ((role === "root" || role === "replica") && wiring.quorumVariable !== undefined) {
        next = withTemplateVariable(next, wiring.quorumVariable, quorum);
      }
      return [key, next];
    }),
  );
};

/**
 * Validates and scales HA template roles, names members after the root
 * (`<root>-2`, … and `<root>-ha`), rewrites `${{Service.VAR}}` references,
 * reparents members to `serviceId`, and restamps cluster wiring either before
 * or after renaming.
 */
export const withClusterMemberNames = <SizeE = never>(
  services: Record<string, TemplateServiceConfig>,
  input: {
    readonly serviceId: string;
    readonly rootName: string;
    readonly numberedRoles: ReadonlyArray<"replica" | "internal">;
    readonly restampOrder: "beforeRename" | "afterRename";
    readonly defaultWiring?: ClusterWiringConfig;
    readonly replicas?: number;
    readonly coordinators?: number;
    readonly proxies?: number;
    readonly onInvalidSize?: (info: {
      readonly field: "replicas" | "coordinators" | "proxies";
      readonly allowed: ReadonlyArray<number>;
      readonly desired: number;
    }) => SizeE;
  },
): Effect.Effect<Record<string, TemplateServiceConfig>, SizeE> =>
  Effect.gen(function* () {
    let sized: Record<string, TemplateServiceConfig> = { ...services };
    if (input.onInvalidSize !== undefined) {
      const root = Object.values(sized).find((service) => templateRoleOf(service) === "root");
      for (const [field, role, desired] of [
        ["replicas", "replica", input.replicas],
        ["coordinators", "internal", input.coordinators],
        ["proxies", "edge", input.proxies],
      ] as const) {
        if (desired === undefined) continue;
        const allowed = allowedTemplateSizes(root, role);
        if (allowed !== undefined && !allowed.includes(desired)) {
          return yield* Effect.fail(input.onInvalidSize({ field, allowed, desired }));
        }
      }
    }
    if (input.replicas !== undefined) sized = scaleTemplateRole(sized, "replica", input.replicas);
    if (input.coordinators !== undefined) {
      sized = scaleTemplateRole(sized, "internal", input.coordinators);
    }
    if (input.proxies !== undefined) sized = withEdgeProxyCount(sized, input.proxies);
    const rootTemplateName = templateNameOf(
      Object.values(sized).find((service) => templateRoleOf(service) === "root") ?? {},
    );
    const wanted = new Map<string, string>();
    for (const [key, service] of Object.entries(sized)) {
      if (templateRoleOf(service) === "root") wanted.set(key, input.rootName);
      if (templateRoleOf(service) === "edge") {
        wanted.set(key, clipDatabaseName(input.rootName, "-ha"));
      }
    }
    const numbered = input.numberedRoles.flatMap((role) =>
      Object.entries(sized)
        .filter(([, service]) => templateRoleOf(service) === role)
        .sort(
          ([, a], [, b]) => trailingNumber(templateNameOf(a)) - trailingNumber(templateNameOf(b)),
        ),
    );
    numbered.forEach(([key], index) =>
      wanted.set(key, clipDatabaseName(input.rootName, `-${index + 2}`)),
    );
    const renames = new Map<string, string>();
    for (const [key, to] of wanted) {
      const from = templateNameOf(sized[key]!);
      if (from.length > 0) renames.set(from, to);
    }
    const prepared =
      input.restampOrder === "beforeRename"
        ? restampClusterWiring(sized, { defaultWiring: input.defaultWiring })
        : sized;
    const rewritten = rewriteTemplateRefs(prepared, renames);
    const renamed: Record<string, TemplateServiceConfig> = Object.fromEntries(
      Object.entries(rewritten).map(([key, service]) => {
        const name = wanted.get(key);
        return [
          key,
          {
            ...service,
            ...(name !== undefined ? { name } : {}),
            ...(rootTemplateName.length > 0 && service.parentServiceId === rootTemplateName
              ? { parentServiceId: input.serviceId }
              : {}),
          },
        ];
      }),
    );
    return input.restampOrder === "afterRename"
      ? restampClusterWiring(renamed, { defaultWiring: input.defaultWiring })
      : renamed;
  });

/**
 * Waits for the primary and every HA member service to finish deploying,
 * returning any rows that did not reach `SUCCESS`. The primary must show a
 * deployment newer than `rootDeploymentBefore`: its standalone deployment still
 * reads `SUCCESS` until Railway registers the new one.
 */
export const waitForCluster = (input: {
  readonly environmentId: string;
  readonly rootId: string;
  readonly rootDeploymentBefore: string | undefined;
  readonly memberIds: ReadonlyArray<string>;
  readonly times?: number;
}) => {
  const observe = Effect.forEach(
    [input.rootId, ...input.memberIds],
    (id) =>
      getDatabaseInstance(input.environmentId, id).pipe(
        Effect.map((instance) => {
          const latest = instance?.latestDeployment ?? undefined;
          const stale = id === input.rootId && latest?.id === input.rootDeploymentBefore;
          return {
            id,
            deploymentId: latest?.id ?? undefined,
            status: stale ? "QUEUED" : (latest?.status ?? "QUEUED"),
          };
        }),
      ),
    { concurrency: 4 },
  );
  return observe.pipe(
    Effect.repeat({
      until: (rows) => rows.every((row) => deployReady(row.status) || deployFailed(row.status)),
      times: input.times ?? 60,
      schedule: Schedule.spaced("5 seconds"),
    }),
    Effect.map((rows) => rows.filter((row) => !deployReady(row.status))),
  );
};

const HA_TEMPLATE_GROUP_NAME: Record<"Postgres" | "MySQL" | "Redis" | "Mongo", string> = {
  Postgres: "PostgreSQL HA",
  MySQL: "MySQL HA",
  Redis: "Redis HA",
  Mongo: "Mongo HA",
};

/**
 * Classifies an interrupted HA conversion's staged patch strictly for `serviceId`,
 * never claiming unrelated `isCreated: true` services, volumes, or groups.
 */
export const splitResumedHighAvailabilityChanges = (
  patch: EnvironmentConfig | null | undefined,
  input: {
    readonly engine: "Postgres" | "MySQL" | "Redis" | "Mongo";
    readonly serviceId: string;
    readonly groupName: string;
    readonly configGroupIds: ReadonlySet<string>;
    readonly volumeId?: string;
    readonly recoveryArchiveVars?: ReadonlyArray<string>;
    readonly bucketNamesById?: ReadonlyMap<string, string>;
  },
) => {
  const services = patch?.services ?? {};
  const templateGroupName = HA_TEMPLATE_GROUP_NAME[input.engine];
  const candidateGroupIds = new Set<string>();
  const rootGroupId = services[input.serviceId]?.groupId;
  if (typeof rootGroupId === "string" && !input.configGroupIds.has(rootGroupId)) {
    candidateGroupIds.add(rootGroupId);
  }
  for (const service of Object.values(services)) {
    if (
      service?.parentServiceId === input.serviceId &&
      typeof service.groupId === "string" &&
      !input.configGroupIds.has(service.groupId)
    ) {
      candidateGroupIds.add(service.groupId);
    }
  }
  for (const [id, group] of Object.entries(patch?.groups ?? {})) {
    if (input.configGroupIds.has(id) || group?.isDeleted === true) continue;
    if (group?.name === input.groupName || group?.name === templateGroupName) {
      candidateGroupIds.add(id);
    }
  }
  return splitStagedChanges(patch, input.serviceId, {
    groupName: input.groupName,
    extraVolumeIds:
      input.volumeId !== undefined && input.volumeId.length > 0 ? [input.volumeId] : undefined,
    ownsGroup: (groupId) => candidateGroupIds.has(groupId),
    recoveryArchiveVars: input.recoveryArchiveVars,
    bucketNamesById: input.bucketNamesById,
  });
};

/**
 * Unified HA conversion shared by Postgres, MySQL, Redis, and Mongo:
 * resumes an interrupted staged conversion or validates eligibility, backs up
 * the root volume, clears custom start commands, stages the HA template, names
 * its newly created group(s), commits, disarms rollback while waiting for the
 * commit workflow under the environment config lock, polls for the live
 * cluster, claims its groups and members, and waits for every member to finish
 * deploying.
 */
export const enableHighAvailability = <
  Cluster,
  PrepareE = never,
  PrepareR = never,
  BuildE = never,
  BuildR = never,
  AwaitE = never,
  AwaitR = never,
  StageAwaitE = AwaitE,
  StageAwaitR = AwaitR,
  ClearE = never,
  ClearR = never,
  ForeignE = never,
  WorkflowFailE = never,
  ConvFailE = never,
  RollbackA = unknown,
  RollbackE = never,
  RollbackR = never,
  ReadClusterE = never,
  ReadClusterR = never,
  UnreadyE = never,
  UnreadyR = never,
>(input: {
  readonly engine: "Postgres" | "MySQL" | "Redis" | "Mongo";
  readonly fqn: string;
  readonly projectId: string;
  readonly environmentId: string;
  readonly serviceId: string;
  readonly groupName: string;
  readonly templateCode: string;
  readonly volumeId: string;
  readonly volumeInstanceId: string;
  readonly startCommand?: string | null | undefined;
  readonly rootDeploymentBefore?: string | undefined;
  readonly commitMessage: string;
  readonly commitStep?: string;
  readonly pollStagedConversion?: boolean;
  readonly clusterSettleTimes?: number;
  readonly archiveVars?: ReadonlyArray<string>;
  readonly waitGroupGoneOnRollback?: boolean;
  readonly awaitWorkflowOnRollback?: boolean;
  readonly prepare?: () => Effect.Effect<
    { readonly rootDeploymentBefore?: string | undefined } | void,
    PrepareE,
    PrepareR
  >;
  readonly buildConfig: (
    serializedConfig: unknown,
  ) => Effect.Effect<TemplateConfig, BuildE, BuildR>;
  readonly afterClearStartCommand?: () => Effect.Effect<void, ClearE, ClearR>;
  readonly awaitWorkflow: (
    workflowId: string | null | undefined,
    step: string,
  ) => Effect.Effect<void, AwaitE, AwaitR>;
  readonly awaitStageWorkflow?: (
    workflowId: string | null | undefined,
    step: string,
    groupsBefore: ReadonlySet<string>,
  ) => Effect.Effect<void, StageAwaitE, StageAwaitR>;
  readonly onBackupWorkflowFailed: (failure: {
    readonly workflowId?: string;
    readonly error: string;
  }) => WorkflowFailE;
  readonly onForeignStaged: () => ForeignE;
  readonly onNothingStaged: () => ConvFailE | WorkflowFailE;
  readonly onClusterTimeout: () => ConvFailE;
  readonly readCluster: Effect.Effect<Cluster | undefined, ReadClusterE, ReadClusterR>;
  readonly memberIdsOf: (cluster: Cluster) => ReadonlyArray<string>;
  readonly onUnready: (
    unready: ReadonlyArray<{
      readonly id: string;
      readonly deploymentId: string | undefined;
      readonly status: string;
    }>,
  ) => Effect.Effect<never, UnreadyE, UnreadyR>;
  readonly customRollback?: (context: {
    readonly existingGroupIds: ReadonlySet<string> | undefined;
    readonly existingServiceIds: ReadonlySet<string> | undefined;
    readonly preserveVolumeIds: ReadonlySet<string>;
    readonly templateGroup: ((groupId: string) => boolean) | undefined;
    readonly stagedNewServiceIds: ReadonlyArray<string> | undefined;
    readonly stagedNewVolumeIds: ReadonlyArray<string> | undefined;
    readonly stagedGroupIds: ReadonlyArray<string> | undefined;
  }) => Effect.Effect<RollbackA, RollbackE, RollbackR>;
}) =>
  Effect.gen(function* () {
    const { projectId, environmentId, serviceId } = input;
    const resource = `Railway.${input.engine}`;
    const stageStep = `staging Railway's ${input.templateCode} template`;
    let rootDeploymentBefore = input.rootDeploymentBefore;
    let preserveVolumeIds: ReadonlySet<string> = new Set(
      input.volumeId.length > 0 ? [input.volumeId] : [],
    );
    let volumesBefore: ReadonlySet<string> | undefined;
    let existingGroupIds: ReadonlySet<string> | undefined;
    let existingServiceIds: ReadonlySet<string> | undefined;
    let templateGroup: ((groupId: string) => boolean) | undefined;
    let stagedNewServiceIds: ReadonlyArray<string> | undefined;
    let stagedNewVolumeIds: ReadonlyArray<string> | undefined;
    let stagedGroupIds: ReadonlyArray<string> | undefined;

    let preStaged: Effect.Success<ReturnType<typeof readStagedChanges>> | undefined;
    let preparedMutated = false;
    if (input.prepare !== undefined) {
      preStaged = yield* readStagedChanges(environmentId);
      const alreadyStagedConversion =
        preStaged.status === "STAGED" && stagesDatabaseConversion(preStaged.patch, serviceId);
      if (!alreadyStagedConversion) {
        const prepared = yield* input.prepare();
        if (prepared !== undefined) {
          preparedMutated = true;
          if (prepared.rootDeploymentBefore !== undefined) {
            rootDeploymentBefore = prepared.rootDeploymentBefore;
          }
        }
      }
    }

    const readExistingGroups = Effect.gen(function* () {
      const projectGroupIds =
        projectId.length > 0
          ? yield* projectGroups(projectId, (group) => group.id).pipe(
              Effect.catchTag("RailwayNotFound", () => Effect.succeed([])),
            )
          : [];
      const committedConfig = yield* readOptionalEnvironmentConfig(environmentId);
      const configGroupIds = new Set(Object.keys(committedConfig?.groups ?? {}));
      return { projectGroupIds, configGroupIds, committedConfig };
    });

    const { groupIds: committedGroupIds } = yield* withStagedEnvironmentRollback({
      environmentId,
      resource,
      rollback: Effect.suspend(() =>
        Effect.gen(function* () {
          if (input.customRollback !== undefined) {
            yield* input.customRollback({
              existingGroupIds,
              existingServiceIds,
              preserveVolumeIds,
              templateGroup,
              stagedNewServiceIds,
              stagedNewVolumeIds,
              stagedGroupIds,
            });
            return;
          }
          yield* discardStagedDatabaseChanges({
            engine: input.engine,
            projectId,
            environmentId,
            serviceId,
            groupName: input.groupName,
            extraServiceIds: stagedNewServiceIds,
            extraVolumeIds: stagedNewVolumeIds,
            extraGroupIds: stagedGroupIds,
            ownsGroup: templateGroup,
            recoveryArchiveVars: input.archiveVars,
            deleteCreatedResources: true,
            volumesBefore,
            preserveVolumeIds,
            preserveGroupIds: existingGroupIds,
            awaitWorkflow: input.awaitWorkflowOnRollback ? input.awaitWorkflow : undefined,
            waitGroupGone: input.waitGroupGoneOnRollback,
          });
        }),
      ),
      effect: (markStaged, disarmRollback) =>
        Effect.gen(function* () {
          const commitMatchedStaged = (
            patch: EnvironmentConfig | null | undefined,
            groupIds: ReadonlyArray<string>,
          ) =>
            Effect.gen(function* () {
              const renameGroupIds = groupIds.filter(
                (groupId) =>
                  !existingGroupIds!.has(groupId) &&
                  patch?.groups?.[groupId]?.isDeleted !== true &&
                  patch?.groups?.[groupId]?.name !== input.groupName,
              );
              if (renameGroupIds.length > 0) {
                yield* mergeStagedChanges(environmentId, {
                  groups: Object.fromEntries(
                    renameGroupIds.map((groupId) => [groupId, { name: input.groupName }]),
                  ),
                });
              }
              const workflowId = yield* commitStagedChanges(environmentId, input.commitMessage);
              yield* disarmRollback;
              // Hold the environment config lock across the commit workflow so
              // concurrent environmentApplyChangeSet writes do not hit stale ETags.
              yield* input.awaitWorkflow(workflowId, input.commitStep ?? input.commitMessage);
              return {
                groupIds: groupIds.filter((groupId) => !existingGroupIds!.has(groupId)),
              };
            });

          let initialStaged =
            preStaged !== undefined && !preparedMutated
              ? preStaged
              : yield* readStagedChanges(environmentId);
          const resumed =
            initialStaged.status === "STAGED" &&
            stagesDatabaseConversion(initialStaged.patch, serviceId);
          if (resumed) {
            const resumedCommit = yield* withEnvironmentConfigLock(
              environmentId,
              Effect.gen(function* () {
                const latest = yield* readStagedChanges(environmentId);
                if (
                  latest.status !== "STAGED" ||
                  !stagesDatabaseConversion(latest.patch, serviceId)
                ) {
                  initialStaged = latest;
                  return undefined;
                }
                const { projectGroupIds, configGroupIds, committedConfig } =
                  yield* readExistingGroups;
                const patch = latest.patch;
                const bucketNamesById = yield* readStagedBucketNames(
                  projectId,
                  patch,
                  input.archiveVars,
                );
                const parts = splitResumedHighAvailabilityChanges(patch, {
                  engine: input.engine,
                  serviceId,
                  groupName: input.groupName,
                  configGroupIds,
                  volumeId: input.volumeId,
                  recoveryArchiveVars: input.archiveVars,
                  bucketNamesById,
                });
                if (hasStagedPatchContent(parts.rest)) {
                  return yield* Effect.fail(input.onForeignStaged());
                }
                const matchedGroupIds = parts.groupIds.filter(
                  (id) => !configGroupIds.has(id) && patch?.groups?.[id]?.isDeleted !== true,
                );
                const matchedGroupSet = new Set(matchedGroupIds);
                stagedGroupIds = matchedGroupIds;
                existingGroupIds = new Set(
                  [...projectGroupIds, ...configGroupIds].filter((id) => !matchedGroupSet.has(id)),
                );
                templateGroup = (groupId: string) => matchedGroupSet.has(groupId);
                stagedNewServiceIds = parts.serviceIds.filter(
                  (id) =>
                    patch?.services?.[id]?.isCreated === true &&
                    committedConfig?.services?.[id] == null,
                );
                stagedNewVolumeIds = parts.volumeIds.filter(
                  (id) =>
                    patch?.volumes?.[id]?.isCreated === true &&
                    committedConfig?.volumes?.[id] == null,
                );
                yield* markStaged;
                return yield* commitMatchedStaged(patch, parts.groupIds);
              }),
            );
            if (resumedCommit !== undefined) {
              return resumedCommit;
            }
          }

          if (initialStaged.status === "STAGED" && hasStagedPatchContent(initialStaged.patch)) {
            const resumedNonConversion = yield* withEnvironmentConfigLock(
              environmentId,
              Effect.gen(function* () {
                const latest = yield* readStagedChanges(environmentId);
                if (latest.status !== "STAGED" || !hasStagedPatchContent(latest.patch)) {
                  return undefined;
                }
                const resumable = yield* stagedMatchesOnlyResource({
                  projectId,
                  patch: latest.patch,
                  serviceId,
                  groupName: input.groupName,
                  extraVolumeIds: input.volumeId.length > 0 ? [input.volumeId] : undefined,
                  recoveryArchiveVars: input.archiveVars,
                });
                if (!resumable) {
                  return yield* Effect.fail(input.onForeignStaged());
                }
                return {
                  workflowId: yield* commitStagedChanges(environmentId, RESUME_STAGED_MESSAGE),
                };
              }),
            );
            if (resumedNonConversion !== undefined) {
              yield* input.awaitWorkflow(resumedNonConversion.workflowId, RESUME_STAGED_MESSAGE);
              yield* waitForPatches(environmentId);
            }
          }
          const template = yield* readTemplateByCode(input.templateCode);
          const serializedConfig = yield* input.buildConfig(template.serializedConfig);
          if ((input.startCommand ?? "").length > 0) {
            const cleared = yield* withEnvironmentConfigLock(
              environmentId,
              clearDatabaseStartCommand(environmentId, serviceId),
            );
            yield* input.awaitWorkflow(cleared, "clearing the start command");
            if (input.afterClearStartCommand !== undefined) {
              yield* input.afterClearStartCommand();
            }
          }
          yield* backupRootVolume({
            volumeInstanceId: input.volumeInstanceId,
            awaitWorkflow: (workflowId) =>
              input.awaitWorkflow(workflowId, "backing the volume up before HA"),
            onWorkflowFailed: input.onBackupWorkflowFailed,
          });
          return yield* withEnvironmentConfigLock(
            environmentId,
            Effect.gen(function* () {
              const lockedStaged = yield* readStagedChanges(environmentId);
              if (lockedStaged.status === "STAGED" && hasStagedPatchContent(lockedStaged.patch)) {
                return yield* Effect.fail(input.onForeignStaged());
              }
              const existingVolumes = yield* listVolumeInstances(environmentId, projectId);
              volumesBefore = new Set(existingVolumes.map((row) => row.volumeId));
              if (input.customRollback !== undefined) {
                preserveVolumeIds = volumesBefore;
              }
              const { projectGroupIds, configGroupIds, committedConfig } =
                yield* readExistingGroups;
              existingGroupIds = new Set([...projectGroupIds, ...configGroupIds]);
              const initialServices =
                projectId.length > 0 ? yield* listLiveProjectServices(projectId) : [];
              existingServiceIds = new Set([
                ...initialServices.map((service) => service.id),
                ...Object.keys(committedConfig?.services ?? {}),
              ]);
              templateGroup = (groupId: string) => !existingGroupIds!.has(groupId);
              yield* markStaged;
              const deployed = yield* templateDeployV2({
                templateId: template.id,
                projectId,
                environmentId,
                existingRootServiceId: serviceId,
                serializedConfig,
                stageOnly: true,
              });
              if (input.awaitStageWorkflow !== undefined) {
                yield* input.awaitStageWorkflow(deployed.workflowId, stageStep, existingGroupIds);
              } else {
                yield* input.awaitWorkflow(deployed.workflowId, stageStep);
              }
              const readyCheck =
                input.pollStagedConversion === true
                  ? (next: {
                      readonly status: string;
                      readonly patch?: EnvironmentConfig | null;
                    }) =>
                      next.status === "STAGED" && stagesDatabaseConversion(next.patch, serviceId)
                  : (next: {
                      readonly status: string;
                      readonly patch?: EnvironmentConfig | null;
                    }) => next.status === "STAGED" && hasStagedPatchContent(next.patch);
              const stagedNext = yield* readStagedChanges(environmentId).pipe(
                Effect.repeat({
                  until: readyCheck,
                  times: input.pollStagedConversion === true ? 12 : 10,
                  schedule: Schedule.spaced(
                    input.pollStagedConversion === true ? "5 seconds" : "500 millis",
                  ),
                }),
                Effect.filterOrFail(readyCheck, input.onNothingStaged),
              );
              stagedNewServiceIds = Object.keys(stagedNext.patch?.services ?? {}).filter(
                (id) => !existingServiceIds!.has(id),
              );
              stagedNewVolumeIds = Object.keys(stagedNext.patch?.volumes ?? {}).filter(
                (id) => !volumesBefore!.has(id),
              );
              stagedGroupIds = Object.keys(stagedNext.patch?.groups ?? {}).filter(
                (id) =>
                  !existingGroupIds!.has(id) && stagedNext.patch?.groups?.[id]?.isDeleted !== true,
              );
              const bucketNamesById = yield* readStagedBucketNames(
                projectId,
                stagedNext.patch,
                input.archiveVars,
              );
              const parts = splitStagedChanges(stagedNext.patch, serviceId, {
                groupName: input.groupName,
                extraServiceIds: stagedNewServiceIds,
                extraVolumeIds: stagedNewVolumeIds,
                extraGroupIds: stagedGroupIds,
                ownsGroup: templateGroup,
                recoveryArchiveVars: input.archiveVars,
                bucketNamesById,
              });
              if (hasStagedPatchContent(parts.rest)) {
                return yield* Effect.fail(input.onForeignStaged());
              }
              return yield* commitMatchedStaged(stagedNext.patch, parts.groupIds);
            }),
          );
        }),
    });

    const cluster = yield* input.readCluster.pipe(
      Effect.repeat({
        until: (found) => found !== undefined,
        times: input.clusterSettleTimes ?? 12,
        schedule: Schedule.spaced("5 seconds"),
      }),
      Effect.filterOrFail((found): found is Cluster => found !== undefined, input.onClusterTimeout),
    );
    const memberIds = input.memberIdsOf(cluster);
    if (memberIds.length > 0 || committedGroupIds.length > 0) {
      yield* ownership.claimCluster(
        { environmentId, fqn: input.fqn },
        {
          members: clusterMemberTargets(environmentId, projectId, memberIds),
          groupIds: committedGroupIds,
        },
      );
    }
    const unready = yield* waitForCluster({
      environmentId,
      rootId: serviceId,
      rootDeploymentBefore,
      memberIds,
    });
    if (unready.length > 0) {
      return yield* input.onUnready(unready);
    }
    return cluster;
  });

const DATABASE_WORKFLOW_FAILED_TAGS: ReadonlySet<string> = new Set([
  "Railway.PostgresWorkflowFailed",
  "Railway.MySQLWorkflowFailed",
  "Railway.RedisWorkflowFailed",
  "Railway.MongoWorkflowFailed",
]);

const TRANSIENT_HA_REVERT_PRIMARY_PATTERNS = [
  /couldn['’]t confirm which node is the primary/i,
  /try again once all nodes are running/i,
] as const;

/**
 * Matches Railway's transient HA revert refusal when a cluster has not yet
 * confirmed its primary node ("Railway couldn't confirm which node is the
 * primary..., so HA wasn't removed... Try again once all nodes are running.").
 */
export const isTransientRevertPrimaryElectionError = (error: unknown): boolean => {
  if (typeof error !== "object" || error === null || !("_tag" in error)) return false;
  if (typeof error._tag !== "string" || !DATABASE_WORKFLOW_FAILED_TAGS.has(error._tag)) {
    return false;
  }
  const detail =
    "error" in error && typeof error.error === "string"
      ? error.error
      : "message" in error && typeof error.message === "string"
        ? error.message
        : "";
  return TRANSIENT_HA_REVERT_PRIMARY_PATTERNS.some((pattern) => pattern.test(detail));
};

const revertPrimaryElectionRetrySchedule = Schedule.min([
  Schedule.exponential("5 seconds"),
  Schedule.spaced("15 seconds"),
]);

/**
 * Deletes detached HA member services, their volumes, and HA group(s) after a
 * cluster revert (or on retry when a prior disable reverted the cluster before
 * finishing member cleanup).
 */
const cleanupDetachedClusterMembers = <
  AwaitE = never,
  AwaitR = never,
  GroupIdsE = never,
  GroupIdsR = never,
>(input: {
  readonly resourceType: "Postgres" | "MySQL" | "Redis" | "Mongo";
  readonly fqn: string;
  readonly projectId: string;
  readonly environmentId: string;
  readonly memberIds: ReadonlyArray<string>;
  readonly clusterVolumeIds: ReadonlyArray<string>;
  readonly volumeLabel: (volumeId: string, row: CloudInstance | undefined) => string;
  readonly groupIds:
    | ReadonlyArray<string>
    | Effect.Effect<ReadonlyArray<string>, GroupIdsE, GroupIdsR>;
  readonly awaitGroupWorkflow?: (
    workflowId: string | null | undefined,
    step: string,
  ) => Effect.Effect<void, AwaitE, AwaitR>;
  readonly snapshot?: {
    readonly members: ReadonlyArray<CloudService | undefined>;
    readonly memberVolumes: ReadonlyArray<CloudInstance>;
    readonly volumeIds: ReadonlyArray<string>;
  };
  readonly preChecked?: {
    readonly memberTargets: ReadonlyArray<ownership.OwnedTarget>;
    readonly groupIds: ReadonlyArray<string>;
  };
}) =>
  Effect.gen(function* () {
    const { projectId, environmentId, memberIds, clusterVolumeIds } = input;
    const members =
      input.snapshot !== undefined
        ? input.snapshot.members
        : yield* Effect.forEach(memberIds, getById, { concurrency: 4 });
    const memberVolumes =
      input.snapshot !== undefined
        ? input.snapshot.memberVolumes
        : (yield* listVolumeInstances(environmentId, projectId)).filter(
            (row) =>
              (row.serviceId != null && memberIds.includes(row.serviceId)) ||
              clusterVolumeIds.includes(row.volumeId),
          );
    const volumeIds =
      input.snapshot !== undefined
        ? input.snapshot.volumeIds
        : [...new Set([...memberVolumes.map((row) => row.volumeId), ...clusterVolumeIds])];
    const resolvedGroupIds: ReadonlyArray<string> = Effect.isEffect(input.groupIds)
      ? yield* input.groupIds
      : input.groupIds;
    const memberTargets =
      input.preChecked !== undefined
        ? input.preChecked.memberTargets
        : yield* clusterMemberTargets(environmentId, projectId, memberIds, clusterVolumeIds, {
            members,
            volumes: memberVolumes,
          });
    if (input.preChecked === undefined) {
      if (memberTargets.length > 0 || resolvedGroupIds.length > 0) {
        yield* ownership.beforeDeleteCluster(
          { environmentId, fqn: input.fqn },
          { members: memberTargets, groupIds: resolvedGroupIds },
          { force: undefined },
        );
      }
    } else {
      const preCheckedGroupIds = input.preChecked.groupIds;
      const newGroupIds = resolvedGroupIds.filter((id) => !preCheckedGroupIds.includes(id));
      if (newGroupIds.length > 0) {
        yield* ownership.beforeDeleteCluster(
          { environmentId, fqn: input.fqn },
          { members: [], groupIds: newGroupIds },
          { force: undefined },
        );
      }
    }
    yield* Effect.forEach(
      members,
      (member) =>
        member === undefined
          ? Effect.void
          : deleteServiceInEnvironment({
              serviceId: member.id,
              environmentId,
              projectId,
              resourceType: input.resourceType,
              resourceName: member.name,
            }),
      { concurrency: 4 },
    );
    yield* Effect.forEach(
      volumeIds,
      (volumeId) => {
        const row = memberVolumes.find((item) => item.volumeId === volumeId);
        return deleteVolumeInEnvironment({
          volumeId,
          volumeInstanceId: row?.id ?? "",
          environmentId,
          projectId,
          label: input.volumeLabel(volumeId, row),
        });
      },
      { concurrency: 4 },
    );
    if (resolvedGroupIds.length > 0) {
      yield* deleteDatabaseGroups({
        environmentId,
        groupIds: resolvedGroupIds,
        commitMessage: `Alchemy: delete the ${input.resourceType} HA group`,
        awaitWorkflow: input.awaitGroupWorkflow,
      });
    }
    yield* ownership.releaseCluster(
      { environmentId, fqn: input.fqn },
      { members: memberTargets, groupIds: resolvedGroupIds },
    );
  });

/**
 * Retries HA teardown cleanup when an earlier disable already detached the
 * cluster from `environmentConfig` but left recorded member services, volumes,
 * or the HA group behind.
 */
export const cleanupRecordedHighAvailability = <AwaitE = never, AwaitR = never>(input: {
  readonly resourceType: "Postgres" | "MySQL" | "Redis" | "Mongo";
  readonly fqn: string;
  readonly projectId: string;
  readonly environmentId: string;
  readonly recorded: {
    readonly proxyServiceId: string;
    readonly replicaServiceIds: ReadonlyArray<string>;
    readonly coordinatorServiceIds?: ReadonlyArray<string>;
    readonly volumeIds: ReadonlyArray<string>;
    readonly groupId?: string;
  };
  readonly config: EnvironmentConfig | undefined;
  readonly groupName: string;
  readonly excludeGroupId?: string;
  readonly volumeLabel: (volumeId: string, row: CloudInstance | undefined) => string;
  readonly awaitGroupWorkflow?: (
    workflowId: string | null | undefined,
    step: string,
  ) => Effect.Effect<void, AwaitE, AwaitR>;
}) => {
  const { recorded } = input;
  const groupIds = [
    ...new Set([
      ...(recorded.groupId !== undefined ? [recorded.groupId] : []),
      ...namedGroupIdsIn(input.config, input.groupName),
    ]),
  ].filter((groupId) => groupId !== input.excludeGroupId);
  return cleanupDetachedClusterMembers({
    resourceType: input.resourceType,
    fqn: input.fqn,
    projectId: input.projectId,
    environmentId: input.environmentId,
    memberIds: [
      recorded.proxyServiceId,
      ...recorded.replicaServiceIds,
      ...(recorded.coordinatorServiceIds ?? []),
    ],
    clusterVolumeIds: recorded.volumeIds,
    volumeLabel: input.volumeLabel,
    groupIds,
    awaitGroupWorkflow: input.awaitGroupWorkflow,
  });
};

/**
 * Unified HA revert shared by Postgres, MySQL, Redis, and Mongo: snapshots
 * current cluster members and volumes, stages `templateRevert`, commits and
 * settles, then deletes the detached member services, volumes, and HA group(s).
 */
export const disableHighAvailability = <
  AppliedE,
  AppliedR,
  AwaitE = never,
  AwaitR = never,
  ForeignE = never,
  NothingStagedE = never,
  TimeoutE = never,
  GroupIdsE = never,
  GroupIdsR = never,
>(input: {
  readonly resourceType: "Postgres" | "MySQL" | "Redis" | "Mongo";
  readonly fqn: string;
  readonly projectId: string;
  readonly environmentId: string;
  readonly serviceId: string;
  readonly templateCode: string;
  readonly memberIds: ReadonlyArray<string>;
  readonly clusterVolumeIds: ReadonlyArray<string>;
  readonly groupId?: string | undefined;
  readonly initialGroupIds?: ReadonlyArray<string>;
  readonly step: string;
  readonly commitMessage: string;
  readonly commitStep?: string;
  readonly verifyStaged?: { readonly onNothingStaged: () => NothingStagedE };
  readonly applied: Effect.Effect<boolean, AppliedE, AppliedR>;
  readonly awaitWorkflow: (
    workflowId: string | null | undefined,
    step: string,
  ) => Effect.Effect<void, AwaitE, AwaitR>;
  readonly onForeignStaged: () => ForeignE;
  readonly onRevertTimeout: () => TimeoutE;
  readonly volumeLabel: (volumeId: string, row: CloudInstance | undefined) => string;
  readonly groupIds:
    | ReadonlyArray<string>
    | Effect.Effect<ReadonlyArray<string>, GroupIdsE, GroupIdsR>;
  readonly awaitGroupWorkflow?: (
    workflowId: string | null | undefined,
    step: string,
  ) => Effect.Effect<void, AwaitE, AwaitR>;
}) =>
  Effect.gen(function* () {
    const { projectId, environmentId, serviceId, memberIds, clusterVolumeIds } = input;
    const members = yield* Effect.forEach(memberIds, getById, { concurrency: 4 });
    const allVolumes = yield* listVolumeInstances(environmentId, projectId);
    const memberVolumes = allVolumes.filter(
      (row) =>
        (row.serviceId != null && memberIds.includes(row.serviceId)) ||
        clusterVolumeIds.includes(row.volumeId),
    );
    const volumeIds = [
      ...new Set([...memberVolumes.map((row) => row.volumeId), ...clusterVolumeIds]),
    ];
    const memberTargets = yield* clusterMemberTargets(
      environmentId,
      projectId,
      memberIds,
      input.clusterVolumeIds,
      { members, volumes: memberVolumes },
    );
    const preRevertGroupIds: ReadonlyArray<string> =
      input.initialGroupIds ??
      (Effect.isEffect(input.groupIds)
        ? input.groupId !== undefined
          ? [input.groupId]
          : []
        : input.groupIds);
    yield* ownership.beforeDeleteCluster(
      { environmentId, fqn: input.fqn },
      { members: memberTargets, groupIds: preRevertGroupIds },
      { force: undefined },
    );
    const done = yield* stageAndCommitDatabaseChange({
      environmentId,
      serviceId,
      resource: `Railway.${input.resourceType}`,
      step: input.step,
      commitMessage: input.commitMessage,
      commitStep: input.commitStep,
      extraServiceIds: memberIds,
      extraVolumeIds: clusterVolumeIds,
      extraGroupIds: preRevertGroupIds,
      verifyStaged: input.verifyStaged,
      rollback: () =>
        discardStagedDatabaseChanges({
          engine: input.resourceType,
          projectId,
          environmentId,
          serviceId,
          extraServiceIds: memberIds,
          extraVolumeIds: clusterVolumeIds,
          extraGroupIds: preRevertGroupIds,
          deleteCreatedResources: false,
        }),
      stage: templateRevertV2({
        templateCode: input.templateCode,
        projectId,
        environmentId,
        rootServiceId: serviceId,
        stageOnly: true,
        ...(input.groupId !== undefined ? { groupId: input.groupId } : {}),
      }).pipe(Effect.map(({ workflowId }) => workflowId)),
      applied: input.applied,
      awaitWorkflow: input.awaitWorkflow,
      onForeignStaged: input.onForeignStaged,
    }).pipe(
      Effect.retry({
        while: isTransientRevertPrimaryElectionError,
        times: 6,
        schedule: revertPrimaryElectionRetrySchedule,
      }),
    );
    if (!done) {
      yield* settleDatabaseCondition(input.applied, {
        times: 36,
        onTimeout: input.onRevertTimeout,
      });
    }
    yield* cleanupDetachedClusterMembers({
      resourceType: input.resourceType,
      fqn: input.fqn,
      projectId,
      environmentId,
      memberIds,
      clusterVolumeIds,
      volumeLabel: input.volumeLabel,
      groupIds: input.groupIds,
      awaitGroupWorkflow: input.awaitGroupWorkflow,
      snapshot: { members, memberVolumes, volumeIds },
      preChecked: { memberTargets, groupIds: preRevertGroupIds },
    });
  });

/**
 * Scales HAProxy instances in its active region, stages and commits the patch,
 * and waits until `applied` reports the desired replica count.
 */
export const scaleClusterProxies = <
  NoRegionE,
  AppliedE,
  AppliedR,
  AwaitE,
  AwaitR,
  ForeignE,
  TimeoutE,
>(input: {
  readonly engine: "Postgres" | "MySQL" | "Redis" | "Mongo";
  readonly environmentId: string;
  readonly serviceId: string;
  readonly proxyServiceId: string;
  readonly proxies: number;
  readonly proxyRegions?: Readonly<Record<string, { readonly numReplicas?: number | null } | null>>;
  readonly step: string;
  readonly commitMessage: string;
  readonly applied: Effect.Effect<boolean, AppliedE, AppliedR>;
  readonly awaitWorkflow: (
    workflowId: string | null | undefined,
    step: string,
  ) => Effect.Effect<void, AwaitE, AwaitR>;
  readonly onNoRegion: () => NoRegionE;
  readonly onForeignStaged: () => ForeignE;
  readonly onTimeout: () => TimeoutE;
}) =>
  Effect.gen(function* () {
    const regions =
      input.proxyRegions ??
      (yield* readOptionalEnvironmentConfig(input.environmentId).pipe(
        Effect.map(
          (config) => config?.services?.[input.proxyServiceId]?.deploy?.multiRegionConfig ?? {},
        ),
      ));
    const activeRegions = Object.entries(regions).filter(([, placement]) => placement != null);
    const firstRegion = activeRegions[0]?.[0];
    if (firstRegion === undefined) {
      return yield* Effect.fail(input.onNoRegion());
    }
    const otherRegions = activeRegions.slice(1);
    const otherReplicas = otherRegions.reduce(
      (sum, [, placement]) => sum + (placement?.numReplicas ?? 0),
      0,
    );
    const nextMultiRegionConfig: Record<string, { readonly numReplicas?: number | null } | null> = {
      ...regions,
    };
    if (input.proxies > otherReplicas) {
      nextMultiRegionConfig[firstRegion] = { numReplicas: input.proxies - otherReplicas };
    } else {
      nextMultiRegionConfig[firstRegion] = { numReplicas: 1 };
      let remaining = Math.max(0, input.proxies - 1);
      for (const [regionName, placement] of otherRegions) {
        const current = placement?.numReplicas ?? 0;
        const allocated = Math.min(current, remaining);
        nextMultiRegionConfig[regionName] = allocated > 0 ? { numReplicas: allocated } : null;
        remaining -= allocated;
      }
    }
    const patch: EnvironmentConfig = {
      services: {
        [input.proxyServiceId]: {
          deploy: {
            multiRegionConfig: nextMultiRegionConfig,
          },
        },
      },
    };
    const done = yield* stageAndCommitDatabaseChange({
      environmentId: input.environmentId,
      serviceId: input.serviceId,
      resource: `Railway.${input.engine}`,
      step: input.step,
      commitMessage: input.commitMessage,
      extraServiceIds: [input.proxyServiceId],
      rollback: () =>
        discardStagedDatabaseChanges({
          engine: input.engine,
          projectId: "",
          environmentId: input.environmentId,
          serviceId: input.serviceId,
          extraServiceIds: [input.proxyServiceId],
          deleteCreatedResources: false,
        }),
      stage: mergeStagedChanges(input.environmentId, patch).pipe(Effect.asVoid),
      applied: input.applied,
      awaitWorkflow: input.awaitWorkflow,
      onForeignStaged: input.onForeignStaged,
    });
    if (!done) {
      yield* settleDatabaseCondition(input.applied, {
        times: 12,
        onTimeout: input.onTimeout,
      });
    }
  });

const readVolumeSizeMB = Query.fn((id: string) => ({
  sizeMB: Railway.volumeInstance({ id }).sizeMB,
}));

const allDatabaseVolumesAtLeast = (volumes: ReadonlyArray<CloudInstance>, desiredMB: number) =>
  Effect.forEach(volumes, (volume) => readVolumeSizeMB(volume.id), { concurrency: 4 }).pipe(
    Effect.map((rows) => rows.every(({ sizeMB }) => sizeMB >= desiredMB)),
  );

const waitForDatabaseVolumeSize = <PendingE>(input: {
  readonly volumes: ReadonlyArray<CloudInstance>;
  readonly desiredMB: number;
  readonly times: number;
  readonly onPending: (info: {
    readonly volumeId: string;
    readonly observedMB: number;
    readonly desiredMB: number;
  }) => PendingE;
}) =>
  Effect.forEach(
    input.volumes,
    (volume) =>
      readVolumeSizeMB(volume.id).pipe(
        Effect.repeat({
          until: ({ sizeMB }) => sizeMB >= input.desiredMB,
          times: input.times,
          schedule: Schedule.spaced("5 seconds"),
        }),
        Effect.filterOrFail(
          ({ sizeMB }) => sizeMB >= input.desiredMB,
          ({ sizeMB }) =>
            input.onPending({
              volumeId: volume.volumeId,
              observedMB: sizeMB,
              desiredMB: input.desiredMB,
            }),
        ),
        Effect.asVoid,
      ),
    { concurrency: 4 },
  );

/**
 * Refuses any shrink before writing, stages and commits volume growth for all
 * data-node volumes smaller than `desiredMB`, and waits until Railway reports
 * the grown sizes.
 */
export const syncDatabaseVolumeSize = <ShrinkE, AwaitE, AwaitR, ForeignE, PendingE>(input: {
  readonly engine: "Postgres" | "MySQL" | "Redis" | "Mongo";
  readonly environmentId: string;
  readonly serviceId: string;
  readonly volumes: ReadonlyArray<CloudInstance>;
  readonly desiredMB: number | undefined;
  readonly step: string;
  readonly commitMessage: string;
  readonly waitTimes?: number;
  readonly awaitWorkflow: (
    workflowId: string | null | undefined,
    step: string,
  ) => Effect.Effect<void, AwaitE, AwaitR>;
  readonly onShrink: (info: {
    readonly serviceId: string;
    readonly volumeId: string;
    readonly sizeMB: number;
    readonly desiredMB: number;
  }) => ShrinkE;
  readonly onForeignStaged: () => ForeignE;
  readonly onPending: (info: {
    readonly volumeId: string;
    readonly observedMB: number;
    readonly desiredMB: number;
  }) => PendingE;
}) =>
  Effect.gen(function* () {
    const { desiredMB } = input;
    if (desiredMB === undefined || input.volumes.length === 0) return false;
    yield* refuseDatabaseVolumeShrink({
      serviceId: input.serviceId,
      volumes: input.volumes,
      desiredMB,
      onShrink: input.onShrink,
    });
    const grow = input.volumes.filter((volume) => volume.sizeMB < desiredMB);
    if (grow.length === 0) return false;
    const volumeIds = grow.map((volume) => volume.volumeId);
    const patch: EnvironmentConfig = {
      volumes: Object.fromEntries(volumeIds.map((id) => [id, { sizeMB: desiredMB }])),
    };
    const done = yield* stageAndCommitDatabaseChange({
      environmentId: input.environmentId,
      serviceId: input.serviceId,
      resource: `Railway.${input.engine}`,
      step: input.step,
      commitMessage: input.commitMessage,
      extraVolumeIds: volumeIds,
      rollback: () =>
        discardStagedDatabaseChanges({
          engine: input.engine,
          projectId: "",
          environmentId: input.environmentId,
          serviceId: input.serviceId,
          extraVolumeIds: volumeIds,
          deleteCreatedResources: false,
        }),
      stage: mergeStagedChanges(input.environmentId, patch).pipe(Effect.asVoid),
      applied: allDatabaseVolumesAtLeast(grow, desiredMB),
      awaitWorkflow: input.awaitWorkflow,
      onForeignStaged: input.onForeignStaged,
    });
    if (!done) {
      yield* waitForDatabaseVolumeSize({
        volumes: grow,
        desiredMB,
        times: input.waitTimes ?? 24,
        onPending: input.onPending,
      });
    }
    return true;
  });

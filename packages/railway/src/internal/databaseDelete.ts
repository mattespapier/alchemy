import { Query } from "@distilled.cloud/core/query";
import { Railway, type EnvironmentConfig } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import {
  deleteProxy,
  deleteServiceInEnvironment,
  projectBuckets,
  projectGroups,
  waitUntilDeleted,
} from "../GraphQL.ts";
import { optionalRailwayName } from "../Metadata.ts";
import { retryDeleteOnShortRateLimit, withEnvironmentConfigLock } from "../transient.ts";
import {
  deleteRecoveryBucket,
  prepareRecoveryBucketDelete,
  recoveryBucketRef,
} from "./databaseRecovery.ts";
import {
  type CloudInstance,
  deleteListedProxy,
  deployFailed,
  deployReady,
  getDatabaseInstance,
  isJsonRecord,
  listProxies,
  listVolumeInstances,
  readOptionalEnvironmentConfig,
} from "./databaseService.ts";
import { deleteVolumeInEnvironment } from "./environmentVolume.ts";
import * as ownership from "./ownershipClaims.ts";
import { type CloudService, getById, serviceInstanceGone } from "./serviceQueries.ts";

export const readStagedChanges = Query.fn((environmentId: string) => {
  const patch = Railway.environmentStagedChanges({ environmentId });
  return { id: patch.id, status: patch.status, patch: patch.patch };
});

const readProjectDeletedAt = Query.fn((id: string) => ({
  deletedAt: Railway.project({ id }).deletedAt,
}));

const readEnvironmentDeletedAt = Query.fn((id: string, projectId: string) => ({
  deletedAt: Railway.environment({ id, projectId }).deletedAt,
}));

const projectMissing = (projectId: string) =>
  projectId.length === 0
    ? Effect.succeed(false)
    : readProjectDeletedAt(projectId).pipe(
        Effect.map((project) => project.deletedAt != null),
        Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
      );

const environmentMissing = (projectId: string, environmentId: string) =>
  environmentId.length === 0
    ? Effect.succeed(true)
    : projectId.length > 0
      ? readEnvironmentDeletedAt(environmentId, projectId).pipe(
          Effect.map((environment) => environment.deletedAt != null),
          Effect.catchTags({
            RailwayNotFound: () => Effect.succeed(true),
            RailwayForbidden: () => projectMissing(projectId),
          }),
        )
      : readOptionalEnvironmentConfig(environmentId).pipe(
          Effect.map((config) => config === undefined),
        );

const fallbackOnMissingEnvironment =
  <A, E>(projectId: string, environmentId: string, fallback: A) =>
  (error: E) =>
    environmentMissing(projectId, environmentId).pipe(
      Effect.flatMap((missing) => (missing ? Effect.succeed(fallback) : Effect.fail(error))),
    );

export const readOptionalStagedChanges = (projectId: string, environmentId: string) =>
  readStagedChanges(environmentId).pipe(
    Effect.catchTag(
      "RailwayForbidden",
      fallbackOnMissingEnvironment(projectId, environmentId, undefined),
    ),
  );

// Without `merge`, the input replaces the whole staged patch.
const replaceStagedChanges = Query.fn((environmentId: string, input: EnvironmentConfig) => ({
  id: Railway.environmentStageChanges({ environmentId, input }).id,
}));

export const hasStagedPatchContent = (patch: EnvironmentConfig | null | undefined): boolean =>
  Object.values(patch ?? {}).some((value) =>
    Array.isArray(value) ? value.length > 0 : isJsonRecord(value) && Object.keys(value).length > 0,
  );

export const stagesDatabaseConversion = (
  patch: EnvironmentConfig | null | undefined,
  rootId: string,
): boolean =>
  patch?.services?.[rootId]?.clusterRole === "root" ||
  Object.values(patch?.services ?? {}).some((service) => service?.parentServiceId === rootId);

export const splitStagedChanges = (
  patch: EnvironmentConfig | null | undefined,
  rootId: string,
  options: {
    readonly groupName?: string;
    readonly extraServiceIds?: ReadonlyArray<string>;
    readonly extraVolumeIds?: ReadonlyArray<string>;
    readonly extraGroupIds?: ReadonlyArray<string>;
    readonly ownsGroup?: (groupId: string) => boolean;
    readonly recoveryArchiveVars?: ReadonlyArray<string>;
    readonly bucketNamesById?: ReadonlyMap<string, string>;
  } = {},
) => {
  const services = patch?.services ?? {};
  const extraServices = new Set(options.extraServiceIds ?? []);
  const extraVolumes = new Set(options.extraVolumeIds ?? []);
  const extraGroups = new Set(options.extraGroupIds ?? []);
  const serviceIds = Object.keys(services).filter((id) => {
    if (id === rootId || services[id]?.parentServiceId === rootId || extraServices.has(id)) {
      return true;
    }
    const groupId = services[id]?.groupId;
    return typeof groupId === "string" && options.ownsGroup?.(groupId) === true;
  });
  const ours = serviceIds.map((id) => services[id]);
  const ourVolumes = new Set([
    ...ours.flatMap((service) => Object.keys(service?.volumeMounts ?? {})),
    ...extraVolumes,
  ]);
  const ourGroups = new Set([
    ...ours.flatMap((service) => (service?.groupId != null ? [service.groupId] : [])),
    ...extraGroups,
  ]);
  const volumeIds = Object.keys(patch?.volumes ?? {}).filter((id) => ourVolumes.has(id));
  const groupIds = Object.entries(patch?.groups ?? {})
    .filter(
      ([id, group]) =>
        ourGroups.has(id) ||
        (options.groupName !== undefined && group?.name === options.groupName) ||
        options.ownsGroup?.(id) === true,
    )
    .map(([id]) => id);
  const createdGroupIds = groupIds.filter((id) => {
    const entry = patch?.groups?.[id];
    return (
      entry?.isDeleted !== true &&
      (entry?.isCreated === true ||
        (options.groupName !== undefined && entry?.name === options.groupName) ||
        options.ownsGroup?.(id) === true)
    );
  });
  const archiveVars = options.recoveryArchiveVars ?? [];
  const referencedBucketNames = new Set<string>();
  if (archiveVars.length > 0) {
    for (const service of ours) {
      const variables = service?.variables;
      if (variables == null) continue;
      for (const varName of archiveVars) {
        const entry = variables[varName];
        if (entry == null) continue;
        const refName = recoveryBucketRef(entry.value ?? entry.defaultValue);
        if (refName !== undefined) referencedBucketNames.add(refName);
      }
    }
  }
  const bucketIds =
    referencedBucketNames.size > 0
      ? Object.entries(patch?.buckets ?? {})
          .filter(([id, bucket]) => {
            if (bucket?.isCreated !== true) return false;
            if (referencedBucketNames.has(id)) return true;
            const name = options.bucketNamesById?.get(id);
            return name !== undefined && referencedBucketNames.has(name);
          })
          .map(([id]) => id)
      : [];
  const without = <T>(
    rows: Readonly<Record<string, T>> | null | undefined,
    ids: ReadonlyArray<string>,
  ) => Object.fromEntries(Object.entries(rows ?? {}).filter(([id]) => !ids.includes(id)));
  const rest: EnvironmentConfig = {
    ...patch,
    services: without(services, serviceIds),
    volumes: without(patch?.volumes, volumeIds),
    groups: without(patch?.groups, groupIds),
    ...(bucketIds.length > 0 ? { buckets: without(patch?.buckets, bucketIds) } : {}),
  };
  return { serviceIds, volumeIds, groupIds, createdGroupIds, bucketIds, rest };
};

const rawDeleteGroupsPatch = retryDeleteOnShortRateLimit(
  Query.fn((environmentId: string, commitMessage: string, groupIds: ReadonlyArray<string>) =>
    Railway.environmentPatchCommit({
      environmentId,
      commitMessage,
      patch: {
        groups: Object.fromEntries(groupIds.map((groupId) => [groupId, { isDeleted: true }])),
      },
      skipDeploys: true,
    }),
  ),
);

const presentDatabaseGroupIds = (environmentId: string, groupIds: ReadonlyArray<string>) =>
  readOptionalEnvironmentConfig(environmentId).pipe(
    Effect.map((config) =>
      groupIds.filter((groupId) => {
        const entry = config?.groups?.[groupId];
        return entry != null && entry.isDeleted !== true;
      }),
    ),
  );

/**
 * Delete one or more live database groups in a single `environmentPatchCommit`,
 * returning immediately when none are live, and optionally waiting with
 * `waitUntilDeleted` (default `true`). Set `skipPresentCheck: true` when
 * rolling back staged-only `isCreated: true` groups confirmed in
 * `projectGroups` that do not yet appear in committed `environment.config`.
 */
export const deleteDatabaseGroups = <AwaitE = never, AwaitR = never>(input: {
  readonly projectId?: string;
  readonly environmentId: string;
  readonly groupIds: ReadonlyArray<string>;
  readonly commitMessage: string;
  readonly wait?: boolean;
  readonly skipPresentCheck?: boolean;
  readonly awaitWorkflow?: (
    workflowId: string | null | undefined,
    step: string,
  ) => Effect.Effect<void, AwaitE, AwaitR>;
}) =>
  Effect.gen(function* () {
    const uniqueIds = [...new Set(input.groupIds.filter((id) => id.length > 0))];
    if (input.environmentId.length === 0 || uniqueIds.length === 0) return;
    const targetIds =
      input.skipPresentCheck === true
        ? uniqueIds
        : yield* presentDatabaseGroupIds(input.environmentId, uniqueIds);
    if (targetIds.length === 0) return;
    const workflowId = yield* withEnvironmentConfigLock(
      input.environmentId,
      rawDeleteGroupsPatch(input.environmentId, input.commitMessage, targetIds),
    ).pipe(Effect.catchTag("RailwayNotFound", () => Effect.undefined));
    if (workflowId === undefined) return;
    if (input.awaitWorkflow !== undefined) {
      yield* input.awaitWorkflow(workflowId, input.commitMessage);
    }
    if (input.wait !== false) {
      const groupsGone =
        input.skipPresentCheck === true &&
        input.projectId !== undefined &&
        input.projectId.length > 0
          ? projectGroups(input.projectId, (group) => group.id).pipe(
              Effect.map((ids) => {
                const live = new Set(ids);
                return !targetIds.some((id) => live.has(id));
              }),
              Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
            )
          : presentDatabaseGroupIds(input.environmentId, targetIds).pipe(
              Effect.map((remaining) => remaining.length === 0),
            );
      yield* waitUntilDeleted("Group", targetIds.join(","), groupsGone, 10);
    }
  });

const deleteConfirmedStagedGroups = <AwaitE = never, AwaitR = never>(input: {
  readonly projectId: string;
  readonly environmentId: string;
  readonly groupIds: ReadonlyArray<string>;
  readonly commitMessage: string;
  readonly wait?: boolean;
  readonly awaitWorkflow?: (
    workflowId: string | null | undefined,
    step: string,
  ) => Effect.Effect<void, AwaitE, AwaitR>;
}) =>
  Effect.gen(function* () {
    if (
      input.groupIds.length === 0 ||
      input.environmentId.length === 0 ||
      input.projectId.length === 0
    ) {
      return;
    }
    const existingGroups = yield* projectGroups(input.projectId, (group) => group.id).pipe(
      Effect.map((ids) => new Set(ids)),
      Effect.catchTag("RailwayNotFound", () => Effect.succeed(new Set<string>())),
    );
    const presentGroups = input.groupIds.filter((groupId) => existingGroups.has(groupId));
    if (presentGroups.length === 0) return;
    yield* deleteDatabaseGroups({
      projectId: input.projectId,
      environmentId: input.environmentId,
      groupIds: presentGroups,
      commitMessage: input.commitMessage,
      wait: input.wait,
      skipPresentCheck: true,
      awaitWorkflow: input.awaitWorkflow,
    });
  });

export const readStagedBucketNames = Effect.fn(function* (
  projectId: string | undefined,
  patch: EnvironmentConfig | null | undefined,
  recoveryArchiveVars: ReadonlyArray<string> | undefined,
) {
  if (
    (recoveryArchiveVars?.length ?? 0) === 0 ||
    !Object.values(patch?.buckets ?? {}).some((bucket) => bucket?.isCreated === true) ||
    projectId === undefined ||
    projectId.length === 0
  ) {
    return undefined;
  }
  const buckets = yield* projectBuckets(projectId, (bucket) => ({
    id: bucket.id,
    name: bucket.name,
  })).pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed([])));
  return new Map(buckets.map((bucket) => [bucket.id, bucket.name] as const));
});

/**
 * Strip this database's staged services, volumes, groups, and optional PITR
 * buckets out of `environmentStagedChanges` and delete any newly created
 * staged resources when `deleteCreatedResources` is not `false`.
 */
export const discardStagedDatabaseChanges = <AwaitE = never, AwaitR = never>(input: {
  readonly engine: "Postgres" | "MySQL" | "Redis" | "Mongo";
  readonly projectId: string;
  readonly environmentId: string;
  readonly serviceId: string;
  readonly groupName?: string;
  readonly extraServiceIds?: ReadonlyArray<string>;
  readonly extraVolumeIds?: ReadonlyArray<string>;
  readonly extraGroupIds?: ReadonlyArray<string>;
  readonly ownsGroup?: (groupId: string) => boolean;
  readonly recoveryArchiveVars?: ReadonlyArray<string>;
  readonly volumesBefore?: ReadonlySet<string>;
  readonly preserveVolumeIds?: ReadonlySet<string>;
  readonly preserveGroupIds?: ReadonlySet<string>;
  readonly deleteCreatedResources?: boolean;
  readonly initialStaged?: {
    readonly status: string;
    readonly patch?: EnvironmentConfig | null;
  };
  readonly awaitWorkflow?: (
    workflowId: string | null | undefined,
    step: string,
  ) => Effect.Effect<void, AwaitE, AwaitR>;
  readonly waitGroupGone?: boolean;
}) =>
  Effect.gen(function* () {
    if (input.initialStaged !== undefined) {
      if (input.initialStaged.status === "APPLYING") return "applying" as const;
      if (
        input.initialStaged.status !== "STAGED" ||
        !hasStagedPatchContent(input.initialStaged.patch)
      ) {
        return "empty" as const;
      }
    }
    const split = yield* withEnvironmentConfigLock(
      input.environmentId,
      Effect.gen(function* () {
        const staged = yield* readStagedChanges(input.environmentId);
        if (staged.status === "APPLYING") return "applying" as const;
        if (staged.status !== "STAGED" || !hasStagedPatchContent(staged.patch)) {
          return "empty" as const;
        }
        const bucketNamesById = yield* readStagedBucketNames(
          input.projectId,
          staged.patch,
          input.recoveryArchiveVars,
        );
        const parts = splitStagedChanges(staged.patch, input.serviceId, {
          groupName: input.groupName,
          extraServiceIds: input.extraServiceIds,
          extraVolumeIds: input.extraVolumeIds,
          extraGroupIds: input.extraGroupIds,
          ownsGroup: input.ownsGroup,
          recoveryArchiveVars: input.recoveryArchiveVars,
          bucketNamesById,
        });
        if (
          parts.serviceIds.length === 0 &&
          parts.volumeIds.length === 0 &&
          parts.groupIds.length === 0 &&
          parts.bucketIds.length === 0
        ) {
          return "empty" as const;
        }
        yield* replaceStagedChanges(input.environmentId, parts.rest);
        return { patch: staged.patch, parts, bucketNamesById };
      }),
    ).pipe(
      Effect.catchTags({
        RailwayNotFound: () => Effect.succeed("empty" as const),
        RailwayForbidden: fallbackOnMissingEnvironment(
          input.projectId,
          input.environmentId,
          "empty" as const,
        ),
      }),
    );
    if (typeof split === "string") return split;
    if (input.deleteCreatedResources === false) return { discarded: split.parts };
    const { patch, parts, bucketNamesById } = split;
    const stagedVolumeIds = parts.volumeIds.filter((volumeId) => {
      if (input.preserveVolumeIds?.has(volumeId)) return false;
      const entry = patch?.volumes?.[volumeId];
      return (
        entry?.isCreated === true ||
        (input.volumesBefore !== undefined && !input.volumesBefore.has(volumeId))
      );
    });
    yield* Effect.forEach(
      stagedVolumeIds,
      (volumeId) =>
        deleteVolumeInEnvironment({
          volumeId,
          volumeInstanceId: "",
          environmentId: input.environmentId,
          projectId: input.projectId,
          label: `staged ${input.engine} volume ${volumeId}`,
        }),
      { concurrency: 4 },
    );
    const removableGroupIds = parts.groupIds.filter((groupId) => {
      if (input.preserveGroupIds?.has(groupId)) return false;
      const entry = patch?.groups?.[groupId];
      if (entry?.isDeleted === true) return false;
      return entry?.isCreated === true || input.preserveGroupIds !== undefined;
    });
    yield* deleteConfirmedStagedGroups({
      projectId: input.projectId,
      environmentId: input.environmentId,
      groupIds: removableGroupIds,
      commitMessage: `Alchemy: delete staged ${input.engine} group`,
      wait: input.waitGroupGone === true,
      awaitWorkflow: input.awaitWorkflow,
    });
    const confirmedBucketIds =
      parts.bucketIds.length > 0 && input.projectId.length > 0
        ? parts.bucketIds.filter((bucketId) =>
            bucketNamesById !== undefined ? bucketNamesById.has(bucketId) : true,
          )
        : parts.bucketIds;
    const knownBuckets =
      bucketNamesById !== undefined
        ? [...bucketNamesById.entries()].map(([id, name]) => ({ id, name }))
        : undefined;
    yield* Effect.forEach(confirmedBucketIds, (bucketId) =>
      deleteRecoveryBucket({
        projectId: input.projectId,
        environmentId: input.environmentId,
        bucketId,
        commitMessage: `Alchemy: delete staged ${input.engine} point-in-time recovery bucket`,
        force: false,
        skipPresentCheck: true,
        knownBuckets,
      }),
    );
    return { discarded: parts };
  });

const deploymentCancel = Query.fn((id: string) => Railway.deploymentCancel({ id }));

/**
 * Cancels an in-flight deployment on `serviceId` before teardown: an active
 * deployment holds Railway's per-environment operation lock and can stall
 * TCP proxy or service deletion indefinitely.
 */
const cancelActiveDatabaseDeployment = (environmentId: string, serviceId: string) =>
  Effect.gen(function* () {
    if (environmentId.length === 0 || serviceId.length === 0) return;
    const latest = (yield* getDatabaseInstance(environmentId, serviceId))?.latestDeployment;
    if (
      latest?.id != null &&
      latest.id.length > 0 &&
      !deployReady(latest.status ?? undefined) &&
      !deployFailed(latest.status ?? undefined)
    ) {
      yield* deploymentCancel(latest.id).pipe(
        Effect.catchTag("RailwayNotFound", () => Effect.void),
      );
    }
  });

interface DatabaseMemberService {
  readonly id: string;
  readonly name: string;
}

interface DatabaseMemberVolume {
  readonly volumeId: string;
  readonly volumeInstanceId?: string;
  readonly label: string;
}

interface InspectedDatabaseDelete<ExtraGroupE = never, ExtraGroupR = never> {
  readonly memberIds: ReadonlyArray<string>;
  readonly mountedVolumeIds: ReadonlyArray<string>;
  readonly groupIds: ReadonlyArray<string>;
  readonly recoveryBucketId?: string | undefined;
  readonly resolveExtraGroupIds?: Effect.Effect<ReadonlyArray<string>, ExtraGroupE, ExtraGroupR>;
}

interface DiscardedStagedDelete {
  readonly memberIds?: ReadonlyArray<string>;
  readonly mountedVolumeIds?: ReadonlyArray<string>;
  readonly detachedVolumeIds?: ReadonlyArray<string>;
  readonly groupIds?: ReadonlyArray<string>;
  readonly bucketIds?: ReadonlyArray<string>;
  readonly serviceIds?: never;
  readonly volumeIds?: never;
}

const resolveClusterMembers = Effect.fn(function* (input: {
  readonly projectId: string;
  readonly environmentId: string;
  readonly memberIds: ReadonlyArray<string>;
  readonly mountedVolumeIds?: ReadonlyArray<string>;
  readonly detachedVolumeIds?: ReadonlyArray<string>;
  readonly excludeVolumeId?: string;
  readonly preloaded?: {
    readonly members?: ReadonlyArray<CloudService | undefined>;
    readonly volumes?: ReadonlyArray<CloudInstance>;
  };
}) {
  const { projectId, environmentId, memberIds, excludeVolumeId } = input;
  const isCandidateVolume = (candidate: string) =>
    candidate.length > 0 && candidate !== excludeVolumeId;
  const knownMountedVolumeIds = [...new Set(input.mountedVolumeIds ?? [])].filter(
    isCandidateVolume,
  );
  const members =
    input.preloaded?.members ??
    (memberIds.length > 0
      ? yield* Effect.forEach(memberIds, getById, { concurrency: 4 })
      : ([] as ReadonlyArray<CloudService | undefined>));
  const foundMembers = members.filter((member): member is CloudService => member !== undefined);
  const allVolumes =
    input.preloaded?.volumes ??
    (projectId.length > 0 && (memberIds.length > 0 || knownMountedVolumeIds.length > 0)
      ? yield* listVolumeInstances(environmentId, projectId)
      : []);
  const attachedVolumes = allVolumes.filter(
    (row) =>
      isCandidateVolume(row.volumeId) &&
      ((row.serviceId != null && memberIds.includes(row.serviceId)) ||
        knownMountedVolumeIds.includes(row.volumeId)),
  );
  const attachedIds = new Set(attachedVolumes.map((row) => row.volumeId));
  const detachedVolumeIds = [
    ...new Set([...knownMountedVolumeIds, ...(input.detachedVolumeIds ?? [])]),
  ].filter((candidate) => isCandidateVolume(candidate) && !attachedIds.has(candidate));
  return { members, foundMembers, attachedVolumes, detachedVolumeIds };
});

const toMemberTargets = (
  environmentId: string,
  members: ReadonlyArray<CloudService | undefined>,
  attachedVolumes: ReadonlyArray<CloudInstance>,
  detachedVolumeIds: ReadonlyArray<string>,
): ReadonlyArray<ownership.OwnedTarget> => [
  ...members.flatMap((member) =>
    member === undefined
      ? []
      : [{ kind: "service" as const, environmentId, name: member.name, id: member.id }],
  ),
  ...attachedVolumes.map((row) => ({
    kind: "volume" as const,
    environmentId,
    name: row.volume.name,
    id: row.volumeId,
  })),
  ...detachedVolumeIds.map((volumeId) => ({
    kind: "volume" as const,
    environmentId,
    name: "",
    id: volumeId,
  })),
];

/**
 * Resolves live HA/pooler member services and their attached (plus any known
 * detached) volumes in `environmentId` into ownership targets for
 * {@link ownership.claimCluster}, {@link ownership.beforeDeleteCluster}, and
 * {@link ownership.releaseCluster}.
 */
export const clusterMemberTargets = Effect.fn(function* (
  environmentId: string,
  projectId: string,
  memberIds: ReadonlyArray<string>,
  extraVolumeIds?: ReadonlyArray<string>,
  preloaded?: {
    readonly members?: ReadonlyArray<CloudService | undefined>;
    readonly volumes?: ReadonlyArray<CloudInstance>;
  },
) {
  const extra = (extraVolumeIds ?? []).filter((id) => id.length > 0);
  if (memberIds.length === 0 && extra.length === 0) {
    return [] as ReadonlyArray<ownership.OwnedTarget>;
  }
  const { members, attachedVolumes, detachedVolumeIds } = yield* resolveClusterMembers({
    projectId,
    environmentId,
    memberIds,
    mountedVolumeIds: extra,
    preloaded,
  });
  return toMemberTargets(environmentId, members, attachedVolumes, detachedVolumeIds);
});
const resolveDatabaseDeleteBatch = (input: {
  readonly projectId: string;
  readonly environmentId: string;
  readonly rootVolumeId: string;
  readonly memberIds: ReadonlyArray<string>;
  readonly mountedVolumeIds: ReadonlyArray<string>;
  readonly detachedVolumeIds: ReadonlyArray<string>;
  readonly memberVolumeLabel: (volumeId: string, row: CloudInstance | undefined) => string;
}) =>
  Effect.gen(function* () {
    const { members, foundMembers, attachedVolumes, detachedVolumeIds } =
      yield* resolveClusterMembers({
        projectId: input.projectId,
        environmentId: input.environmentId,
        memberIds: input.memberIds,
        mountedVolumeIds: input.mountedVolumeIds,
        detachedVolumeIds: input.detachedVolumeIds,
        excludeVolumeId: input.rootVolumeId,
      });
    const targets = toMemberTargets(
      input.environmentId,
      members,
      attachedVolumes,
      detachedVolumeIds,
    );
    const volumes: DatabaseMemberVolume[] = [
      ...attachedVolumes.map((row) => ({
        volumeId: row.volumeId,
        volumeInstanceId: row.id,
        label: input.memberVolumeLabel(row.volumeId, row),
      })),
      ...detachedVolumeIds.map((volumeId) => ({
        volumeId,
        label: input.memberVolumeLabel(volumeId, undefined),
      })),
    ];
    return { foundMembers, volumes, targets };
  });

/**
 * Shared provider `delete` lifecycle across Postgres, MySQL, Redis, and Mongo:
 * checks root ownership, inspects cluster & PITR, checks `beforeDeleteCluster`
 * and `prepareRecoveryBucketDelete` before any mutation, cancels any active
 * deployment, discards staged changes (re-checking only newly discovered
 * staged-only IDs), tears down resources in order (members -> root -> PITR
 * buckets -> TCP proxies -> member volumes -> root volume -> groups), and
 * releases ownership last.
 */
export const deleteDatabaseLifecycle = <
  InspectE,
  InspectR,
  DiscardE = never,
  DiscardR = never,
  ExtraGroupE = never,
  ExtraGroupR = never,
  AwaitE = never,
  AwaitR = never,
>(input: {
  readonly id: string;
  readonly fqn: string;
  readonly force?: boolean | undefined;
  readonly resourceType: "Postgres" | "MySQL" | "Redis" | "Mongo";
  readonly resourceName: string;
  readonly projectId: string;
  readonly environmentId: string;
  readonly serviceId: string;
  readonly frontServiceId?: string | undefined;
  readonly tcpProxyId: string | undefined;
  readonly rootVolume: {
    readonly volumeId: string;
    readonly volumeInstanceId: string;
    readonly name?: string | undefined;
  };
  readonly recordedMemberIds: ReadonlyArray<string>;
  readonly recordedVolumeIds: ReadonlyArray<string>;
  readonly recordedGroupId: string | undefined;
  readonly recordedRecoveryBucketId?: string | undefined;
  readonly recoveryArchiveVars?: ReadonlyArray<string>;
  readonly memberVolumeLabel: (volumeId: string, row: CloudInstance | undefined) => string;
  readonly inspectCluster: (
    clusterGroupName: string | undefined,
  ) => Effect.Effect<InspectedDatabaseDelete<ExtraGroupE, ExtraGroupR>, InspectE, InspectR>;
  readonly discardStaged?: (
    clusterGroupName: string | undefined,
  ) => Effect.Effect<DiscardedStagedDelete | undefined, DiscardE, DiscardR>;
  readonly awaitGroupWorkflow?: (
    workflowId: string | null | undefined,
    step: string,
  ) => Effect.Effect<void, AwaitE, AwaitR>;
}) =>
  Effect.gen(function* () {
    const { projectId, environmentId, serviceId, rootVolume, fqn, force } = input;
    const owned: ownership.OwnedTarget = {
      kind: "service",
      environmentId,
      name: input.resourceName,
      id: serviceId,
      creator: { fqn },
    };
    const alongside: ReadonlyArray<ownership.OwnedTarget> =
      rootVolume.volumeId.length > 0 || rootVolume.name !== undefined
        ? [
            {
              kind: "volume",
              environmentId,
              name: rootVolume.name ?? "",
              id: rootVolume.volumeId,
            },
          ]
        : [];
    yield* ownership.beforeDelete(owned, {
      force,
      alongside,
      isGone: serviceInstanceGone(environmentId, serviceId),
    });

    const canInspect = environmentId.length > 0 && serviceId.length > 0;
    const clusterGroupName = canInspect ? yield* optionalRailwayName(`${input.id}-ha`) : undefined;
    const memberServices: DatabaseMemberService[] = [];
    let memberVolumes: DatabaseMemberVolume[] = input.recordedVolumeIds
      .filter((volumeId) => volumeId.length > 0 && volumeId !== rootVolume.volumeId)
      .map((volumeId) => ({
        volumeId,
        label: input.memberVolumeLabel(volumeId, undefined),
      }));
    let clusterTargets: ownership.OwnedTarget[] = memberVolumes.map((volume) => ({
      kind: "volume" as const,
      environmentId,
      name: "",
      id: volume.volumeId,
    }));
    const groupIds: string[] = input.recordedGroupId !== undefined ? [input.recordedGroupId] : [];
    const stagedGroupIds: string[] = [];
    const stagedBucketIds: string[] = [];
    let recoveryBucketId = input.recordedRecoveryBucketId;
    let resolveExtraGroupIds:
      | Effect.Effect<ReadonlyArray<string>, ExtraGroupE, ExtraGroupR>
      | undefined;

    const checkedMemberIds = new Set<string>();
    const checkedVolumeIds = new Set<string>(memberVolumes.map((volume) => volume.volumeId));
    const checkedGroupIds = new Set<string>(groupIds);

    if (canInspect) {
      const inspected = yield* input.inspectCluster(clusterGroupName);
      if (inspected.recoveryBucketId !== undefined) {
        recoveryBucketId = inspected.recoveryBucketId;
      }
      resolveExtraGroupIds = inspected.resolveExtraGroupIds;
      const memberIds = [
        ...new Set([
          ...inspected.memberIds,
          ...input.recordedMemberIds,
          ...(input.frontServiceId !== undefined &&
          input.frontServiceId.length > 0 &&
          input.frontServiceId !== serviceId
            ? [input.frontServiceId]
            : []),
        ]),
      ].filter((candidate) => candidate.length > 0 && candidate !== serviceId);
      const resolved = yield* resolveDatabaseDeleteBatch({
        projectId,
        environmentId,
        rootVolumeId: rootVolume.volumeId,
        memberIds,
        mountedVolumeIds: [...inspected.mountedVolumeIds, ...input.recordedVolumeIds],
        detachedVolumeIds: [],
        memberVolumeLabel: input.memberVolumeLabel,
      });
      memberServices.push(...resolved.foundMembers);
      memberVolumes = [...resolved.volumes];
      clusterTargets = [...resolved.targets];
      checkedMemberIds.clear();
      checkedVolumeIds.clear();
      for (const memberId of memberIds) checkedMemberIds.add(memberId);
      for (const volume of resolved.volumes) checkedVolumeIds.add(volume.volumeId);
      for (const groupId of inspected.groupIds) {
        if (groupId.length > 0 && !checkedGroupIds.has(groupId)) {
          checkedGroupIds.add(groupId);
          groupIds.push(groupId);
        }
      }
    }

    if (environmentId.length > 0 && (clusterTargets.length > 0 || groupIds.length > 0)) {
      yield* ownership.beforeDeleteCluster(
        { environmentId, fqn },
        { members: clusterTargets, groupIds },
        { force },
      );
    }

    const preparedRecoveryBucket =
      recoveryBucketId !== undefined && recoveryBucketId.length > 0 && environmentId.length > 0
        ? yield* prepareRecoveryBucketDelete({
            projectId,
            environmentId,
            bucketId: recoveryBucketId,
            force,
          })
        : undefined;

    if (canInspect) {
      yield* cancelActiveDatabaseDeployment(environmentId, serviceId);

      const staged =
        input.discardStaged !== undefined
          ? yield* input.discardStaged(clusterGroupName)
          : yield* discardStagedDatabaseChanges({
              engine: input.resourceType,
              projectId,
              environmentId,
              serviceId,
              groupName: clusterGroupName,
              extraServiceIds: [...checkedMemberIds],
              extraVolumeIds: [
                ...new Set([rootVolume.volumeId, ...checkedVolumeIds].filter(Boolean)),
              ],
              extraGroupIds: [...checkedGroupIds],
              recoveryArchiveVars: input.recoveryArchiveVars,
              deleteCreatedResources: false,
            }).pipe(
              Effect.map((result): DiscardedStagedDelete | undefined =>
                typeof result !== "object"
                  ? undefined
                  : {
                      memberIds: result.discarded.serviceIds,
                      detachedVolumeIds: result.discarded.volumeIds,
                      groupIds: result.discarded.createdGroupIds,
                      bucketIds: result.discarded.bucketIds,
                    },
              ),
            );
      if (staged !== undefined) {
        const newMemberIds = [...new Set(staged.memberIds ?? [])].filter(
          (candidate) =>
            candidate.length > 0 && candidate !== serviceId && !checkedMemberIds.has(candidate),
        );
        const newMountedVolumeIds = [...new Set(staged.mountedVolumeIds ?? [])].filter(
          (candidate) =>
            candidate.length > 0 &&
            candidate !== rootVolume.volumeId &&
            !checkedVolumeIds.has(candidate),
        );
        const newDetachedVolumeIds = [...new Set(staged.detachedVolumeIds ?? [])].filter(
          (candidate) =>
            candidate.length > 0 &&
            candidate !== rootVolume.volumeId &&
            !checkedVolumeIds.has(candidate),
        );
        const newGroupIds = [...new Set(staged.groupIds ?? [])].filter(
          (candidate) => candidate.length > 0 && !checkedGroupIds.has(candidate),
        );
        if (
          newMemberIds.length > 0 ||
          newMountedVolumeIds.length > 0 ||
          newDetachedVolumeIds.length > 0 ||
          newGroupIds.length > 0
        ) {
          const resolvedExtra =
            newMemberIds.length > 0 ||
            newMountedVolumeIds.length > 0 ||
            newDetachedVolumeIds.length > 0
              ? yield* resolveDatabaseDeleteBatch({
                  projectId,
                  environmentId,
                  rootVolumeId: rootVolume.volumeId,
                  memberIds: newMemberIds,
                  mountedVolumeIds: newMountedVolumeIds,
                  detachedVolumeIds: newDetachedVolumeIds,
                  memberVolumeLabel: input.memberVolumeLabel,
                })
              : { foundMembers: [], volumes: [], targets: [] };
          const extraVolumes = resolvedExtra.volumes.filter(
            (volume) => !checkedVolumeIds.has(volume.volumeId),
          );
          const extraTargets = resolvedExtra.targets.filter(
            (target) =>
              target.kind !== "volume" ||
              target.id === undefined ||
              !checkedVolumeIds.has(target.id),
          );
          if (environmentId.length > 0 && (extraTargets.length > 0 || newGroupIds.length > 0)) {
            yield* ownership.beforeDeleteCluster(
              { environmentId, fqn },
              { members: extraTargets, groupIds: newGroupIds },
              { force },
            );
          }
          memberServices.push(...resolvedExtra.foundMembers);
          memberVolumes.push(...extraVolumes);
          clusterTargets.push(...extraTargets);
          for (const memberId of newMemberIds) checkedMemberIds.add(memberId);
          for (const volume of extraVolumes) checkedVolumeIds.add(volume.volumeId);
          for (const groupId of newGroupIds) {
            checkedGroupIds.add(groupId);
            stagedGroupIds.push(groupId);
          }
        }
        for (const bucketId of staged.bucketIds ?? []) {
          if (bucketId.length > 0) stagedBucketIds.push(bucketId);
        }
      }
    }

    const groupCommitMessage = `Alchemy: delete the ${input.resourceType} HA group`;
    const recoveryBucketCommitMessage = `Alchemy: delete the ${input.resourceType} point-in-time recovery bucket`;

    // 1. HA member services
    yield* Effect.forEach(
      memberServices,
      (member) =>
        deleteServiceInEnvironment({
          serviceId: member.id,
          environmentId,
          projectId,
          resourceType: input.resourceType,
          resourceName: member.name,
        }),
      { concurrency: 4 },
    );
    // 2. Root service (its teardown cascades onto the TCP proxies)
    if (serviceId.length > 0) {
      yield* deleteServiceInEnvironment({
        serviceId,
        environmentId,
        projectId,
        resourceType: input.resourceType,
        resourceName: input.resourceName,
      });
    }
    // 3. Point-in-time recovery archive bucket(s) (Postgres & MySQL)
    if (recoveryBucketId !== undefined && recoveryBucketId.length > 0 && environmentId.length > 0) {
      yield* deleteRecoveryBucket({
        projectId,
        environmentId,
        bucketId: recoveryBucketId,
        commitMessage: recoveryBucketCommitMessage,
        force: Boolean(force),
        prepared: preparedRecoveryBucket,
      });
    }
    const extraStagedBucketIds = [
      ...new Set(stagedBucketIds.filter((id) => id.length > 0 && id !== recoveryBucketId)),
    ];
    if (extraStagedBucketIds.length > 0 && environmentId.length > 0) {
      const liveBuckets =
        projectId.length > 0
          ? yield* projectBuckets(projectId, (bucket) => ({
              id: bucket.id,
              name: bucket.name,
            })).pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed([])))
          : undefined;
      const confirmedBucketIds =
        liveBuckets !== undefined
          ? extraStagedBucketIds.filter((id) => liveBuckets.some((bucket) => bucket.id === id))
          : extraStagedBucketIds;
      yield* Effect.forEach(confirmedBucketIds, (bucketId) =>
        deleteRecoveryBucket({
          projectId,
          environmentId,
          bucketId,
          commitMessage: recoveryBucketCommitMessage,
          force: Boolean(force),
          skipPresentCheck: true,
          knownBuckets: liveBuckets,
        }),
      );
    }
    // 4. TCP proxies: wait for cascade, then force-delete any survivor
    const proxyServiceIds = [
      ...new Set([serviceId, input.frontServiceId].filter((x): x is string => Boolean(x))),
    ];
    if (environmentId.length > 0 && proxyServiceIds.length > 0) {
      for (const proxyServiceId of proxyServiceIds) {
        const leftover = yield* listProxies(environmentId, proxyServiceId).pipe(
          Effect.repeat({
            schedule: Schedule.spaced("3 seconds"),
            until: (rows) => rows.length === 0,
            times: 10,
          }),
        );
        if (leftover.length > 0) {
          yield* Effect.forEach(
            leftover,
            (proxy) => deleteListedProxy(environmentId, proxyServiceId, proxy.id),
            { concurrency: 4 },
          );
          yield* waitUntilDeleted(
            "TcpProxy",
            proxyServiceId,
            listProxies(environmentId, proxyServiceId).pipe(
              Effect.map((proxies) => proxies.length === 0),
            ),
          );
        }
      }
    } else if (input.tcpProxyId !== undefined && input.tcpProxyId.length > 0) {
      yield* deleteProxy(input.tcpProxyId);
    }
    // 5. Member volumes
    yield* Effect.forEach(
      memberVolumes,
      (volume) =>
        deleteVolumeInEnvironment({
          volumeId: volume.volumeId,
          volumeInstanceId: volume.volumeInstanceId ?? "",
          environmentId,
          projectId,
          label: volume.label,
        }),
      { concurrency: 4 },
    );
    // 6. Root volume
    yield* deleteVolumeInEnvironment({
      volumeId: rootVolume.volumeId,
      volumeInstanceId: rootVolume.volumeInstanceId,
      environmentId,
      projectId,
      label: `volume of ${input.resourceName}`,
    });
    // 7. HA / named / point-in-time recovery groups + uniform waitUntilDeleted
    const extraGroupIds = resolveExtraGroupIds !== undefined ? yield* resolveExtraGroupIds : [];
    const newExtraGroupIds = extraGroupIds.filter(
      (id) => !groupIds.includes(id) && !stagedGroupIds.includes(id),
    );
    if (newExtraGroupIds.length > 0 && environmentId.length > 0) {
      yield* ownership.beforeDeleteCluster(
        { environmentId, fqn },
        { members: [], groupIds: newExtraGroupIds },
        { force },
      );
    }
    const allGroupIds = [...new Set([...groupIds, ...extraGroupIds])];
    if (allGroupIds.length > 0 && environmentId.length > 0) {
      yield* deleteDatabaseGroups({
        environmentId,
        groupIds: allGroupIds,
        commitMessage: groupCommitMessage,
        awaitWorkflow: input.awaitGroupWorkflow,
      });
    }
    const stagedOnlyGroupIds = [
      ...new Set(stagedGroupIds.filter((id) => id.length > 0 && !allGroupIds.includes(id))),
    ];
    yield* deleteConfirmedStagedGroups({
      projectId,
      environmentId,
      groupIds: stagedOnlyGroupIds,
      commitMessage: groupCommitMessage,
      awaitWorkflow: input.awaitGroupWorkflow,
    });
    // 8. Ownership release last
    const allReleasedGroupIds = [...new Set([...allGroupIds, ...stagedOnlyGroupIds])];
    yield* ownership.afterDelete(owned, {
      alongside,
      ...(clusterTargets.length > 0 || allReleasedGroupIds.length > 0
        ? { cluster: { fqn, members: clusterTargets, groupIds: allReleasedGroupIds } }
        : {}),
      force,
    });
  });

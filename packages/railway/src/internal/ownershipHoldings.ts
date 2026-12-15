import { Query } from "@distilled.cloud/core/query";
import {
  Railway,
  type Bucket,
  type Group,
  type Sandbox,
  type ServiceInstance,
  type VolumeInstance,
} from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import {
  BATCH_PAGE,
  environmentServiceInstances,
  environmentsPlan,
  environmentVolumes,
  forEachEnvironment,
  inOrder,
  projectBuckets,
  projectGroups,
  readEnvironmentConfig,
  readsAgainSeparately,
  sandboxCheckpoints,
  serviceInstancesIn,
  volumeInstancesIn,
  wholeConnection,
} from "../GraphQL.ts";
import { EnvironmentInUse, type OwnershipPartials } from "../Ownership.ts";
import type { RawClaimEnvironment } from "./clientState.ts";
import { parseEnvironmentConfig } from "./environmentPatch.ts";
import {
  alchemyClaims,
  observeOwners,
  ownPartial,
  readProjectEnvironmentsForClaims,
} from "./ownership.ts";
import {
  ALCHEMY_PARTIAL_PREFIX,
  boundClaim,
  idAddress,
  serviceAddresses,
} from "./ownershipTypes.ts";

const serviceWithIdRow = (instance: Query<ServiceInstance>) => ({
  name: instance.serviceName,
  deletedAt: instance.deletedAt,
  id: instance.serviceId,
});

const volumeWithIdRow = (instance: Query<VolumeInstance>) => ({
  name: instance.volume.name,
  deletedAt: instance.deletedAt,
  state: instance.state,
  id: instance.volume.id,
});

const isLiveVolume = (volume: {
  readonly deletedAt: string | null | undefined;
  readonly state: string | null | undefined;
}) => volume.deletedAt == null && volume.state !== "DELETED" && volume.state !== "DELETING";

const readEnvironmentResourcesPage = Query.fn((environmentId: string, projectId: string) => {
  const environment = Railway.environment({ id: environmentId, projectId });
  return {
    deletedAt: environment.deletedAt,
    services: environment.serviceInstances({ first: BATCH_PAGE }).pipe(Query.map(serviceWithIdRow)),
    volumes: environment.volumeInstances({ first: BATCH_PAGE }).pipe(Query.map(volumeWithIdRow)),
  };
});

const liveEnvironmentAddresses = Effect.fn(function* (
  projectId: string,
  environmentId: string,
  need: { readonly services: boolean; readonly volumes: boolean },
) {
  if (!need.services && !need.volumes) return [] as string[];
  const separateServices = () =>
    environmentServiceInstances(environmentId, projectId, serviceWithIdRow);
  const separateVolumes = () => environmentVolumes(environmentId, projectId, volumeWithIdRow);
  const { services, volumes } =
    need.services && need.volumes
      ? yield* readEnvironmentResourcesPage(environmentId, projectId).pipe(
          Effect.flatMap((page) =>
            page.deletedAt !== null
              ? Effect.succeed({ services: [], volumes: [] })
              : Effect.all({
                  services: wholeConnection(page.services, separateServices()),
                  volumes: wholeConnection(page.volumes, separateVolumes()),
                }),
          ),
          Effect.catchIf(readsAgainSeparately, () =>
            Effect.all({ services: separateServices(), volumes: separateVolumes() }),
          ),
        )
      : {
          services: need.services ? yield* separateServices() : [],
          volumes: need.volumes ? yield* separateVolumes() : [],
        };
  const addresses: string[] = [];
  for (const service of services) {
    if (service.deletedAt == null) {
      addresses.push(...serviceAddresses(service.name), idAddress("service", service.id));
    }
  }
  for (const volume of volumes) {
    if (isLiveVolume(volume)) {
      addresses.push(`volume.${volume.name}`, idAddress("volume", volume.id));
    }
  }
  return addresses;
});

const projectBucketRow = (bucket: Query<Bucket>) => ({
  id: bucket.id,
  name: bucket.name,
  deletedAt: bucket.deletedAt,
});

const projectGroupRow = (group: Query<Group>) => ({
  id: group.id,
  name: group.name,
});

const readProjectBucketsAndGroupsPage = Query.fn((projectId: string) => {
  const project = Railway.project({ id: projectId });
  return {
    deletedAt: project.deletedAt,
    buckets: project.buckets({ first: BATCH_PAGE }).pipe(Query.map(projectBucketRow)),
    groups: project.groups({ first: BATCH_PAGE }).pipe(Query.map(projectGroupRow)),
  };
});

const readProjectBucketsAndGroups = Effect.fn(function* (projectId: string) {
  const separateBuckets = () => projectBuckets(projectId, projectBucketRow);
  const separateGroups = () => projectGroups(projectId, projectGroupRow);
  return yield* readProjectBucketsAndGroupsPage(projectId).pipe(
    Effect.flatMap((page) =>
      page.deletedAt !== null
        ? Effect.succeed({ buckets: [], groups: [] })
        : Effect.all({
            buckets: wholeConnection(page.buckets, separateBuckets()),
            groups: wholeConnection(page.groups, separateGroups()),
          }),
    ),
    Effect.catchIf(readsAgainSeparately, () =>
      Effect.all({ buckets: separateBuckets(), groups: separateGroups() }),
    ),
  );
});

const EMPTY_ENVIRONMENT_BUCKETS: NonNullable<ReturnType<typeof parseEnvironmentConfig>["buckets"]> =
  {};

const readEnvironmentBuckets = (projectId: string, id: string) =>
  readEnvironmentConfig({ id, projectId }).pipe(
    Effect.map((env) => parseEnvironmentConfig(env.config).buckets ?? EMPTY_ENVIRONMENT_BUCKETS),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed(EMPTY_ENVIRONMENT_BUCKETS)),
  );

const readEnvironmentBucketConfigsBatch = Query.fn(
  (projectId: string, ids: ReadonlyArray<string>) =>
    environmentsPlan(ids, (environmentId) => {
      const environment = Railway.environment({ id: environmentId, projectId });
      return { deletedAt: environment.deletedAt, config: environment.config };
    }),
);

const environmentBucketConfigsIn = (projectId: string, environmentIds: ReadonlyArray<string>) =>
  forEachEnvironment(
    environmentIds,
    (ids) =>
      readEnvironmentBucketConfigsBatch(projectId, ids).pipe(
        Effect.map((read) => inOrder(ids, read)),
      ),
    (_id, read) =>
      Effect.succeed(
        read === undefined || read.deletedAt != null
          ? EMPTY_ENVIRONMENT_BUCKETS
          : (parseEnvironmentConfig(read.config).buckets ?? EMPTY_ENVIRONMENT_BUCKETS),
      ),
    (id) => readEnvironmentBuckets(projectId, id),
  );

const liveProjectAddresses = Effect.fn(function* (
  projectId: string,
  environmentId: string,
  need: { readonly buckets: boolean; readonly groups: boolean },
) {
  if (!need.buckets && !need.groups) return [];
  const { buckets, groups } =
    need.buckets && need.groups
      ? yield* readProjectBucketsAndGroups(projectId)
      : {
          buckets: need.buckets ? yield* projectBuckets(projectId, projectBucketRow) : [],
          groups: need.groups ? yield* projectGroups(projectId, projectGroupRow) : [],
        };
  const activeBuckets = buckets.filter((bucket) => bucket.deletedAt == null);
  const envBuckets =
    need.buckets && activeBuckets.length > 0
      ? yield* readEnvironmentBuckets(projectId, environmentId)
      : undefined;
  const liveBuckets = activeBuckets.filter((bucket) => {
    const row = envBuckets?.[bucket.id];
    return row !== undefined && row !== null && row.isDeleted !== true;
  });
  return [
    ...liveBuckets.map((bucket) => `bucket.${bucket.name}`),
    ...liveBuckets.map((bucket) => idAddress("bucket", bucket.id)),
    ...groups.flatMap((group) => (group.name == null ? [] : [`group.${group.name}`])),
    ...groups.map((group) => idAddress("group", group.id)),
  ];
});

const sandboxRow = (sandbox: Query<Sandbox>) => ({ id: sandbox.id, status: sandbox.status });

const isLive = (sandbox: { readonly status: string }) =>
  sandbox.status !== "DESTROYING" && sandbox.status !== "DESTROYED";

const environmentSandboxes = (environmentId: string) =>
  Query.items(
    Railway.sandboxes({ environmentId, first: BATCH_PAGE }).pipe(Query.map(sandboxRow)),
  ).pipe(
    Stream.runCollect,
    Effect.map((chunk) => Array.from(chunk)),
  );

const readSandboxes = Query.fn((ids: ReadonlyArray<string>) =>
  environmentsPlan(ids, (environmentId) =>
    Railway.sandboxes({ environmentId, first: BATCH_PAGE }).pipe(Query.map(sandboxRow)),
  ),
);

const liveSandboxIds = (rows: ReadonlyArray<{ readonly id: string; readonly status: string }>) =>
  rows.filter(isLive).map((row) => row.id);

/**
 * The live sandboxes of each of `environmentIds`, in their order, read ten
 * environments to a request.
 */
const liveSandboxesIn = (environmentIds: ReadonlyArray<string>) =>
  forEachEnvironment(
    environmentIds,
    (ids) => readSandboxes(ids).pipe(Effect.map((read) => inOrder(ids, read))),
    (id, page) => wholeConnection(page, environmentSandboxes(id)).pipe(Effect.map(liveSandboxIds)),
    (id) => environmentSandboxes(id).pipe(Effect.map(liveSandboxIds)),
  );

const readSharedVariableNames = (projectId: string, environmentId: string) =>
  Stream.runCollect(
    Query.items(
      Railway.environment({ id: environmentId, projectId })
        .variables({ first: 100 })
        .pipe(Query.map((variable) => ({ name: variable.name, serviceId: variable.serviceId }))),
    ),
  ).pipe(
    Effect.map((rows) =>
      Array.from(rows)
        .filter((row) => row.serviceId == null)
        .map((row) => row.name),
    ),
  );

const agentsPlan = (environmentId: string) =>
  Railway.cloudAgents({ environmentId, mine: true }).pipe(
    Query.map((agent) => ({ id: agent.id, status: agent.status })),
  );

const readAgents = Query.fn((environmentId: string) => agentsPlan(environmentId));

const readAgentsBatch = Query.fn((ids: ReadonlyArray<string>) => environmentsPlan(ids, agentsPlan));

const liveAgents = (environmentId: string) =>
  // A workspace without Priority Boarding or cloud agents holds none.
  readAgents(environmentId).pipe(
    Effect.map((rows) => rows.filter((agent) => agent.status !== "DELETING")),
    Effect.catchTag(["RailwayForbidden", "RailwayPlanLimitExceeded"], () => Effect.succeed([])),
  );

const liveAgentsIn = (environmentIds: ReadonlyArray<string>) =>
  forEachEnvironment(
    environmentIds,
    (ids) =>
      readAgentsBatch(ids).pipe(
        Effect.map((read) =>
          inOrder(ids, read).map((rows) =>
            (rows ?? []).filter((agent) => agent.status !== "DELETING"),
          ),
        ),
        Effect.catchTag(["RailwayForbidden", "RailwayPlanLimitExceeded"], () =>
          Effect.succeed(ids.map(() => [])),
        ),
      ),
    (_id, rows) => Effect.succeed(rows),
    liveAgents,
  );

const readPrivateNetworks = Query.fn((environmentId: string) =>
  Railway.privateNetworks({ environmentId }).pipe(
    Query.map((network) => ({ name: network.name, deletedAt: network.deletedAt })),
  ),
);

const livePrivateNetworkNames = (environmentId: string) =>
  readPrivateNetworks(environmentId).pipe(
    Effect.map((networks) =>
      networks.filter((network) => network.deletedAt == null).map((network) => network.name),
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([])),
  );

const environmentExtrasPlan = (projectId: string, environmentId: string) => {
  const environment = Railway.environment({ id: environmentId, projectId });
  return {
    deletedAt: environment.deletedAt,
    config: environment.config,
    variables: environment
      .variables({ first: BATCH_PAGE })
      .pipe(Query.map((variable) => ({ name: variable.name, serviceId: variable.serviceId }))),
    checkpoints: Railway.sandboxCheckpoints({ environmentId }).pipe(
      Query.map((checkpoint) => ({ id: checkpoint.id })),
    ),
  };
};

const readEnvironmentExtrasOne = Query.fn((projectId: string, environmentId: string) =>
  environmentExtrasPlan(projectId, environmentId),
);

const readEnvironmentExtrasBatch = Query.fn((projectId: string, ids: ReadonlyArray<string>) =>
  environmentsPlan(ids, (environmentId) => environmentExtrasPlan(projectId, environmentId)),
);

const sharedVariableNamesFromPage = (
  projectId: string,
  environmentId: string,
  page: ReadonlyArray<{ readonly name: string; readonly serviceId: string | null }> | null,
) =>
  page !== null && page.length < BATCH_PAGE
    ? Effect.succeed(page.filter((row) => row.serviceId == null).map((row) => row.name))
    : readSharedVariableNames(projectId, environmentId);

const EMPTY_ENVIRONMENT_EXTRAS: {
  readonly config: unknown;
  readonly variables: ReadonlyArray<string>;
  readonly checkpoints: ReadonlyArray<{ readonly id: string }>;
} = { config: null, variables: [], checkpoints: [] };

const completeEnvironmentExtras = (
  projectId: string,
  environmentId: string,
  read:
    | {
        readonly deletedAt: string | null;
        readonly config: unknown;
        readonly variables: ReadonlyArray<{
          readonly name: string;
          readonly serviceId: string | null;
        }> | null;
        readonly checkpoints: ReadonlyArray<{ readonly id: string }>;
      }
    | undefined,
) => {
  if (read === undefined || read.deletedAt != null) {
    return Effect.succeed(EMPTY_ENVIRONMENT_EXTRAS);
  }
  return sharedVariableNamesFromPage(projectId, environmentId, read.variables).pipe(
    Effect.map((variables) => ({
      config: read.config,
      variables,
      checkpoints: read.checkpoints,
    })),
  );
};

const readEnvironmentExtrasSeparately = (projectId: string, environmentId: string) =>
  readEnvironmentExtrasOne(projectId, environmentId).pipe(
    Effect.flatMap((read) => completeEnvironmentExtras(projectId, environmentId, read)),
    Effect.catchIf(readsAgainSeparately, () =>
      Effect.all(
        {
          environment: readEnvironmentConfig({ id: environmentId, projectId }),
          variables: readSharedVariableNames(projectId, environmentId),
          checkpoints: sandboxCheckpoints(environmentId),
        },
        { concurrency: "unbounded" },
      ).pipe(
        Effect.map(({ environment, variables, checkpoints }) => ({
          config: environment.config,
          variables,
          checkpoints,
        })),
      ),
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed(EMPTY_ENVIRONMENT_EXTRAS)),
  );

const environmentExtrasIn = (projectId: string, environmentIds: ReadonlyArray<string>) =>
  forEachEnvironment(
    environmentIds,
    (ids) =>
      readEnvironmentExtrasBatch(projectId, ids).pipe(Effect.map((read) => inOrder(ids, read))),
    (id, read) => completeEnvironmentExtras(projectId, id, read),
    (id) => readEnvironmentExtrasSeparately(projectId, id),
  );

const EnvironmentGroupsSlice = Schema.Struct({
  groups: Schema.Record(
    Schema.String,
    Schema.Struct({
      name: Schema.String.pipe(Schema.NullOr, Schema.optional),
      isDeleted: Schema.Boolean.pipe(Schema.NullOr, Schema.optional),
    }).pipe(Schema.NullOr),
  ).pipe(Schema.NullOr, Schema.optional),
});

const decodeEnvironmentGroups = Schema.decodeUnknownOption(EnvironmentGroupsSlice);

type EnvironmentGroupsSliceType = typeof EnvironmentGroupsSlice.Type;

const parseEnvironmentGroups = (value: unknown) =>
  Option.getOrElse(decodeEnvironmentGroups(value), (): EnvironmentGroupsSliceType => ({})).groups ??
  {};

// cloudAgent stays unknown: cloudAgents({ mine: true }) does not return another user's agents,
// so a foreign agent claim cannot be proven gone and must keep holding the environment.
const KNOWN_KINDS = new Set([
  "service",
  "database",
  "volume",
  "bucket",
  "group",
  "sharedVariable",
  "sandboxCheckpoint",
  "sandbox",
  "privateNetwork",
  "serviceId",
  "volumeId",
  "bucketId",
  "groupId",
]);

const kindOf = (address: string) => address.split(".")[0]!;

/**
 * Whether what an environment holds besides services, volumes, and cloud agents
 * is empty or all Alchemy's: bucket instances, groups, shared variables, and
 * checkpoints, each by its claim.
 */
export const classifyEnvironmentExtras = (
  environmentId: string,
  bucketNames: ReadonlyMap<string, string>,
  groupNames: ReadonlyMap<string, string>,
  claims: Effect.Success<ReturnType<typeof alchemyClaims>>,
  extras: {
    readonly config: unknown;
    readonly variables: ReadonlyArray<string>;
    readonly checkpoints: ReadonlyArray<{ readonly id: string }>;
  },
): boolean => {
  const buckets = Object.entries(parseEnvironmentConfig(extras.config).buckets ?? {})
    .filter(([, row]) => row !== null && row.isDeleted !== true)
    .map(([bucketId]) => ({ id: bucketId, name: bucketNames.get(bucketId) }));
  const groups = Object.entries(parseEnvironmentGroups(extras.config))
    .filter(([, row]) => row !== null && row.isDeleted !== true)
    .map(([groupId, row]) => ({
      id: groupId,
      name: row?.name ?? groupNames.get(groupId) ?? "",
    }));
  return (
    buckets.every(
      (bucket) =>
        bucket.name !== undefined &&
        claims.boundInEnvironment(
          environmentId,
          boundClaim("bucket", { id: bucket.id, name: bucket.name }),
        ),
    ) &&
    // Railway replicates a project group's row into every environment's config.groups,
    // while Alchemy claims the group in the environment that deployed it.
    groups.every((group) =>
      claims.boundInProject(boundClaim("group", { id: group.id, name: group.name })),
    ) &&
    extras.variables.every((name) =>
      claims.inEnvironment(environmentId, [`sharedVariable.${name}`]),
    ) &&
    extras.checkpoints.every((checkpoint) =>
      claims.inEnvironment(environmentId, [`sandboxCheckpoint.${checkpoint.id}`]),
    )
  );
};

const projectNameMaps = (
  buckets: ReadonlyArray<{ readonly id: string; readonly name: string }>,
  groups: ReadonlyArray<{ readonly id: string; readonly name: string | null }>,
) => ({
  bucketNames: new Map(buckets.map((bucket) => [bucket.id, bucket.name])),
  groupNames: new Map(
    groups.flatMap((group) => (group.name == null ? [] : [[group.id, group.name] as const])),
  ),
});

/**
 * Whether each of `environmentIds`, in their order, holds only Alchemy-claimed
 * resources or nothing (`true`), versus any unclaimed or foreign-held resource
 * (`false`). Services, volumes, sandboxes, bucket instances, groups, shared
 * variables, agents, checkpoints, and non-Alchemy claims on live private
 * networks or unenumerable/unknown kinds count as held. Holding nothing proves
 * nothing: `alchemy nuke` deletes an environment only when its own generated
 * name marks it as Alchemy's and it holds nothing mixed.
 */
export const environmentHoldings = Effect.fn(function* (
  projectId: string,
  environmentIds: ReadonlyArray<string>,
  claims: Effect.Success<ReturnType<typeof alchemyClaims>>,
  preloaded?: {
    readonly bucketNames: ReadonlyMap<string, string>;
    readonly groupNames: ReadonlyMap<string, string>;
  },
) {
  if (environmentIds.length === 0) return [] as ReadonlyArray<boolean>;
  const inMemory = environmentIds.map((environmentId) => {
    const nonAlchemy = claims.nonAlchemyAddressesIn(environmentId);
    const hasUnknownForeign = nonAlchemy.some((address) => !KNOWN_KINDS.has(kindOf(address)));
    return {
      environmentId,
      hasUnknownForeign,
      nonAlchemyPrivateNetworks: nonAlchemy.filter(
        (address) => kindOf(address) === "privateNetwork",
      ),
    };
  });
  const checkableIds = inMemory
    .filter((entry) => !entry.hasUnknownForeign)
    .map((entry) => entry.environmentId);
  if (checkableIds.length === 0) {
    return environmentIds.map(() => false);
  }
  const services = yield* serviceInstancesIn(projectId, checkableIds, serviceWithIdRow);
  const serviceCleanIds = checkableIds.filter((environmentId, index) =>
    services[index]!.filter((service) => service.deletedAt == null).every((service) =>
      claims.boundInEnvironment(environmentId, boundClaim("service", service)),
    ),
  );
  const volumes =
    serviceCleanIds.length > 0
      ? yield* volumeInstancesIn(projectId, serviceCleanIds, volumeWithIdRow)
      : [];
  const volumeCleanIds = serviceCleanIds.filter((environmentId, index) =>
    volumes[index]!.filter(isLiveVolume).every((volume) =>
      claims.boundInEnvironment(environmentId, boundClaim("volume", volume)),
    ),
  );
  const sandboxes = volumeCleanIds.length > 0 ? yield* liveSandboxesIn(volumeCleanIds) : [];
  const candidateIds = volumeCleanIds.filter((environmentId, index) =>
    sandboxes[index]!.every((id) => claims.inEnvironment(environmentId, [`sandbox.${id}`])),
  );
  const cleanIds = new Set<string>();
  if (candidateIds.length > 0) {
    const extrasList = yield* environmentExtrasIn(projectId, candidateIds);
    let bucketNames = preloaded?.bucketNames;
    let groupNames = preloaded?.groupNames;
    if (bucketNames === undefined || groupNames === undefined) {
      const needBuckets =
        bucketNames === undefined &&
        extrasList.some((extras) =>
          Object.values(parseEnvironmentConfig(extras.config).buckets ?? {}).some(
            (row) => row !== null && row.isDeleted !== true,
          ),
        );
      const needGroups =
        groupNames === undefined &&
        extrasList.some((extras) =>
          Object.values(parseEnvironmentGroups(extras.config)).some(
            (row) => row !== null && row.isDeleted !== true && row.name == null,
          ),
        );
      if (needBuckets || needGroups) {
        const { buckets, groups } = yield* readProjectBucketsAndGroups(projectId);
        const maps = projectNameMaps(buckets, groups);
        bucketNames ??= maps.bucketNames;
        groupNames ??= maps.groupNames;
      } else {
        bucketNames ??= new Map();
        groupNames ??= new Map();
      }
    }
    const agentCandidateIds = candidateIds.filter((environmentId, index) =>
      classifyEnvironmentExtras(environmentId, bucketNames, groupNames, claims, extrasList[index]!),
    );
    const agentsList = yield* liveAgentsIn(agentCandidateIds);
    for (let i = 0; i < agentCandidateIds.length; i++) {
      const environmentId = agentCandidateIds[i]!;
      if (
        agentsList[i]!.every((agent) =>
          claims.inEnvironment(environmentId, [`cloudAgent.${agent.id}`]),
        )
      ) {
        cleanIds.add(environmentId);
      }
    }
  }
  const privateNetworkCandidates = inMemory.filter(
    (entry) => entry.nonAlchemyPrivateNetworks.length > 0 && cleanIds.has(entry.environmentId),
  );
  yield* Effect.forEach(
    privateNetworkCandidates,
    (entry) =>
      livePrivateNetworkNames(entry.environmentId).pipe(
        Effect.tap((names) =>
          Effect.sync(() => {
            const live = new Set(names.map((name) => `privateNetwork.${name}`));
            if (entry.nonAlchemyPrivateNetworks.some((address) => live.has(address))) {
              cleanIds.delete(entry.environmentId);
            }
          }),
        ),
      ),
    { concurrency: 4, discard: true },
  );
  return environmentIds.map((id) => cleanIds.has(id));
});

/**
 * Whether everything in a project is Alchemy's: every bucket and group is
 * claimed, and each environment holds only Alchemy's resources or nothing. An
 * empty project passes, so `alchemy nuke` asks this only of a project whose
 * generated name marks it as Alchemy's.
 */
export const alchemyClaimsEveryResource = Effect.fn(function* (
  projectId: string,
  prefetchedEnvironments?: ReadonlyArray<RawClaimEnvironment> | null,
) {
  const claims = yield* alchemyClaims(projectId, prefetchedEnvironments);
  const { buckets, groups } = yield* readProjectBucketsAndGroups(projectId);
  const bound = (group: (typeof groups)[number]) =>
    claims.boundInProject(boundClaim("group", { id: group.id, name: group.name ?? "" }));
  if (!groups.every(bound)) return false;
  const live = buckets.filter((bucket) => bucket.deletedAt == null);
  const unclaimedBuckets = live.filter(
    (bucket) => !claims.boundInProject(boundClaim("bucket", bucket)),
  );
  if (unclaimedBuckets.length > 0) {
    const envBucketsList = yield* environmentBucketConfigsIn(projectId, claims.environmentIds);
    const liveBucketIds = new Set<string>();
    const deletedBucketIds = new Set<string>();
    for (const envBuckets of envBucketsList) {
      for (const [bucketId, row] of Object.entries(envBuckets)) {
        if (row === null || row === undefined) continue;
        if (row.isDeleted === true) {
          deletedBucketIds.add(bucketId);
        } else {
          liveBucketIds.add(bucketId);
        }
      }
    }
    if (
      unclaimedBuckets.some(
        (bucket) => liveBucketIds.has(bucket.id) || !deletedBucketIds.has(bucket.id),
      )
    ) {
      return false;
    }
  }
  const holdings = yield* environmentHoldings(
    projectId,
    claims.environmentIds,
    claims,
    projectNameMaps(buckets, groups),
  );
  return holdings.every(Boolean);
});

/**
 * The live addresses of the environment and its project. The kinds that need
 * a read of their own are read only when one of `claimed` is of that kind.
 */
const liveAddresses = Effect.fn(function* (
  projectId: string,
  environmentId: string,
  claimed: ReadonlyArray<string>,
) {
  const kinds = new Set(claimed.map(kindOf));
  const inEnvironment = yield* liveEnvironmentAddresses(projectId, environmentId, {
    services: kinds.has("service") || kinds.has("database") || kinds.has("serviceId"),
    volumes: kinds.has("volume") || kinds.has("volumeId"),
  });
  const inProject = yield* liveProjectAddresses(projectId, environmentId, {
    buckets: kinds.has("bucket") || kinds.has("bucketId"),
    groups: kinds.has("group") || kinds.has("groupId"),
  });
  const sharedVariables = kinds.has("sharedVariable")
    ? yield* readSharedVariableNames(projectId, environmentId)
    : [];
  const variables = sharedVariables.map((name) => `sharedVariable.${name}`);
  const listedCheckpoints = kinds.has("sandboxCheckpoint")
    ? yield* sandboxCheckpoints(environmentId)
    : [];
  const checkpoints = listedCheckpoints.map((checkpoint) => `sandboxCheckpoint.${checkpoint.id}`);
  const listedSandboxes = kinds.has("sandbox") ? yield* environmentSandboxes(environmentId) : [];
  const sandboxes = listedSandboxes.filter(isLive).map((sandbox) => `sandbox.${sandbox.id}`);
  const privateNetworks = kinds.has("privateNetwork")
    ? yield* livePrivateNetworkNames(environmentId)
    : [];
  const networks = privateNetworks.map((name) => `privateNetwork.${name}`);
  return new Set([
    ...inEnvironment,
    ...inProject,
    ...variables,
    ...checkpoints,
    ...sandboxes,
    ...networks,
  ]);
});

const readProjectDeletedAt = Query.fn((id: string) => ({
  deletedAt: Railway.project({ id }).deletedAt,
}));

const isProjectGone = (projectId: string) =>
  readProjectDeletedAt(projectId).pipe(
    Effect.map(({ deletedAt }) => deletedAt != null),
    Effect.catchTags({
      RailwayNotFound: () => Effect.succeed(true),
      RailwayForbidden: () => Effect.succeed(false),
    }),
  );

/**
 * Fail before deleting an environment, or its project, while another partial
 * owns a live resource in it. With `force`, any Alchemy stage's partial counts
 * as ours while non-Alchemy partials still refuse the delete. An address
 * Alchemy cannot look up counts as live.
 */
export const assertEnvironmentNotForeignHeld = (
  projectId: string,
  environmentId: string,
  options: {
    readonly force?: boolean | undefined;
    readonly preloadedOwners?: OwnershipPartials | undefined;
  } = {},
) => {
  if (projectId.length === 0 || environmentId.length === 0) return Effect.void;
  return Effect.gen(function* () {
    const owners =
      options.preloadedOwners !== undefined
        ? options.preloadedOwners
        : yield* observeOwners(environmentId);
    if (owners === undefined) return;
    const ours = yield* ownPartial;
    const isForeign = (owner: string) =>
      options.force === true ? !owner.startsWith(ALCHEMY_PARTIAL_PREFIX) : owner !== ours;
    const foreign = Object.entries(owners).filter(([, owner]) => isForeign(owner));
    if (foreign.length === 0) return;
    const live = yield* liveAddresses(
      projectId,
      environmentId,
      foreign.map(([address]) => address),
    );
    const held = foreign
      .filter(([address]) => live.has(address) || !KNOWN_KINDS.has(kindOf(address)))
      .map(([address, ownerPartial]) => ({ address, ownerPartial }));
    if (held.length > 0) {
      return yield* new EnvironmentInUse({ environmentId, held, currentPartial: ours });
    }
  }).pipe(
    Effect.catchTags({
      RailwayNotFound: () => Effect.void,
      RailwayForbidden: (error) =>
        isProjectGone(projectId).pipe(
          Effect.flatMap((gone) => (gone ? Effect.void : Effect.fail(error))),
        ),
    }),
  );
};

/**
 * Fail before deleting a project while another named partial owns a live
 * resource in any of its environments (under `force`, only non-Alchemy
 * partials refuse the delete).
 */
export const assertProjectNotForeignHeld = Effect.fn(function* (
  projectId: string,
  options: { readonly force?: boolean | undefined } = {},
) {
  if (projectId.length === 0) return;
  const environments = yield* readProjectEnvironmentsForClaims(projectId);
  yield* Effect.forEach(
    environments.filter((environment) => environment.deletedAt == null),
    (environment) =>
      assertEnvironmentNotForeignHeld(projectId, environment.id, {
        ...options,
        preloadedOwners: environment.iacPartials ?? {},
      }),
    { concurrency: 4, discard: true },
  );
});

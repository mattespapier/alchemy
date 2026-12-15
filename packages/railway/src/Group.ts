import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  Railway,
  type Bucket as RailwayBucket,
  type ChangeOperationResult,
  type Group as RailwayGroup,
  type Service as RailwayService,
  type VolumeInstance as RailwayVolumeInstance,
} from "@distilled.cloud/railway";
import { Unowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Schedule from "effect/Schedule";
import {
  BATCH_PAGE,
  environmentsPlan,
  failNothingFound,
  forEachEnvironment,
  inOrder,
  liveEnvironmentVolumes,
  readsAgainSeparately,
  waitForPatches,
  waitUntilDeleted,
  wholeConnection,
  projectServices as fetchProjectServices,
  projectBuckets as fetchProjectBuckets,
  projectGroups as fetchProjectGroups,
  readConfigEtag,
  placementChanged,
  environmentIdOf,
  environmentPatchCommit,
  projectIdOf,
} from "./GraphQL.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { resolveRacedCreate } from "./internal/racedCreate.ts";
import { createRailwayName, matchesAlchemyPhysicalName } from "./Metadata.ts";
import {
  listInOwnedProjects,
  projectEnvironmentIds,
  type Project,
  type ProjectRef,
} from "./Project.ts";
import type { Providers } from "./Providers.ts";
import { isOutcomeUnknown, withEnvironmentConfigLock } from "./transient.ts";

const groupSelection = (group: Query<RailwayGroup>) => ({
  id: group.id,
  name: group.name,
  color: group.color,
  icon: group.icon,
  isCollapsed: group.isCollapsed,
});
const serviceSelection = (service: Query<RailwayService>) => ({
  id: service.id,
  name: service.name,
  groupId: service.groupId,
  deletedAt: service.deletedAt,
});
const bucketSelection = (bucket: Query<RailwayBucket>) => ({
  id: bucket.id,
  name: bucket.name,
  groupId: bucket.groupId,
});
const volumeSelection = (volume: Query<RailwayVolumeInstance>) => ({
  id: volume.id,
  volumeId: volume.volumeId,
  deletedAt: volume.deletedAt,
  state: volume.state,
  volume: { id: volume.volume.id, name: volume.volume.name },
});
type ProjectResponseBucketsEdgesItemNode = UnwrapPlan<ReturnType<typeof bucketSelection>>;
type ProjectResponseGroupsEdgesItemNode = UnwrapPlan<ReturnType<typeof groupSelection>>;
type ProjectResponseServicesEdgesItemNode = UnwrapPlan<ReturnType<typeof serviceSelection>>;
type EnvironmentVolumeNode = UnwrapPlan<ReturnType<typeof volumeSelection>>;
type ProjectResponse = {
  readonly deletedAt: string | null;
  readonly services: readonly ProjectResponseServicesEdgesItemNode[];
  readonly buckets: readonly ProjectResponseBucketsEdgesItemNode[];
  readonly groups: readonly ProjectResponseGroupsEdgesItemNode[];
};
type EnvironmentResponse = {
  readonly deletedAt: string | null;
  readonly config: unknown;
  readonly canvasGroupRefs: unknown;
  readonly volumeInstances: readonly EnvironmentVolumeNode[];
};

const readProjectDeletedAt = Query.fn((id: string) => ({
  deletedAt: Railway.project({ id }).deletedAt,
}));

const readEnvironment = Query.fn((id: string, projectId: string) => {
  const environment = Railway.environment({ id, projectId });
  return {
    deletedAt: environment.deletedAt,
    config: environment.config,
    canvasGroupRefs: environment.canvasGroupRefs,
  };
});

const readEnvironmentsBatch = Query.fn((ids: ReadonlyArray<string>, projectId: string) =>
  environmentsPlan(ids, (id) => {
    const environment = Railway.environment({ id, projectId });
    return {
      deletedAt: environment.deletedAt,
      config: environment.config,
      canvasGroupRefs: environment.canvasGroupRefs,
    };
  }),
);

const environmentPreviewChangeSet = Query.fn((environmentId: string, input: unknown) => {
  const preview = Railway.environmentPreviewChangeSet({ environmentId, input });
  return { changeSet: preview.changeSet, diagnostics: preview.diagnostics };
});

const changeFields = <E>(change: Query<ChangeOperationResult, E>) => ({
  kind: change.kind,
  path: change.path,
  summary: change.summary,
  status: change.status,
});

const environmentApplyChangeSet = Query.fn(
  (input: {
    environmentId: string;
    input: unknown;
    commitMessage: string;
    baseConfigEtag: string;
  }) => {
    const applied = Railway.environmentApplyChangeSet({ ...input, waitForCompletion: false });
    return {
      id: applied.id,
      status: applied.status,
      diagnostics: applied.diagnostics,
      changes: applied.changes.pipe(Query.map(changeFields)),
    };
  },
);

const environmentChangeSetApply = Query.fn((environmentId: string, id: string) => {
  const applied = Railway.environmentChangeSetApply({ environmentId, id });
  return {
    id: applied.id,
    status: applied.status,
    diagnostics: applied.diagnostics,
    changes: applied.changes.pipe(Query.map(changeFields)),
  };
});

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Project(...)` and `Project(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

/**
 * Environment identity a Group is drawn on. Accepts a `Railway.Project`
 * (its primary environment), a `Railway.Environment`, or an
 * `{ environmentId }` stub.
 */
export type GroupEnvironment = { readonly environmentId: string };

/**
 * A canvas-group member. Accepts a `Railway.Service` / Postgres / Redis /
 * MySQL / Mongo (`serviceId`), a `Railway.Volume` (`volumeId`), a
 * `Railway.Bucket` (`bucketId`), or a stub with those ids.
 */
export type GroupMember = {
  readonly serviceId?: string;
  readonly volumeId?: string;
  readonly bucketId?: string;
  readonly mountPath?: string;
};

export interface GroupProps {
  /**
   * Parent Railway Project. Changing it replaces the Group.
   * Also accepts a {@link ProjectRef} (`{ projectId, environmentId }`) for a
   * project made outside this stack.
   */
  project: Ref<Project | ProjectRef>;
  /**
   * Environment whose canvas this group lives on. Accepts a
   * `Railway.Project` (primary environment), a `Railway.Environment`, or
   * `{ environmentId }`. Defaults to the project's primary environment, or the
   * supplied `ProjectRef.environmentId`. Changing it replaces the Group.
   */
  environment?: Ref<GroupEnvironment>;
  /**
   * Canvas group name. If omitted, a unique name is generated from the
   * stack, stage and logical ID. Updates in place.
   */
  name?: string;
  /**
   * Members to place in the group — services, databases, volumes, and
   * buckets.
   */
  resources: ReadonlyArray<Ref<GroupMember>>;
  /** Canvas color. When unset, the current color is kept. */
  color?: string;
  /** Canvas icon. When unset, the current icon is kept. */
  icon?: string;
  /**
   * Whether the group is collapsed on the canvas. When unset, the current state
   * is kept.
   *
   * @default false on create
   */
  collapsed?: boolean;
}

export type Group = Resource<
  "Railway.Group",
  GroupProps,
  {
    /** Railway group id (EnvironmentConfig key / Group.id). */
    groupId: string;
    /** Parent Railway project id. */
    projectId: string;
    /** Environment whose canvas this group is on. */
    environmentId: string;
    /** Canvas group name. */
    name: string;
    /** Canvas color, if set. */
    color: string | undefined;
    /** Canvas icon, if set. */
    icon: string | undefined;
    /** Whether the group is collapsed on the canvas. */
    collapsed: boolean;
    /** Member service ids (`Service.groupId` / Postgres / Redis / …). */
    serviceIds: string[];
    /** Member volume ids. */
    volumeIds: string[];
    /** Member bucket ids (`Bucket.groupId`). */
    bucketIds: string[];
  },
  never,
  Providers
>;

const resolveGroupProps = (
  props: GroupProps | Effect.Effect<GroupProps, never, Providers>,
): Effect.Effect<GroupProps, never, Providers> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const project = Effect.isEffect(resolved.project)
      ? yield* resolved.project as Effect.Effect<Project | ProjectRef, never, Providers>
      : resolved.project;
    const environment =
      resolved.environment === undefined
        ? undefined
        : Effect.isEffect(resolved.environment)
          ? yield* resolved.environment as Effect.Effect<GroupEnvironment, never, Providers>
          : resolved.environment;
    const resources = yield* Effect.forEach(resolved.resources, (item) =>
      Effect.isEffect(item)
        ? (item as Effect.Effect<GroupMember, never, Providers>)
        : Effect.succeed(item),
    );
    return { ...resolved, project, environment, resources };
  });

const GroupResource = Resource<Group>("Railway.Group");

/**
 * A Railway.Group organizes services, databases, volumes, and buckets on
 * the project canvas. IaC parity with `group("Backend", [api, worker, db])`.
 *
 * A create Railway does not confirm fails with `GroupNotCreated`. A
 * membership change whose members Railway drops, such as a resource missing
 * from the environment, fails with `GroupMembersNotApplied`.
 *
 * @see https://docs.railway.com/infrastructure-as-code/reference
 *
 * ### Create a Group
 * Pass a Project and the members to group. Alchemy generates a unique
 * name unless you pass one.
 *
 * **Example:** Group two services
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 * });
 * const worker = yield* Railway.Service("Worker", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 * });
 * const backend = yield* Railway.Group("Backend", {
 *   project: site,
 *   resources: [api, worker],
 * });
 * ```
 *
 * :::caution[Changing `project` replaces the Group]
 * The Group is created in the new Project. The old Group is deleted.
 * :::
 *
 * ### Environment
 * Defaults to the Project's primary environment. Pass a
 * `Railway.Environment` (or `{ environmentId }`) to target another one.
 *
 * **Example:** Extra environment
 * ```typescript
 * const staging = yield* Railway.Environment("Staging", { project: site });
 * const backend = yield* Railway.Group("Backend", {
 *   project: site,
 *   environment: staging,
 *   resources: [api],
 * });
 * ```
 *
 * :::caution[Changing `environment` replaces the Group]
 * The Group is created on the new environment's canvas. The old Group is
 * deleted.
 * :::
 *
 * ### Databases, volumes, and buckets
 * Databases group as services. A Volume groups by itself, not with the
 * Service it is mounted on.
 *
 * **Example:** Group a database and API
 * ```typescript
 * const db = yield* Railway.Postgres("Db", { project: site });
 * const backend = yield* Railway.Group("Backend", {
 *   project: site,
 *   resources: [api, db],
 * });
 * ```
 *
 * **Example:** Group a Volume
 * ```typescript
 * const data = yield* Railway.Volume("Data", {
 *   project: site,
 *   service: api,
 *   mountPath: "/data",
 * });
 * const storage = yield* Railway.Group("Storage", {
 *   project: site,
 *   resources: [data],
 * });
 * ```
 *
 * ### Removing a Group <!-- api-prose -->
 * Removing a Group deletes it in its environment and in every fork that
 * copied it. Its members stay. If another named partial owns the Group or
 * a member in any of those environments, the delete fails with
 * `Railway.OwnershipConflict` before anything changes.
 *
 * ### Module-scope declarations
 * Declare the Project once. Pass it into every child. Resource-valued
 * props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope Group
 * ```typescript
 * // src/backend.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Api = Railway.Service("Api", {
 *   project: Site,
 *   image: "hashicorp/http-echo",
 * });
 * export const Backend = Railway.Group("Backend", {
 *   project: Site,
 *   resources: [Api],
 * });
 * ```
 *
 * ### Railway Infrastructure as Code ownership <!-- api-prose -->
 * Alchemy claims the Group at `group.<name>` under this stage's named
 * partial, `alchemy-<stack>-<stage>-<hash>`, so `railway config apply`
 * leaves it alone. Alchemy creates the Group through a ChangeSet under that
 * partial. An address another partial claims fails with
 * `Railway.OwnershipConflict`, and an existing Group with no state under
 * a foreign claim is taken over only with `--adopt`, which also moves the
 * claim to this stage. The claim shows in `railway config partials list`.
 * Destroy releases it. Releasing needs environment `ADMIN`: without it the
 * claim stays, and the destroy logs the `railway config partials release`
 * command an admin can run.
 *
 * @resource
 * @product Project
 */
export const Group: typeof GroupResource = Object.assign(
  (id: string, props: GroupProps | Effect.Effect<GroupProps, never, Providers>) =>
    GroupResource(id, resolveGroupProps(props)),
  GroupResource,
);

export class GroupProjectRequired extends Data.TaggedError("Railway.GroupProjectRequired")<{
  message: string;
}> {}

export class GroupEnvironmentRequired extends Data.TaggedError("Railway.GroupEnvironmentRequired")<{
  message: string;
}> {}

export class GroupNotCreated extends Data.TaggedError("Railway.GroupNotCreated")<{
  groupName: string;
  environmentId: string;
  diagnostics: unknown;
}> {
  override get message(): string {
    const detail =
      Array.isArray(this.diagnostics) && this.diagnostics.length > 0
        ? `: ${JSON.stringify(this.diagnostics)}`
        : "";
    return `Railway did not create a group named "${this.groupName}" in environment ${this.environmentId}${detail}.`;
  }
}

export class GroupMembersNotApplied extends Data.TaggedError("Railway.GroupMembersNotApplied")<{
  groupId: string;
  environmentId: string;
  missing: readonly string[];
  extra: readonly string[];
  diagnostics?: unknown;
  /**
   * The service and bucket ids each Railway read lists in the group, to show
   * which read lags.
   */
  sources?: {
    readonly config: readonly string[];
    readonly project: readonly string[];
    readonly canvas: readonly string[];
  };
}> {
  override get message(): string {
    const parts = [
      ...(this.missing.length > 0 ? [`missing ${this.missing.join(", ")}`] : []),
      ...(this.extra.length > 0 ? [`unexpected ${this.extra.join(", ")}`] : []),
      ...(Array.isArray(this.diagnostics) && this.diagnostics.length > 0
        ? [`Railway said ${JSON.stringify(this.diagnostics)}`]
        : []),
      ...(this.sources !== undefined
        ? [
            `listed by config [${this.sources.config.join(", ")}], project [${this.sources.project.join(", ")}], canvas [${this.sources.canvas.join(", ")}]`,
          ]
        : []),
    ];
    return `Railway accepted the membership change for group ${this.groupId} in environment ${this.environmentId}, but its members do not match (${parts.join("; ")}). Check that every resource exists in that environment.`;
  }
}

type GroupConfig = {
  name?: string | null;
  color?: string | null;
  icon?: string | null;
  isCollapsed?: boolean | null;
  isDeleted?: boolean | null;
  groupId?: string | null;
};

type ServiceConfig = { groupId?: string | null; isDeleted?: boolean | null };

type BucketConfig = { groupId?: string | null; isDeleted?: boolean | null };

type EnvironmentConfigShape = {
  groups?: Record<string, GroupConfig | null> | null;
  services?: Record<string, ServiceConfig | null> | null;
  buckets?: Record<string, BucketConfig | null> | null;
};

type CloudGroup = {
  groupId: string;
  name: string;
  color: string | undefined;
  icon: string | undefined;
  collapsed: boolean;
  config?:
    | {
        readonly name: string | undefined;
        readonly color: string | undefined;
        readonly icon: string | undefined;
        readonly collapsed: boolean;
      }
    | undefined;
  serviceIds: string[];
  volumeIds: string[];
  bucketIds: string[];
  readonly observation?: Observation | undefined;
};

const uniqueSorted = (ids: readonly string[]): string[] =>
  Array.from(new Set(ids.filter((id) => id.length > 0))).sort();

const sameIds = (left: readonly string[], right: readonly string[]) =>
  uniqueSorted(left).join("\0") === uniqueSorted(right).join("\0");

const classifyMember = (
  member: GroupMember | null | undefined,
):
  | { kind: "service"; id: string }
  | { kind: "volume"; id: string }
  | { kind: "bucket"; id: string }
  | undefined => {
  if (member == null) return undefined;
  const hasVolume = typeof member.volumeId === "string" && member.volumeId.length > 0;
  const hasService = typeof member.serviceId === "string" && member.serviceId.length > 0;
  // A database reports its volume but no mount path, and groups as its Service.
  if (hasVolume && (typeof member.mountPath === "string" || !hasService)) {
    return { kind: "volume", id: member.volumeId! };
  }
  if (typeof member.serviceId === "string" && member.serviceId.length > 0) {
    return { kind: "service", id: member.serviceId };
  }
  if (typeof member.bucketId === "string" && member.bucketId.length > 0) {
    return { kind: "bucket", id: member.bucketId };
  }
  return undefined;
};

const membersOf = (resources: readonly GroupMember[] | undefined) => {
  const serviceIds: string[] = [];
  const volumeIds: string[] = [];
  const bucketIds: string[] = [];
  for (const resource of resources ?? []) {
    const classified = classifyMember(resource);
    if (classified === undefined) continue;
    if (classified.kind === "service") serviceIds.push(classified.id);
    else if (classified.kind === "volume") volumeIds.push(classified.id);
    else bucketIds.push(classified.id);
  }
  return {
    serviceIds: uniqueSorted(serviceIds),
    volumeIds: uniqueSorted(volumeIds),
    bucketIds: uniqueSorted(bucketIds),
  };
};

const parseRecord = <T>(value: unknown): Record<string, T | null> | undefined =>
  value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, T | null>)
    : undefined;

const parseEnvironmentConfig = (value: unknown): EnvironmentConfigShape => {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return {};
  }
  const rec = value as { groups?: unknown; services?: unknown; buckets?: unknown };
  return {
    groups: parseRecord<GroupConfig>(rec.groups),
    services: parseRecord<ServiceConfig>(rec.services),
    buckets: parseRecord<BucketConfig>(rec.buckets),
  };
};

/**
 * Railway stores canvas grouping as `{ [resourceId]: groupId }`
 * (`environment.canvasGroupRefs[volume.id]` in railway/iac).
 */
const parseCanvasGroupRefs = (value: unknown): Record<string, string> => {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return {};
  }
  const out: Record<string, string> = {};
  for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
    if (typeof item === "string" && item.length > 0) {
      out[key] = item;
      continue;
    }
    if (item !== null && typeof item === "object" && !Array.isArray(item)) {
      const rec = item as { groupId?: unknown };
      if (typeof rec.groupId === "string" && rec.groupId.length > 0) {
        out[key] = rec.groupId;
      }
    }
  }
  return out;
};

const idsForGroup = (refs: Record<string, string>, groupId: string): string[] => {
  const ids: string[] = [];
  for (const [resourceId, assigned] of Object.entries(refs)) {
    if (assigned === groupId) ids.push(resourceId);
  }
  return uniqueSorted(ids);
};

const groupRow = (config: EnvironmentConfigShape, groupId: string): GroupConfig | undefined => {
  const row = config.groups?.[groupId];
  if (row === undefined || row === null || row.isDeleted === true) {
    return undefined;
  }
  return row;
};

const servicesForGroup = (config: EnvironmentConfigShape, groupId: string): string[] => {
  const services = config.services;
  if (services === undefined || services === null) return [];
  const ids: string[] = [];
  for (const [serviceId, row] of Object.entries(services)) {
    if (row === null || row.isDeleted === true) continue;
    if (row.groupId === groupId) ids.push(serviceId);
  }
  return uniqueSorted(ids);
};

const bucketsForGroup = (config: EnvironmentConfigShape, groupId: string): string[] => {
  const buckets = config.buckets;
  if (buckets === undefined || buckets === null) return [];
  const ids: string[] = [];
  for (const [bucketId, row] of Object.entries(buckets)) {
    if (row === null || row.isDeleted === true) continue;
    if (row.groupId === groupId) ids.push(bucketId);
  }
  return uniqueSorted(ids);
};

const liveServicesForGroup = (
  services: readonly ProjectResponseServicesEdgesItemNode[],
  groupId: string,
): string[] =>
  uniqueSorted(
    services
      .filter((service) => service.deletedAt == null && service.groupId === groupId)
      .map((service) => service.id),
  );

const liveBucketsForGroup = (
  buckets: readonly ProjectResponseBucketsEdgesItemNode[],
  groupId: string,
): string[] =>
  uniqueSorted(buckets.filter((bucket) => bucket.groupId === groupId).map((bucket) => bucket.id));

const optionalString = (value: string | null | undefined) =>
  value !== null && value !== undefined && value.length > 0 ? value : undefined;

const volumeIdsOf = (env: EnvironmentResponse | undefined): string[] => {
  if (env === undefined) return [];
  const ids: string[] = [];
  for (const node of env.volumeInstances) {
    if (node.deletedAt != null || node.state === "DELETED") continue;
    ids.push(node.volumeId, node.volume.id, node.id);
  }
  return uniqueSorted(ids);
};

const toAttrs = (
  group: CloudGroup,
  extra: { projectId: string; environmentId: string },
): Group["Attributes"] => ({
  groupId: group.groupId,
  projectId: extra.projectId,
  environmentId: extra.environmentId,
  name: group.name,
  color: group.color,
  icon: group.icon,
  collapsed: group.collapsed,
  serviceIds: group.serviceIds,
  volumeIds: group.volumeIds,
  bucketIds: group.bucketIds,
});

const resolveName = (id: string, name: string | undefined, existing?: string) =>
  Effect.gen(function* () {
    if (name !== undefined && name.trim().length > 0) return name.trim();
    if (existing !== undefined && existing.length > 0) return existing;
    return yield* createRailwayName(id);
  });

const getProjectSeparately = (projectId: string) =>
  Effect.gen(function* () {
    const project = yield* readProjectDeletedAt(projectId);
    const services = yield* fetchProjectServices(projectId, serviceSelection);
    const buckets = yield* fetchProjectBuckets(projectId, bucketSelection);
    const groups = yield* fetchProjectGroups(projectId, groupSelection);
    return { deletedAt: project.deletedAt, services, buckets, groups } satisfies ProjectResponse;
  }).pipe(
    Effect.map((project) => (project.deletedAt != null ? undefined : project)),
    Effect.catchTag("RailwayNotFound", () =>
      Effect.succeed(undefined as ProjectResponse | undefined),
    ),
  );

const getEnvironmentSeparately = (environmentId: string, projectId: string) =>
  Effect.gen(function* () {
    const environment = yield* readEnvironment(environmentId, projectId);
    const volumes =
      environment.deletedAt !== null
        ? []
        : yield* liveEnvironmentVolumes(environmentId, projectId, volumeSelection);
    return { ...environment, volumeInstances: volumes } satisfies EnvironmentResponse;
  }).pipe(Effect.catchTag("RailwayNotFound", () => Effect.undefined));

const environmentPlan = (environmentId: string, projectId: string) => {
  const environment = Railway.environment({ id: environmentId, projectId });
  return {
    deletedAt: environment.deletedAt,
    config: environment.config,
    canvasGroupRefs: environment.canvasGroupRefs,
    volumeInstances: environment
      .volumeInstances({ first: BATCH_PAGE })
      .pipe(Query.map(volumeSelection)),
  };
};

const projectPlan = (projectId: string) => {
  const project = Railway.project({ id: projectId });
  return {
    deletedAt: project.deletedAt,
    services: project.services({ first: BATCH_PAGE }).pipe(Query.map(serviceSelection)),
    buckets: project.buckets({ first: BATCH_PAGE }).pipe(Query.map(bucketSelection)),
    groups: project.groups({ first: BATCH_PAGE }).pipe(Query.map(groupSelection)),
  };
};

const readEnvironmentBatch = Query.fn(environmentPlan);
const readFullEnvironmentsBatch = Query.fn((ids: ReadonlyArray<string>, projectId: string) =>
  environmentsPlan(ids, (id) => environmentPlan(id, projectId)),
);
const readProjectBatch = Query.fn(projectPlan);
const readObservationBatch = Query.fn((environmentId: string, projectId: string) => ({
  environment: environmentPlan(environmentId, projectId),
  project: projectPlan(projectId),
}));

const completeEnvironment = (
  environmentId: string,
  projectId: string,
  read: UnwrapPlan<ReturnType<typeof environmentPlan>>,
) =>
  Effect.gen(function* () {
    const volumeInstances =
      read.deletedAt !== null
        ? []
        : yield* wholeConnection(
            read.volumeInstances,
            liveEnvironmentVolumes(environmentId, projectId, volumeSelection),
          );
    return {
      deletedAt: read.deletedAt,
      config: read.config,
      canvasGroupRefs: read.canvasGroupRefs,
      volumeInstances,
    } satisfies EnvironmentResponse;
  });

const completeProject = (projectId: string, read: UnwrapPlan<ReturnType<typeof projectPlan>>) =>
  Effect.gen(function* () {
    if (read.deletedAt != null) return undefined;
    const services = yield* wholeConnection(
      read.services,
      fetchProjectServices(projectId, serviceSelection),
    );
    const buckets = yield* wholeConnection(
      read.buckets,
      fetchProjectBuckets(projectId, bucketSelection),
    );
    const groups = yield* wholeConnection(
      read.groups,
      fetchProjectGroups(projectId, groupSelection),
    );
    return { deletedAt: read.deletedAt, services, buckets, groups } satisfies ProjectResponse;
  });

// A batch fails as a whole, so read again separately to attribute the error.
const getProject = (projectId: string) =>
  readProjectBatch(projectId).pipe(
    Effect.flatMap((read) => completeProject(projectId, read)),
    Effect.catchIf(readsAgainSeparately, () => getProjectSeparately(projectId)),
  );

const getEnvironment = (environmentId: string, projectId: string) =>
  readEnvironmentBatch(environmentId, projectId).pipe(
    Effect.flatMap((read) => completeEnvironment(environmentId, projectId, read)),
    Effect.catchIf(readsAgainSeparately, () => getEnvironmentSeparately(environmentId, projectId)),
  );

type Observation = {
  readonly env: EnvironmentResponse | undefined;
  readonly project: ProjectResponse | undefined;
};

const getObservation = (environmentId: string, projectId: string) =>
  readObservationBatch(environmentId, projectId).pipe(
    Effect.flatMap((read) =>
      Effect.gen(function* () {
        const env = yield* completeEnvironment(environmentId, projectId, read.environment);
        if (env.deletedAt != null) return { env, project: undefined } satisfies Observation;
        const project = yield* completeProject(projectId, read.project);
        return { env, project } satisfies Observation;
      }),
    ),
    Effect.catchIf(readsAgainSeparately, () =>
      Effect.gen(function* () {
        const env = yield* getEnvironment(environmentId, projectId);
        if (env === undefined || env.deletedAt != null) {
          return { env, project: undefined } satisfies Observation;
        }
        const project = yield* getProject(projectId);
        return { env, project } satisfies Observation;
      }),
    ),
  );

// Grouping only arranges the canvas, so it must not redeploy the members.
const commitPatch = (input: {
  environmentId: string;
  commitMessage: string;
  patch: Record<string, unknown>;
}) =>
  withEnvironmentConfigLock(
    input.environmentId,
    environmentPatchCommit({
      environmentId: input.environmentId,
      commitMessage: input.commitMessage,
      patch: input.patch,
      skipDeploys: true,
    }),
  );

const projectGroups = (project: ProjectResponse | undefined) => project?.groups ?? [];

const projectServices = (project: ProjectResponse | undefined) => project?.services ?? [];

const projectBuckets = (project: ProjectResponse | undefined) => project?.buckets ?? [];

const memberTargets = (
  projectId: string,
  environmentId: string,
  serviceIds: readonly string[],
  bucketIds: readonly string[],
  volumeIds: readonly string[] = [],
  known?: { readonly project?: ProjectResponse; readonly env?: EnvironmentResponse },
) =>
  Effect.gen(function* () {
    if (serviceIds.length === 0 && bucketIds.length === 0 && volumeIds.length === 0) return [];
    const project =
      serviceIds.length > 0 || bucketIds.length > 0
        ? (known?.project ?? (yield* getProject(projectId)))
        : undefined;
    const env =
      volumeIds.length > 0
        ? (known?.env ?? (yield* getEnvironment(environmentId, projectId)))
        : undefined;
    const volumeNames =
      volumeIds.length > 0
        ? new Map(
            (env?.volumeInstances ?? [])
              .filter((node) => node.deletedAt == null && node.state !== "DELETED")
              .map((node) => [node.volumeId, node.volume.name] as const),
          )
        : undefined;
    return [
      ...projectServices(project)
        .filter((service) => serviceIds.includes(service.id))
        .map((service): ownership.OwnedTarget => ({
          kind: "service",
          environmentId,
          id: service.id,
          name: service.name,
        })),
      ...projectBuckets(project)
        .filter((bucket) => bucketIds.includes(bucket.id))
        .map((bucket): ownership.OwnedTarget => ({
          kind: "bucket",
          environmentId,
          id: bucket.id,
          name: bucket.name,
        })),
      ...volumeIds.map((volumeId): ownership.OwnedTarget => ({
        kind: "volume",
        environmentId,
        id: volumeId,
        name: volumeNames?.get(volumeId) ?? "",
      })),
    ];
  });

const matchProjectGroup = (
  groups: readonly ProjectResponseGroupsEdgesItemNode[],
  match: { groupId?: string; name?: string },
) => {
  if (match.groupId !== undefined && match.groupId.length > 0) {
    return groups.find((group) => group.id === match.groupId);
  }
  if (match.name !== undefined && match.name.length > 0) {
    return groups.find((group) => group.name === match.name);
  }
  return undefined;
};

const matchConfigGroup = (
  config: EnvironmentConfigShape,
  match: { groupId?: string; name?: string },
): { groupId: string; row: GroupConfig } | undefined => {
  const groups = config.groups;
  if (groups === undefined || groups === null) return undefined;
  if (match.groupId !== undefined && match.groupId.length > 0) {
    const row = groupRow(config, match.groupId);
    return row !== undefined ? { groupId: match.groupId, row } : undefined;
  }
  if (match.name !== undefined && match.name.length > 0) {
    for (const [groupId, row] of Object.entries(groups)) {
      if (row === null || row.isDeleted === true) continue;
      if (row.name === match.name) return { groupId, row };
    }
  }
  return undefined;
};

const groupMembers = (input: {
  env: EnvironmentResponse;
  config: EnvironmentConfigShape;
  project: ProjectResponse | undefined;
  groupId: string;
  volumeIds?: readonly string[];
}) => {
  const { env, config, project, groupId } = input;
  const canvasRefs = parseCanvasGroupRefs(env.canvasGroupRefs);
  const fromCanvas = idsForGroup(canvasRefs, groupId);
  const knownServices = projectServices(project);
  const knownBuckets = projectBuckets(project);
  const knownVolumeIds = new Set([...volumeIdsOf(env), ...(input.volumeIds ?? [])]);
  const knownServiceIds = new Set(knownServices.map((service) => service.id));
  const knownBucketIds = new Set(knownBuckets.map((bucket) => bucket.id));
  return {
    serviceIds: uniqueSorted([
      ...servicesForGroup(config, groupId),
      ...liveServicesForGroup(knownServices, groupId),
    ]),
    bucketIds: uniqueSorted([
      ...bucketsForGroup(config, groupId),
      ...liveBucketsForGroup(knownBuckets, groupId),
    ]),
    volumeIds: uniqueSorted(
      fromCanvas.filter(
        (id) => knownVolumeIds.has(id) || (!knownServiceIds.has(id) && !knownBucketIds.has(id)),
      ),
    ),
  };
};

const observe = Effect.fn(function* (input: {
  projectId: string;
  environmentId: string;
  groupId?: string;
  name?: string;
  volumeIds?: readonly string[];
}) {
  const { env, project } = yield* getObservation(input.environmentId, input.projectId);
  if (env === undefined || env.deletedAt != null) return undefined;
  const config = parseEnvironmentConfig(env.config);
  const fromConfig = matchConfigGroup(config, input);
  const fromProject = matchProjectGroup(projectGroups(project), input);
  const groupId = fromConfig?.groupId ?? fromProject?.id ?? input.groupId;
  if (groupId === undefined || groupId.length === 0) return undefined;

  const row = fromConfig?.row;
  const { serviceIds, bucketIds, volumeIds } = groupMembers({
    env,
    config,
    project,
    groupId,
    volumeIds: input.volumeIds,
  });

  const name = optionalString(row?.name ?? fromProject?.name) ?? input.name ?? "";
  if (fromConfig === undefined && fromProject === undefined) {
    if (serviceIds.length === 0 && bucketIds.length === 0 && volumeIds.length === 0) {
      return undefined;
    }
  }

  return {
    groupId,
    name,
    color: optionalString(row?.color ?? fromProject?.color),
    icon: optionalString(row?.icon ?? fromProject?.icon),
    collapsed: (row?.isCollapsed ?? fromProject?.isCollapsed) === true,
    config:
      row === undefined
        ? undefined
        : {
            name: optionalString(row.name),
            color: optionalString(row.color),
            icon: optionalString(row.icon),
            collapsed: row.isCollapsed === true,
          },
    serviceIds,
    volumeIds,
    bucketIds,
    observation: { env, project } satisfies Observation,
  } satisfies CloudGroup & { readonly observation: Observation };
});

const memberSourcesFromObservation = ({ env, project }: Observation, groupId: string) => {
  if (env === undefined) return undefined;
  const config = parseEnvironmentConfig(env.config);
  return {
    config: uniqueSorted([
      ...servicesForGroup(config, groupId),
      ...bucketsForGroup(config, groupId),
    ]),
    project: uniqueSorted([
      ...liveServicesForGroup(projectServices(project), groupId),
      ...liveBucketsForGroup(projectBuckets(project), groupId),
    ]),
    canvas: idsForGroup(parseCanvasGroupRefs(env.canvasGroupRefs), groupId),
  };
};

const memberSources = (
  environmentId: string,
  projectId: string,
  groupId: string,
  known?: Observation,
) =>
  known !== undefined
    ? Effect.succeed(memberSourcesFromObservation(known, groupId))
    : getObservation(environmentId, projectId).pipe(
        Effect.map((observation) => memberSourcesFromObservation(observation, groupId)),
        Effect.catchTag("RailwayNotFound", () => Effect.undefined),
      );

const waitUntilPresent = (input: {
  projectId: string;
  environmentId: string;
  name: string;
  color?: string;
  volumeIds?: readonly string[];
}) =>
  observe({
    projectId: input.projectId,
    environmentId: input.environmentId,
    name: input.name,
    volumeIds: input.volumeIds,
  }).pipe(
    Effect.repeat({
      until: (group) =>
        group !== undefined &&
        group.config !== undefined &&
        group.config.name === input.name &&
        group.config.color === optionalString(input.color) &&
        group.config.collapsed === false,
      times: 8,
      schedule: Schedule.spaced("2 seconds"),
    }),
  );

const waitUntilGone = (
  input: {
    projectId: string;
    environmentId: string;
    groupId: string;
    name: string;
  },
  times: 4 | 8 = 8,
) =>
  waitUntilDeleted(
    "Group",
    input.groupId,
    observe({
      projectId: input.projectId,
      environmentId: input.environmentId,
      groupId: input.groupId,
      name: input.name,
    }).pipe(Effect.map((group) => group === undefined)),
    times,
  );

/**
 * Applies a ChangeSet under `partial`. Railway refuses a whole-project
 * ChangeSet once the environment holds any named partial.
 */
const applyChangeSet = <E extends { readonly _tag: string } = never, R = never>(input: {
  environmentId: string;
  changes: ReadonlyArray<Record<string, unknown>>;
  commitMessage: string;
  partial: string;
  idempotent?: boolean;
  alreadyApplied?: Effect.Effect<boolean, E, R>;
}) =>
  // Hold the config lock across preview, apply and wait: Railway refuses a write
  // that races an applying ChangeSet.
  withEnvironmentConfigLock(
    input.environmentId,
    Effect.gen(function* () {
      const retryUnknown = input.idempotent === true || input.alreadyApplied !== undefined;
      let attempt = 0;
      const committed = yield* Effect.gen(function* () {
        if (attempt++ > 0 && input.alreadyApplied !== undefined && (yield* input.alreadyApplied)) {
          return { kind: "done" as const, diagnostics: [] as unknown[] };
        }
        const { partial } = input;
        const declared = input.changes.map((change) => change.address as string);
        const named = { partial, declared };
        const changeSet = { version: 1, changes: input.changes, diagnostics: [], ...named };
        const { configEtag } = yield* readConfigEtag(input.environmentId);
        const preview = yield* environmentPreviewChangeSet(input.environmentId, changeSet);
        if (Array.isArray(preview.diagnostics) && preview.diagnostics.length > 0) {
          return { kind: "done" as const, diagnostics: Array.from<unknown>(preview.diagnostics) };
        }
        const applied = yield* environmentApplyChangeSet({
          environmentId: input.environmentId,
          input:
            preview.changeSet !== null &&
            typeof preview.changeSet === "object" &&
            !Array.isArray(preview.changeSet)
              ? { ...preview.changeSet, ...named }
              : changeSet,
          commitMessage: input.commitMessage,
          baseConfigEtag: configEtag,
        });
        return { kind: "applied" as const, applied };
      }).pipe(
        Effect.retry({
          while: (error) =>
            error._tag === "RailwayStaleEnvironmentBase" ||
            (retryUnknown && isOutcomeUnknown(error)),
          schedule: Schedule.exponential("200 millis"),
          times: 4,
        }),
      );

      if (committed.kind === "done") return committed.diagnostics;
      const { applied } = committed;
      // Railway reports a failed apply through `status`, not an error. Poll outside
      // the retry loop so a dropped read-only poll never re-commits the write.
      const settled =
        applied.status !== "applying"
          ? applied
          : yield* environmentChangeSetApply(input.environmentId, applied.id).pipe(
              Effect.repeat({
                schedule: Schedule.spaced("5 seconds"),
                until: (result) => result.status !== "applying",
                times: 10,
              }),
            );
      const failed = settled.changes.filter((change) => change.status === "failed");
      const diagnostics = Array.isArray(settled.diagnostics) ? settled.diagnostics : [];
      if (
        !(settled.status === "applied" || settled.status === "staged") ||
        failed.length > 0 ||
        diagnostics.length > 0
      ) {
        return [
          ...diagnostics,
          {
            status: settled.status,
            failedChanges: failed.map((change) => change.summary ?? change.path ?? change.kind),
          },
        ];
      }
      return [];
    }),
  );

/**
 * A name-keyed `groups` entry in `environmentPatchCommit` is accepted but
 * creates no Group, so create it through the ChangeSet API as the CLI does.
 */
const createGroup = <E extends { readonly _tag: string } = never, R = never>(input: {
  environmentId: string;
  name: string;
  color?: string;
  alreadyApplied?: Effect.Effect<boolean, E, R>;
}) =>
  Effect.gen(function* () {
    const address = `group.${input.name}`;
    const partial = yield* ownership.ownPartial;
    const diagnostics = yield* applyChangeSet({
      environmentId: input.environmentId,
      partial,
      alreadyApplied: input.alreadyApplied,
      changes: [
        {
          kind: "resource.create",
          address,
          resource: {
            address,
            type: "group",
            name: input.name,
            ...(input.color !== undefined ? { color: input.color } : {}),
            isCollapsed: false,
          },
          path: `resources.${address}`,
          summary: `Create group ${input.name}`,
          severity: "safe",
          deployEffect: "none",
        },
      ],
      commitMessage: `Alchemy: create group ${input.name}`,
    }).pipe(
      Effect.catchIf(isOutcomeUnknown, (error) =>
        failNothingFound(error, "Railway.Group", input.name),
      ),
    );
    if (diagnostics.length > 0) {
      return yield* new GroupNotCreated({
        groupName: input.name,
        environmentId: input.environmentId,
        diagnostics,
      });
    }
  });

/**
 * The environment patch refuses a Volume `groupId` ("Unrecognized key"), so set
 * Volume groups through a ChangeSet `resource.update` on `volume.<name>`.
 */
const assignVolumes = (input: {
  environmentId: string;
  groupId: string;
  volumes: ReadonlyArray<{ volumeId: string; name: string; groupId: string | null }>;
}) =>
  Effect.gen(function* () {
    if (input.volumes.length === 0) return [];
    const targets: ReadonlyArray<ownership.OwnedTarget> = input.volumes.map((volume) => ({
      kind: "volume",
      environmentId: input.environmentId,
      id: volume.volumeId,
      name: volume.name,
    }));
    return yield* ownership.aroundPartialApply(input.environmentId, targets, (partial) =>
      applyChangeSet({
        environmentId: input.environmentId,
        partial,
        idempotent: true,
        changes: input.volumes.map((volume) => {
          const address = `volume.${volume.name}`;
          return {
            kind: "resource.update",
            address,
            resource: { address, type: "volume", name: volume.name, groupId: volume.groupId },
            path: `resources.${address}`,
            summary: `${volume.groupId === null ? "Ungroup" : "Group"} volume ${volume.name}`,
            severity: "safe",
            deployEffect: "none",
          };
        }),
        commitMessage: `Alchemy: update group ${input.groupId} volumes`,
      }),
    );
  });

const groupPatch = (input: {
  groupId: string;
  name: string;
  color?: string;
  icon?: string;
  collapsed: boolean;
  remove?: boolean;
}): Record<string, GroupConfig> => ({
  [input.groupId]: input.remove
    ? { isDeleted: true }
    : {
        name: input.name,
        ...(input.color !== undefined ? { color: input.color } : {}),
        ...(input.icon !== undefined ? { icon: input.icon } : {}),
        isCollapsed: input.collapsed,
      },
});

const servicePatch = (
  assignments: ReadonlyArray<{ serviceId: string; groupId: string | null }>,
): Record<string, { groupId: string | null }> => {
  const out: Record<string, { groupId: string | null }> = {};
  for (const row of assignments) {
    out[row.serviceId] = { groupId: row.groupId };
  }
  return out;
};

const bucketPatch = (
  assignments: ReadonlyArray<{ bucketId: string; groupId: string | null }>,
): Record<string, { groupId: string | null }> => {
  const out: Record<string, { groupId: string | null }> = {};
  for (const row of assignments) {
    out[row.bucketId] = { groupId: row.groupId };
  }
  return out;
};

const membershipPatch = (input: {
  groupId: string;
  name: string;
  color?: string;
  icon?: string;
  collapsed: boolean;
  remove?: boolean;
  services?: ReadonlyArray<{ serviceId: string; groupId: string | null }>;
  buckets?: ReadonlyArray<{ bucketId: string; groupId: string | null }>;
}): Record<string, unknown> => {
  const patch: Record<string, unknown> = { groups: groupPatch(input) };
  if (input.services !== undefined && input.services.length > 0) {
    patch.services = servicePatch(input.services);
  }
  if (input.buckets !== undefined && input.buckets.length > 0) {
    patch.buckets = bucketPatch(input.buckets);
  }
  return patch;
};

const fallbackGroup = (input: {
  groupId: string;
  name: string;
  color?: string;
  icon?: string;
  collapsed: boolean;
  serviceIds: readonly string[];
  volumeIds: readonly string[];
  bucketIds: readonly string[];
}): CloudGroup => ({
  groupId: input.groupId,
  name: input.name,
  color: input.color,
  icon: input.icon,
  collapsed: input.collapsed,
  serviceIds: uniqueSorted(input.serviceIds),
  volumeIds: uniqueSorted(input.volumeIds),
  bucketIds: uniqueSorted(input.bucketIds),
});

const deleteGroup = Effect.fn(function* (input: {
  readonly groupId: string;
  readonly environmentId: string;
  readonly projectId: string;
  readonly name: string;
  readonly volumeIds?: ReadonlyArray<string>;
  readonly checkOwnership?: boolean;
  readonly force?: boolean;
}) {
  const { groupId, environmentId, projectId, name, volumeIds, checkOwnership, force } = input;
  if (groupId.length === 0 || environmentId.length === 0) return;
  const sweep = Effect.fn(function* (waitTimes: 4 | 8) {
    const current = yield* observe({
      projectId,
      environmentId,
      groupId,
      name,
      volumeIds,
    });
    if (current === undefined) return;
    // Railway copies a Group's row into environments that are not forks of its own, and
    // lists the Group while any environment still holds it, so delete it from every
    // environment, checking claims in all before patching any.
    const environmentIds =
      projectId.length > 0 ? yield* projectEnvironmentIds({ projectId, environmentId }) : [];
    const projectServiceIds = projectServices(current.observation.project).map(
      (service) => service.id,
    );
    const projectBucketIds = projectBuckets(current.observation.project).map((bucket) => bucket.id);
    const scanFork = (
      otherId: string,
      env:
        | {
            readonly deletedAt: string | null;
            readonly config: unknown;
            readonly canvasGroupRefs: unknown;
          }
        | undefined,
    ) => {
      if (env === undefined || env.deletedAt != null) return undefined;
      const config = parseEnvironmentConfig(env.config);
      const referenced = idsForGroup(parseCanvasGroupRefs(env.canvasGroupRefs), groupId);
      const serviceIds = servicesForGroup(config, groupId);
      const bucketIds = bucketsForGroup(config, groupId);
      const knownServiceIds = new Set([
        ...serviceIds,
        ...projectServiceIds,
        ...Object.keys(config.services ?? {}),
      ]);
      const knownBucketIds = new Set([
        ...bucketIds,
        ...projectBucketIds,
        ...Object.keys(config.buckets ?? {}),
      ]);
      const forkVolumeIds = referenced.filter(
        (id) => !knownServiceIds.has(id) && !knownBucketIds.has(id),
      );
      const row = groupRow(config, groupId);
      if (
        row === undefined &&
        referenced.length === 0 &&
        serviceIds.length === 0 &&
        bucketIds.length === 0
      ) {
        return undefined;
      }
      return {
        environmentId: otherId,
        name: row?.name ?? undefined,
        serviceIds,
        bucketIds,
        volumeIds: forkVolumeIds,
      };
    };
    const scanned = yield* forEachEnvironment(
      environmentIds.filter((otherId) => otherId !== environmentId),
      (ids) => readEnvironmentsBatch(ids, projectId).pipe(Effect.map((read) => inOrder(ids, read))),
      (otherId, env) => Effect.succeed(scanFork(otherId, env)),
      (otherId) =>
        readEnvironment(otherId, projectId).pipe(
          Effect.catchTag("RailwayNotFound", () => Effect.undefined),
          Effect.map((env) => scanFork(otherId, env)),
        ),
    );
    const forks = scanned.filter((fork) => fork !== undefined);
    if (checkOwnership) {
      yield* ownership.beforeWriteToObjects(
        memberTargets(
          projectId,
          environmentId,
          current.serviceIds,
          current.bucketIds,
          current.volumeIds,
          current.observation,
        ),
        { force, requireClaim: false },
      );
      yield* Effect.forEach(
        forks,
        (fork) =>
          ownership.beforeWriteToObjects(
            memberTargets(
              projectId,
              fork.environmentId,
              fork.serviceIds,
              fork.bucketIds,
              fork.volumeIds,
              { project: current.observation.project },
            ).pipe(
              Effect.map((members): ReadonlyArray<ownership.OwnedTarget> => [
                {
                  kind: "group",
                  environmentId: fork.environmentId,
                  name: fork.name ?? name,
                  id: groupId,
                },
                ...members,
              ]),
            ),
            { force, requireClaim: false },
          ),
        { concurrency: 4, discard: true },
      );
    }
    yield* waitForPatches(environmentId);
    yield* commitPatch({
      environmentId,
      commitMessage: `Alchemy: delete group ${name}`,
      patch: membershipPatch({
        groupId,
        name,
        collapsed: false,
        remove: true,
        services: current.serviceIds.map((serviceId) => ({ serviceId, groupId: null })),
        buckets: current.bucketIds.map((bucketId) => ({ bucketId, groupId: null })),
      }),
    }).pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed("")));
    const stillListed =
      forks.length > 0 &&
      (projectId.length === 0 ||
        (yield* fetchProjectGroups(projectId, groupSelection).pipe(
          Effect.map((groups) => groups.some((group) => group.id === groupId)),
          Effect.catchTag("RailwayNotFound", () => Effect.succeed(false)),
        )));
    if (stillListed) {
      for (const fork of forks) {
        yield* commitPatch({
          environmentId: fork.environmentId,
          commitMessage: `Alchemy: delete group ${name}`,
          patch: membershipPatch({
            groupId,
            name,
            collapsed: false,
            remove: true,
            services: fork.serviceIds.map((serviceId) => ({ serviceId, groupId: null })),
            buckets: fork.bucketIds.map((bucketId) => ({ bucketId, groupId: null })),
          }),
        }).pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed("")));
      }
    }
    if (projectId.length > 0) {
      yield* waitUntilGone({ projectId, environmentId, groupId, name }, waitTimes);
    }
  });
  yield* sweep(4).pipe(Effect.catchTag("Railway.ResourceDeletionPending", () => sweep(8)));
});

export const GroupProvider = () =>
  Provider.succeed(Group, {
    stables: ["groupId", "projectId", "environmentId"],
    nuke: { dependsOn: ["Railway.Project", "Railway.Environment"] },

    diff: Effect.fn(function* ({ news, output }) {
      if (news === undefined || output === undefined) return undefined;
      if (placementChanged(news, output)) {
        // Railway lists Groups across environments, so a replacement keeping the name
        // would take over the old Group.
        const name = "name" in news ? news.name : undefined;
        return {
          action: "replace" as const,
          deleteFirst:
            name !== undefined &&
            (!isResolved(name) || (name.trim().length > 0 && name.trim() === output.name)),
        };
      }
      return undefined;
    }),

    read: Effect.fn(function* ({ id, olds, output, previous }) {
      const projectId =
        output?.projectId ?? (olds !== undefined ? projectIdOf(olds.project) : undefined);
      const environmentId =
        output?.environmentId ??
        (olds !== undefined
          ? (environmentIdOf(olds.environment) ?? environmentIdOf(olds.project))
          : undefined);
      if (projectId === undefined || environmentId === undefined) {
        return undefined;
      }
      const name = yield* resolveName(id, olds?.name, output?.name);
      const desired = membersOf((olds?.resources as readonly GroupMember[] | undefined) ?? []);
      const found = yield* observe({
        projectId,
        environmentId,
        groupId: output?.groupId,
        name,
        volumeIds: output?.volumeIds ?? desired.volumeIds,
      });
      if (found === undefined) return undefined;
      const attrs = toAttrs(found, { projectId, environmentId });
      if (output !== undefined) return attrs;
      const judged = yield* ownership.judgeFound(
        { kind: "group", environmentId, name: found.name, id: found.groupId },
        attrs,
      );
      if (judged !== undefined) return judged;
      if (previous?.groupId === found.groupId) {
        return undefined;
      }
      return olds?.name === undefined && matchesAlchemyPhysicalName(found.name)
        ? attrs
        : Unowned(attrs);
    }),

    list: () =>
      listInOwnedProjects(
        "group",
        ({ project, environmentIds, owns }) =>
          Effect.gen(function* () {
            const live = yield* getProject(project.projectId);
            const groups = projectGroups(live).filter(
              (group) => group.name != null && owns("group", { id: group.id, name: group.name }),
            );
            if (groups.length === 0) return [];
            const scanned = yield* forEachEnvironment(
              environmentIds,
              (ids) =>
                readFullEnvironmentsBatch(ids, project.projectId).pipe(
                  Effect.map((read) => inOrder(ids, read)),
                ),
              (environmentId, read) =>
                completeEnvironment(environmentId, project.projectId, read).pipe(
                  Effect.map((env) => ({ environmentId, env })),
                ),
              (environmentId) =>
                getEnvironment(environmentId, project.projectId).pipe(
                  Effect.map((env) => ({ environmentId, env })),
                ),
            );
            const environments = scanned.flatMap(({ environmentId, env }) =>
              env === undefined || env.deletedAt != null
                ? []
                : [{ environmentId, env, config: parseEnvironmentConfig(env.config) }],
            );
            // Railway copies a Group into every environment's config, so prefer the
            // environments that hold its members.
            return groups.flatMap((group) => {
              const name = group.name ?? "";
              const ownedEnvironments = environments.filter((scope) =>
                owns("group", { id: group.id, name }, scope.environmentId),
              );
              if (ownedEnvironments.length === 0) return [];
              const holders = ownedEnvironments.filter(
                (scope) => groupRow(scope.config, group.id) !== undefined,
              );
              const withMembers = holders.filter(
                (scope) =>
                  servicesForGroup(scope.config, group.id).length > 0 ||
                  bucketsForGroup(scope.config, group.id).length > 0 ||
                  idsForGroup(parseCanvasGroupRefs(scope.env.canvasGroupRefs), group.id).length > 0,
              );
              const scopes =
                withMembers.length > 0
                  ? withMembers
                  : holders.length > 0
                    ? holders
                    : ownedEnvironments;
              const base = {
                groupId: group.id,
                name,
                color: group.color ?? undefined,
                icon: group.icon ?? undefined,
                collapsed: group.isCollapsed === true,
              };
              return scopes.map((scope) =>
                toAttrs(
                  {
                    ...base,
                    ...groupMembers({
                      env: scope.env,
                      config: scope.config,
                      project: live,
                      groupId: group.id,
                    }),
                  },
                  { projectId: project.projectId, environmentId: scope.environmentId },
                ),
              );
            });
          }),
        (row) => `${row.groupId}:${row.environmentId}`,
      ),

    reconcile: Effect.fn(function* ({ id, fqn, news, olds, output }) {
      const props = news;
      const projectId = projectIdOf(props.project) ?? output?.projectId;
      if (projectId === undefined) {
        return yield* new GroupProjectRequired({
          message: "Group requires a resolved Railway.Project",
        });
      }
      const environmentId =
        environmentIdOf(props.environment) ??
        environmentIdOf(props.project) ??
        output?.environmentId;
      if (environmentId === undefined) {
        return yield* new GroupEnvironmentRequired({
          message:
            "Group requires a Railway environment (pass environment or a Project with environmentId)",
        });
      }
      const name = yield* resolveName(id, props.name, output?.name);
      const owned = { kind: "group", environmentId, name, creator: { fqn } } as const;
      const reconcile = { output, olds };
      const desired = membersOf(props.resources as readonly GroupMember[]);
      const checkMemberOwnership = (
        serviceIds: ReadonlyArray<string>,
        bucketIds: ReadonlyArray<string>,
        volumeIds: ReadonlyArray<string>,
        known?: { readonly project?: ProjectResponse; readonly env?: EnvironmentResponse },
      ) =>
        ownership.beforeWriteToObjects(
          memberTargets(projectId, environmentId, serviceIds, bucketIds, volumeIds, known),
          {},
        );
      const propColor = optionalString(props.color);
      const propIcon = optionalString(props.icon);

      const applyGroupChanges = <E, R>(input: {
        readonly before: CloudGroup;
        readonly desiredColor: string | undefined;
        readonly desiredIcon: string | undefined;
        readonly collapsed: boolean;
        readonly patchChanged: boolean;
        readonly volumesChanged: boolean;
        readonly sendPatch: Effect.Effect<string, E, R>;
        readonly runPatch: boolean;
      }) =>
        Effect.gen(function* () {
          const {
            before,
            desiredColor,
            desiredIcon,
            collapsed,
            patchChanged,
            volumesChanged,
            sendPatch,
            runPatch,
          } = input;
          const groupId = before.groupId;
          if (runPatch && patchChanged) {
            yield* sendPatch;
          }
          if (volumesChanged) {
            const env =
              before.observation?.env ?? (yield* getEnvironment(environmentId, projectId));
            const volumeNames = new Map(
              (env?.volumeInstances ?? [])
                .filter((node) => node.deletedAt == null && node.state !== "DELETED")
                .map((node) => [node.volumeId, node.volume.name] as const),
            );
            const join = desired.volumeIds.filter(
              (volumeId) => !before.volumeIds.includes(volumeId),
            );
            const leave = before.volumeIds.filter(
              (volumeId) => !desired.volumeIds.includes(volumeId),
            );
            const missingVolumes = join.filter((volumeId) => !volumeNames.has(volumeId));
            if (missingVolumes.length > 0) {
              return yield* new GroupMembersNotApplied({
                groupId,
                environmentId,
                missing: missingVolumes,
                extra: [],
              });
            }
            const volumes = [
              ...join.map((volumeId) => ({ volumeId, groupId: groupId as string | null })),
              ...leave.map((volumeId) => ({ volumeId, groupId: null })),
            ].flatMap((volume) => {
              const volumeName = volumeNames.get(volume.volumeId);
              return volumeName === undefined ? [] : [{ ...volume, name: volumeName }];
            });
            const diagnostics = yield* assignVolumes({ environmentId, groupId, volumes });
            if (diagnostics.length > 0) {
              return yield* new GroupMembersNotApplied({
                groupId,
                environmentId,
                missing: join,
                extra: leave,
                diagnostics,
              });
            }
          }
          // Railway accepts a patch naming a resource it lacks and drops that member, and
          // its config read can lag the write.
          const membersApplied = (group: CloudGroup) =>
            sameIds(group.serviceIds, desired.serviceIds) &&
            sameIds(group.bucketIds, desired.bucketIds) &&
            sameIds(group.volumeIds, desired.volumeIds);
          const configApplied = (group: CloudGroup) =>
            !patchChanged ||
            (group.config !== undefined &&
              group.config.name === name &&
              group.config.color === desiredColor &&
              group.config.icon === desiredIcon &&
              group.config.collapsed === collapsed);
          const settle = observe({
            projectId,
            environmentId,
            groupId,
            name,
            volumeIds: desired.volumeIds,
          }).pipe(
            Effect.repeat({
              until: (group) =>
                group !== undefined && membersApplied(group) && configApplied(group),
              times: 10,
              schedule: Schedule.spaced("3 seconds"),
            }),
          );
          let settled = yield* settle;
          const patchCanStillApply = (group: CloudGroup) =>
            Effect.gen(function* () {
              const project = group.observation?.project ?? (yield* getProject(projectId));
              const known = new Set([
                ...projectServices(project)
                  .filter((service) => service.deletedAt == null)
                  .map((service) => service.id),
                ...projectBuckets(project).map((bucket) => bucket.id),
              ]);
              const notJoined = (wanted: readonly string[], seen: readonly string[]) =>
                wanted.some((id) => !seen.includes(id) && known.has(id));
              const notLeft = (wanted: readonly string[], seen: readonly string[]) =>
                seen.some((id) => !wanted.includes(id));
              return (
                notJoined(desired.serviceIds, group.serviceIds) ||
                notJoined(desired.bucketIds, group.bucketIds) ||
                notLeft(desired.serviceIds, group.serviceIds) ||
                notLeft(desired.bucketIds, group.bucketIds)
              );
            });
          // Railway sometimes accepts a membership patch and leaves a member where it was,
          // so resend the membership patch.
          if (
            patchChanged &&
            (settled === undefined || !membersApplied(settled) || !configApplied(settled)) &&
            (settled === undefined ||
              !configApplied(settled) ||
              (yield* patchCanStillApply(settled)))
          ) {
            yield* Effect.logWarning(
              `Railway: group ${groupId} in environment ${environmentId} does not show its new members yet; sending the membership patch again`,
            );
            yield* sendPatch;
            settled = yield* settle;
          }
          const seen = [
            ...(settled?.serviceIds ?? []),
            ...(settled?.bucketIds ?? []),
            ...(settled?.volumeIds ?? []),
          ];
          const wanted = [...desired.serviceIds, ...desired.bucketIds, ...desired.volumeIds];
          if (settled === undefined || !membersApplied(settled)) {
            const sources = yield* memberSources(
              environmentId,
              projectId,
              groupId,
              settled?.observation,
            );
            return yield* new GroupMembersNotApplied({
              groupId,
              environmentId,
              missing: wanted.filter((id) => !seen.includes(id)),
              extra: seen.filter((id) => !wanted.includes(id)),
              sources,
            });
          }
          return settled;
        });

      const applyState = yield* ownership.withCreateClaim(
        { ...owned, id: output?.groupId },
        reconcile,
      )(
        Effect.gen(function* () {
          let found = yield* observe({
            projectId,
            environmentId,
            groupId: output?.groupId,
            name,
            volumeIds: desired.volumeIds,
          });
          const createdNow = found === undefined;
          if (found !== undefined) {
            if (output?.groupId === undefined) {
              yield* resolveRacedCreate(
                { id: found.groupId },
                {
                  target: { ...owned, id: found.groupId },
                  generated: props.name === undefined,
                  resourceType: "Railway.Group",
                  logicalId: id,
                  reconcile,
                },
              );
            }
          } else {
            yield* checkMemberOwnership(desired.serviceIds, desired.bucketIds, desired.volumeIds);
            yield* createGroup({
              environmentId,
              name,
              color: propColor,
              ...(props.name === undefined
                ? {
                    alreadyApplied: waitForPatches(environmentId).pipe(
                      Effect.andThen(observe({ projectId, environmentId, name })),
                      Effect.map((group) => group !== undefined),
                    ),
                  }
                : {}),
            });
            const created = yield* waitUntilPresent({
              projectId,
              environmentId,
              name,
              color: propColor,
              volumeIds: desired.volumeIds,
            });
            if (created === undefined) {
              return yield* new GroupNotCreated({
                groupName: name,
                environmentId,
                diagnostics: [],
              });
            }
            found = created;
          }

          const desiredColor = propColor ?? found.color;
          const desiredIcon = propIcon ?? found.icon;
          const collapsed = props.collapsed ?? found.collapsed;
          const nameChanged = found.name !== name || found.config?.name !== name;
          const colorChanged =
            propColor !== undefined &&
            (propColor !== found.color || propColor !== found.config?.color);
          const iconChanged =
            propIcon !== undefined && (propIcon !== found.icon || propIcon !== found.config?.icon);
          const collapsedChanged =
            props.collapsed !== undefined &&
            (collapsed !== found.collapsed || collapsed !== found.config?.collapsed);
          const servicesChanged = !sameIds(found.serviceIds, desired.serviceIds);
          const bucketsChanged = !sameIds(found.bucketIds, desired.bucketIds);
          const volumesChanged = !sameIds(found.volumeIds, desired.volumeIds);
          const patchChanged =
            nameChanged ||
            colorChanged ||
            iconChanged ||
            collapsedChanged ||
            servicesChanged ||
            bucketsChanged;
          const services = [
            ...desired.serviceIds
              .filter((serviceId) => !found.serviceIds.includes(serviceId))
              .map((serviceId) => ({ serviceId, groupId: found.groupId })),
            ...found.serviceIds
              .filter((serviceId) => !desired.serviceIds.includes(serviceId))
              .map((serviceId) => ({ serviceId, groupId: null })),
          ];
          const buckets = [
            ...desired.bucketIds
              .filter((bucketId) => !found.bucketIds.includes(bucketId))
              .map((bucketId) => ({ bucketId, groupId: found.groupId })),
            ...found.bucketIds
              .filter((bucketId) => !desired.bucketIds.includes(bucketId))
              .map((bucketId) => ({ bucketId, groupId: null })),
          ];
          const sendPatch = commitPatch({
            environmentId,
            commitMessage: `Alchemy: update group ${name}`,
            patch: membershipPatch({
              groupId: found.groupId,
              name,
              color: desiredColor,
              icon: desiredIcon,
              collapsed,
              services,
              buckets,
            }),
          });
          const changedVolumeIds = [
            ...desired.volumeIds.filter((volumeId) => !found.volumeIds.includes(volumeId)),
            ...found.volumeIds.filter((volumeId) => !desired.volumeIds.includes(volumeId)),
          ];
          let settled: CloudGroup = found;
          if (createdNow && (patchChanged || volumesChanged)) {
            const groupId = found.groupId;
            settled = yield* applyGroupChanges({
              before: found,
              desiredColor,
              desiredIcon,
              collapsed,
              patchChanged,
              volumesChanged,
              sendPatch,
              runPatch: true,
            }).pipe(
              Effect.onExit((exit) =>
                Exit.isSuccess(exit)
                  ? Effect.void
                  : Effect.uninterruptible(
                      deleteGroup({
                        groupId,
                        environmentId,
                        projectId,
                        name,
                        volumeIds: desired.volumeIds,
                      }).pipe(
                        Effect.catchCause((cause) =>
                          Effect.logWarning(
                            `Failed to roll back orphan Railway group ${groupId} in environment ${environmentId}`,
                            cause,
                          ),
                        ),
                      ),
                    ),
              ),
            );
          } else if (!createdNow && (patchChanged || volumesChanged)) {
            if (patchChanged) {
              if (found.name.length > 0 && found.name !== name) {
                yield* ownership.beforeRename(
                  { ...owned, name: found.name, id: found.groupId },
                  reconcile,
                );
              }
              if (
                found.config?.name !== undefined &&
                found.config.name.length > 0 &&
                found.config.name !== name &&
                found.config.name !== found.name
              ) {
                yield* ownership.beforeRename(
                  { ...owned, name: found.config.name, id: found.groupId },
                  reconcile,
                );
              }
            }
            yield* checkMemberOwnership(
              services.map((service) => service.serviceId),
              buckets.map((bucket) => bucket.bucketId),
              changedVolumeIds,
              found.observation,
            );
            if (patchChanged) {
              yield* sendPatch;
            }
          }
          return {
            current: settled,
            createdNow,
            previousNames: createdNow ? [] : [found.name, found.config?.name],
            desiredColor,
            desiredIcon,
            collapsed,
            patchChanged,
            volumesChanged,
            sendPatch,
          };
        }),
      );
      let current: CloudGroup = applyState.current;
      yield* ownership.afterCreate({ ...owned, id: output?.groupId }, current.groupId, reconcile);
      const {
        createdNow,
        desiredColor,
        desiredIcon,
        collapsed,
        patchChanged,
        volumesChanged,
        sendPatch,
      } = applyState;
      if (!createdNow && (patchChanged || volumesChanged)) {
        current = yield* applyGroupChanges({
          before: current,
          desiredColor,
          desiredIcon,
          collapsed,
          patchChanged,
          volumesChanged,
          sendPatch,
          runPatch: false,
        });
      }
      const attrs = toAttrs(
        fallbackGroup({
          groupId: current.groupId,
          name: current.name || name,
          color: current.color,
          icon: current.icon,
          collapsed: current.collapsed,
          serviceIds: current.serviceIds,
          volumeIds: current.volumeIds,
          bucketIds: current.bucketIds,
        }),
        { projectId, environmentId },
      );
      yield* ownership.releasePreviousNames(owned, [
        ...applyState.previousNames,
        output !== undefined && output.groupId.length > 0 ? output.name : undefined,
      ]);
      return attrs;
    }),

    delete: Effect.fn(function* ({ output, force }) {
      const groupId = output.groupId;
      const environmentId = output.environmentId;
      const projectId = output.projectId;
      if (groupId.length === 0 || environmentId.length === 0) return;
      const owned = { kind: "group", environmentId, name: output.name, id: groupId } as const;
      yield* ownership.beforeDelete(owned, {
        force,
        isGone: observe({
          projectId,
          environmentId,
          groupId,
          name: output.name,
        }).pipe(Effect.map((group) => group === undefined)),
      });
      yield* deleteGroup({
        groupId,
        environmentId,
        projectId,
        name: output.name,
        volumeIds: output.volumeIds,
        checkOwnership: true,
        force,
      });
      yield* ownership.afterDelete(owned, { force });
    }),
  });

import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  Railway,
  type VolumeCreateInput,
  type VolumeInstance,
  type VolumeState,
} from "@distilled.cloud/railway";
import { Unowned, stripUnowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import {
  collect,
  environmentVolumes,
  projectEnvironments,
  volumeInstancesIn,
  environmentIdOf,
  idOf,
  projectIdOf,
} from "./GraphQL.ts";
import { RailwayClientState } from "./internal/clientState.ts";
import { deleteVolumeIfOrphaned, deleteVolumeInEnvironment } from "./internal/environmentVolume.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { refuseRacedCreate, resolveRacedCreate } from "./internal/racedCreate.ts";
import { createRailwayName, matchesAlchemyPhysicalName, optionalRailwayName } from "./Metadata.ts";
import { assertSingleReplica, MultipleVolumes } from "./MountVolume.ts";
import { listInOwnedProjects, type Project, type ProjectRef } from "./Project.ts";
import type { Providers } from "./Providers.ts";
import { readServiceReplicas } from "./ServiceRegion.ts";
import { retryVolumeCreateRateLimit } from "./transient.ts";

const volumeFields = <E>(instance: Query<VolumeInstance, E>) => ({
  id: instance.id,
  volumeId: instance.volumeId,
  environmentId: instance.environmentId,
  serviceId: instance.serviceId,
  deletedAt: instance.deletedAt,
  isPendingDeletion: instance.isPendingDeletion,
  state: instance.state,
  mountPath: instance.mountPath,
  volume: {
    id: instance.volume.id,
    name: instance.volume.name,
    projectId: instance.volume.projectId,
  },
  region: instance.region,
  sizeMB: instance.sizeMB,
  createdAt: instance.createdAt,
});
type CloudInstance = UnwrapPlan<ReturnType<typeof volumeFields>>;

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Project(...)` and `Project(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

/**
 * Environment identity a Volume is deployed into. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`,
 * or an `{ environmentId }` stub.
 */
export type VolumeEnvironment = { readonly environmentId: string };

/**
 * Service identity a Volume can attach to at create time. Accepts a
 * `Railway.Service` or a `{ serviceId }` stub. Subsequent attach is
 * `MountVolume` — omit `service` to leave the volume disconnected.
 */
export type VolumeService = { readonly serviceId: string };

export interface VolumeProps {
  /**
   * Parent Railway Project, or a {@link ProjectRef} (`{ projectId, environmentId }`)
   * for a project made outside this stack. Changing it replaces the Volume and
   * deletes its data.
   */
  project: Ref<Project | ProjectRef>;
  /**
   * Environment to deploy the volume instance into. Accepts a
   * `Railway.Project` (primary environment), a `Railway.Environment`, or
   * `{ environmentId }`. Changing it replaces the Volume and deletes its data.
   *
   * @default the project's primary environment, or the supplied `ProjectRef.environmentId`
   */
  environment?: Ref<VolumeEnvironment>;
  /**
   * Path in the container to mount the volume. Updates in place via
   * `volumeInstanceUpdate`.
   */
  mountPath: string;
  /**
   * Existing Railway volume id to adopt into this stack (for example from the
   * Railway dashboard or `railway config pull`). Pass a static string id.
   * Passing `volumeId` is explicit consent to take over an existing unclaimed
   * volume on first deploy (without needing `--adopt`), keeping its id, data,
   * and existing name unless `name` is also passed. Fails with
   * {@link AdoptedVolumeNotFound} if no volume with that id exists in the
   * target project and environment. Changing `volumeId` to a different id
   * replaces the Volume (keep the previous volume with `RemovalPolicy.retain()`).
   */
  volumeId?: string;
  /**
   * Physical volume name (unique per project). When omitted, a new Volume gets
   * a unique generated name and an adopted Volume keeps its existing name on
   * Railway. When set on first deploy with `--adopt` or `adopt(true)`, matches
   * an existing volume of that name in the target environment (or renames the
   * volume matched by `volumeId`). Changing `name` updates the Volume in place
   * via `volumeUpdate`. Removing `name` on a later deploy keeps the Volume's
   * existing name.
   *
   * @default a unique generated name (or the existing name when adopting)
   */
  name?: string;
  /**
   * Region for the volume instance, such as `us-west2`. When omitted on a
   * mounted volume whose service is pinned to a single region, Alchemy
   * inherits that service's region; otherwise Railway's workspace default is
   * used. A mounted Volume moves with its Service, so give the Service the
   * same region. On an unmounted Volume a change fails with
   * `Railway.VolumeRegionImmutable`.
   *
   * @default Service's pinned region when mounted, otherwise Railway's workspace default
   */
  region?: string;
  /**
   * Service to attach the volume to. If omitted, the volume is
   * disconnected — attach later with MountVolume. Accepts a
   * `Railway.Service` or `{ serviceId }`. Updating it attaches or moves
   * the volume in place. Removing it does not detach the volume.
   */
  service?: Ref<VolumeService>;
  /**
   * Requested size in megabytes.
   *
   * Railway creates every Volume at the plan's default size and the public API
   * cannot grow it, so a size within the plan is only recorded. A size above the
   * plan's maximum fails with `Railway.VolumeSizeOverPlanLimit`.
   */
  sizeMB?: number;
}

export type Volume = Resource<
  "Railway.Volume",
  VolumeProps,
  {
    /** Railway volume id. */
    volumeId: string;
    /** Volume instance id in the target environment. */
    volumeInstanceId: string;
    /** Physical volume name (unique per project). */
    name: string;
    /** Parent Railway project id. */
    projectId: string;
    /** Environment the instance is deployed in. */
    environmentId: string;
    /** Mount path in the container. */
    mountPath: string;
    /** Region the instance lives in, if Railway reported one. */
    region: string | undefined;
    /**
     * Service this Volume attaches through `service`. A `MountVolume` attach is not
     * reported here.
     */
    serviceId: string | undefined;
    /** Observed instance state (`READY`, `UPDATING`, …). */
    state: VolumeState | undefined;
    /**
     * Observed provisioned size in MB. Railway picks this from the
     * workspace plan; the public create/update APIs cannot set it.
     */
    sizeMB: number;
    /** RFC3339 creation timestamp. */
    createdAt: string;
  },
  never,
  Providers,
  VolumeLookup
>;

/**
 * Props for {@link Volume.lookup}: find a volume this stack
 * doesn't manage by its project, environment and id.
 */
export interface VolumeLookup {
  /** Railway project id. */
  projectId: string;
  /** Railway environment id. */
  environmentId: string;
  /** Railway volume id. */
  volumeId: string;
}

const resolveVolumeProps = (
  props: VolumeProps | Effect.Effect<VolumeProps, never, Providers>,
): Effect.Effect<VolumeProps, never, Providers> =>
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
          ? yield* resolved.environment as Effect.Effect<VolumeEnvironment, never, Providers>
          : resolved.environment;
    const service =
      resolved.service === undefined
        ? undefined
        : Effect.isEffect(resolved.service)
          ? yield* resolved.service as Effect.Effect<VolumeService, never, Providers>
          : resolved.service;
    return { ...resolved, project, environment, service };
  });

const VolumeResource = Resource<Volume>("Railway.Volume");

/**
 * A Railway.Volume is block disk in a Project. Create it disconnected
 * (no `service`) and attach later with `MountVolume`, or pass `service`
 * to attach at create time.
 *
 * Railway has no labels. Ownership is stamped into the volume name via
 * `createPhysicalName`. `name` and `mountPath` update in place, and so does
 * `region` on a mounted Volume. Changing `project` or `environment` replaces
 * it.
 *
 * @see https://docs.railway.com/guides/volumes
 * @see https://docs.railway.com/integrations/api/manage-volumes
 *
 * ### Create a Volume
 * Pass a Project and a mount path. Alchemy generates a unique name.
 * The volume is disconnected until you attach a Service.
 *
 * **Example:** Disconnected volume
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const data = yield* Railway.Volume("Data", {
 *   project: site,
 *   mountPath: "/data",
 * });
 * ```
 *
 * :::caution[A deleted Volume holds its name for 48 hours]
 * Railway keeps a deleted volume, and its name, for 48 hours. A Volume
 * deployed again under the same logical ID in that time fails with
 * {@link VolumeNamePendingDeletion}, which says when the name is free.
 * :::
 *
 * :::caution[Changing `project` replaces the Volume]
 * The Volume is created empty in the new Project and the old one is deleted
 * with its data. Its {@link VolumeBackup}s are replaced too, so no snapshot
 * keeps a copy. Copy the data elsewhere first.
 * :::
 *
 * :::note
 * Prefer omitting `name` in tests and CI so names stay unique and
 * reclaimable.
 * :::
 *
 * ### A stable name
 * Pass `name` when you want a stable volume name. Changing it later
 * renames the volume in place. The volume ID, its instance and its data
 * are kept.
 *
 * **Example:** Explicit name
 * ```typescript
 * const data = yield* Railway.Volume("Data", {
 *   project: site,
 *   name: "uploads",
 *   mountPath: "/data",
 * });
 * ```
 *
 * ### Mount path
 * `mountPath` is the path in the container. Updating it is in place.
 *
 * **Example:** Update the mount path
 * ```typescript
 * const data = yield* Railway.Volume("Data", {
 *   project: site,
 *   mountPath: "/app/data",
 * });
 * ```
 *
 * ### Environment
 * Defaults to the Project's primary environment. Pass a
 * `Railway.Environment` (or `{ environmentId }`) to target another one.
 *
 * **Example:** Extra environment
 * ```typescript
 * const staging = yield* Railway.Environment("Staging", { project: site });
 * const data = yield* Railway.Volume("StagingData", {
 *   project: site,
 *   environment: staging,
 *   mountPath: "/data",
 * });
 * ```
 *
 * :::caution[Changing `environment` replaces the Volume]
 * The Volume is created empty in the new environment and the old one is
 * deleted with its data. Its {@link VolumeBackup}s are replaced too, so no
 * snapshot keeps a copy. Copy the data elsewhere first.
 * :::
 *
 * :::note[A fork keeps its copy]
 * A fork of the environment (`sourceEnvironmentId`, or a pull request
 * environment) holds the same volume. Deleting the Volume removes only its own
 * environment's instance, and the fork keeps its data.
 * :::
 *
 * ### Region
 * When `region` is omitted on a mounted Volume whose Service is pinned to a
 * single region, Alchemy inherits that Service's region; otherwise Railway
 * defaults to the workspace default.
 *
 * **Example:** Pin a region
 * ```typescript
 * const data = yield* Railway.Volume("Data", {
 *   project: site,
 *   mountPath: "/data",
 *   region: "us-west2",
 * });
 * ```
 *
 * :::note[A mounted Volume moves with its Service]
 * For a Volume attached through `service`, give the Volume and the Service the
 * same new `region` and Railway migrates the data in one deploy. For a Volume
 * mounted with `MountVolume`, the Service depends on the Volume, so either
 * omit `region` on the Volume (and let `Service.region` move both in one
 * deploy) or move `Service.region` first and update `Volume.region` on the
 * following deploy. A Volume region that differs from its Service's fails with
 * `Railway.VolumeRegionNotApplied`, and a migration still running after the
 * wait fails with `Railway.VolumePending`.
 * :::
 *
 * :::caution[An unmounted Volume cannot change region]
 * Railway cannot move a Volume no Service mounts, so the deploy fails with
 * `Railway.VolumeRegionImmutable`. Mount it first, or keep its region.
 * :::
 *
 * ### Size
 * `sizeMB` on attributes is the observed plan default. Railway's public
 * API cannot set or grow a Volume's size. A `sizeMB` above the plan's maximum
 * fails with `Railway.VolumeSizeOverPlanLimit` before anything is created.
 *
 * **Example:** Read the plan-default size
 * ```typescript
 * const data = yield* Railway.Volume("Data", {
 *   project: site,
 *   mountPath: "/data",
 * });
 * // data.sizeMB is the plan default (e.g. 5120 on Hobby)
 * ```
 *
 * ### Attach to a Service
 * Pass `service` to attach at create time. Omit it and attach later with
 * `MountVolume`. One volume per service.
 *
 * **Example:** Create-time attach
 * ```typescript
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 * });
 * const data = yield* Railway.Volume("Data", {
 *   project: site,
 *   mountPath: "/data",
 *   service: api,
 * });
 * ```
 *
 * :::caution[One volume per service]
 * A second volume on the same Service fails with
 * `Railway.MultipleVolumes`. Railway does not give each replica its
 * own disk.
 * :::
 *
 * ### Backups
 * Snapshot a mounted volume with {@link VolumeBackup}. `restoreVolumeBackup`
 * restores into a new volume and redeploys the Service onto it.
 *
 * **Example:** Manual snapshot
 * ```typescript
 * const snap = yield* Railway.VolumeBackup("Nightly", { volume: data });
 * ```
 *
 * ### Protecting the data
 * Moving a Volume to another project or environment replaces it, and the old
 * one is deleted with its data. `RemovalPolicy.protect()` (from
 * `alchemy/RemovalPolicy`) fails any plan that would replace or delete it.
 * `RemovalPolicy.retain()` keeps the volume on Railway when the stack stops
 * managing it.
 *
 * **Example:** Protect it in production
 * ```typescript
 * const data = yield* Railway.Volume("Data", { project: site, mountPath: "/data" }).pipe(
 *   RemovalPolicy.protect(stack.stage === "prod"),
 * );
 * ```
 *
 * **Example:** Keep it when it leaves the stack
 * ```typescript
 * const data = yield* Railway.Volume("Data", { project: site, mountPath: "/data" }).pipe(
 *   RemovalPolicy.retain(),
 * );
 * ```
 *
 * ### Module-scope declarations
 * Declare the Project once. Pass it into every child. Resource-valued
 * props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope Volume
 * ```typescript
 * // src/data.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Data = Railway.Volume("Data", {
 *   project: Site,
 *   mountPath: "/data",
 * });
 * ```
 *
 * ### Railway Infrastructure as Code ownership <!-- api-prose -->
 * Alchemy claims the Volume at `volume.<name>` under this stage's named
 * partial, `alchemy-<stack>-<stage>-<hash>`, so `railway config apply`
 * leaves it alone. An address another partial claims fails with
 * `Railway.OwnershipConflict`, and an existing Volume with no state under
 * a foreign claim is taken over only with `--adopt`, which also moves the
 * claim to this stage (passing `volumeId` consents to adopting unclaimed
 * dashboard volumes without `--adopt`, while a volume claimed by another
 * Railway IaC partial still requires `--adopt`). The claim shows in
 * `railway config partials list`. Destroy releases it. Releasing needs
 * environment `ADMIN`: without it the claim stays, and the destroy logs the
 * `railway config partials release` command an admin can run.
 *
 * ### Adopting an existing volume
 * Pass `volumeId` to bring an unclaimed volume created in the Railway
 * dashboard or `railway config pull` under Alchemy management so
 * `MountVolume` can attach it, keeping its id, data, and current name on
 * Railway (unless `name` is also passed). Passing `volumeId` is explicit
 * consent and does not require `--adopt`, and fails with
 * {@link AdoptedVolumeNotFound} if that id does not exist in the target
 * project and environment. Adopting by `name` (without `volumeId`) still
 * requires `--adopt` or `adopt(true)`, failing with `OwnedBySomeoneElse`
 * otherwise.
 *
 * **Example:** Adopt a dashboard volume by id
 * ```typescript
 * const data = yield* Railway.Volume("Data", {
 *   project: site,
 *   mountPath: "/data",
 *   volumeId: "0b7c8d9e-1234-5678-9abc-def012345678",
 * });
 * ```
 *
 * ### Looking up an existing volume
 * `Volume.lookup` references a volume Alchemy doesn't manage (created in
 * the Railway dashboard or by another stack). It is read during
 * plan/deploy, never created, updated or deleted.
 *
 * **Example:** Reference an existing volume
 * ```typescript
 * const data = Railway.Volume.lookup({
 *   projectId: "a1b2c3d4-…",
 *   environmentId: "e5f6a7b8-…",
 *   volumeId: "c9d0e1f2-…",
 * });
 * ```
 *
 * :::caution[Attaching to a foreign-owned Service requires `--adopt`]
 * Mounting or moving a Volume on a Service owned by another Railway IaC partial
 * fails with `OwnedBySomeoneElse` unless you pass `--adopt` or wrap the Volume
 * in `adopt(true)`.
 * :::
 *
 * @resource
 * @product Volume
 */
export const Volume: typeof VolumeResource = Object.assign(
  (id: string, props: VolumeProps | Effect.Effect<VolumeProps, never, Providers>) =>
    VolumeResource(id, resolveVolumeProps(props)),
  VolumeResource,
);

export class VolumeNotCreated extends Data.TaggedError("Railway.VolumeNotCreated")<{
  resourceName: string;
  projectId: string;
}> {
  override get message(): string {
    return `Railway did not return a volume named "${this.resourceName}" in project ${this.projectId} after creating it.`;
  }
}

/**
 * No volume with the requested `volumeId` exists in the target environment.
 */
export class AdoptedVolumeNotFound extends Data.TaggedError("Railway.AdoptedVolumeNotFound")<{
  /** Requested Railway volume id. */
  readonly volumeId: string;
  /** Railway project id. */
  readonly projectId: string;
  /** Railway environment id. */
  readonly environmentId: string;
}> {
  override get message(): string {
    return `Railway volume '${this.volumeId}' does not exist in environment ${this.environmentId} of project ${this.projectId}.`;
  }
}

/**
 * The Volume's name is held by a volume Railway deleted and keeps for 48 hours.
 * The name is free again at `deletedAt`.
 */
export class VolumeNamePendingDeletion extends Data.TaggedError(
  "Railway.VolumeNamePendingDeletion",
)<{
  /** The volume name the Volume needs. */
  resourceName: string;
  /** The deleted volume that holds the name, when an environment still lists it. */
  volumeId?: string;
  /** The environment that lists the deleted volume. */
  environmentId?: string;
  /** When Railway deletes the held volume, when an environment still lists it. */
  deletedAt?: string;
}> {
  override get message(): string {
    const holder =
      this.volumeId !== undefined
        ? `deleted volume ${this.volumeId} in environment ${this.environmentId}`
        : "a deleted volume no environment lists";
    return `Railway volume name "${this.resourceName}" is held by ${holder} until ${this.deletedAt ?? "Railway purges it, up to 48 hours after the delete"}.`;
  }
}

export class VolumeProjectRequired extends Data.TaggedError("Railway.VolumeProjectRequired")<{
  message: string;
}> {}

export class VolumeEnvironmentRequired extends Data.TaggedError(
  "Railway.VolumeEnvironmentRequired",
)<{ message: string }> {}

/**
 * A mounted Volume did not reach its new region. Railway moves it only with the
 * Service that mounts it, so give the Service the same region.
 */
export class VolumeRegionNotApplied extends Data.TaggedError("Railway.VolumeRegionNotApplied")<{
  /** Railway volume id. */
  volumeId: string;
  /** Region the props ask for. */
  region: string;
  /** Region Railway reports after the wait, if any. */
  observed: string | undefined;
}> {
  override get message(): string {
    return `Railway did not move volume ${this.volumeId} to ${this.region} (observed ${this.observed ?? "none"}); a mounted Volume moves only with its Service, so give the Service the same region`;
  }
}

/**
 * A region change on a Volume no Service mounts. Railway cannot move it, and
 * replacing it would delete its data.
 */
export class VolumeRegionImmutable extends Data.TaggedError("Railway.VolumeRegionImmutable")<{
  /** Railway volume id. */
  volumeId: string;
  /** Region the volume instance is in. */
  region: string;
  /** Region the props ask for. */
  requested: string;
}> {
  override get message(): string {
    return `Railway cannot move volume ${this.volumeId} from region "${this.region}" to "${this.requested}" while no Service mounts it, and replacing it would delete its data. Attach it via \`service\` and give both the same region (or mount it with MountVolume and omit \`region\` or move the Service first), or keep region "${this.region}".`;
  }
}

export class VolumeSizeOverPlanLimit extends Data.TaggedError("Railway.VolumeSizeOverPlanLimit")<{
  projectId: string;
  requestedMB: number;
  /** `volumes.maxSizeMB` of the project's plan limits. */
  maxSizeMB: number;
  /** The project's subscription type (`hobby`, `pro`, …). */
  plan: string;
}> {
  override get message(): string {
    return `Railway's ${this.plan} plan allows volumes of at most ${this.maxSizeMB} MB, so ${this.requestedMB} MB cannot be provisioned; lower the size or upgrade the plan`;
  }
}

/**
 * A volume instance stayed in a transient state, or never reached its mount path
 * and service, within the readiness wait.
 */
export class VolumePending extends Data.TaggedError("Railway.VolumePending")<{
  volumeId: string;
  state: string;
}> {
  override get message(): string {
    return `Railway volume ${this.volumeId} is still ${this.state}.`;
  }
}

const goneState = (state: VolumeState | null | undefined) =>
  state === "DELETED" || state === "DELETING";

const transientState = (state: VolumeState | null | undefined) =>
  state === "UPDATING" ||
  state === "MIGRATING" ||
  state === "MIGRATION_PENDING" ||
  state === "RESTORING";

const isDeletedAt = (value: string | null | undefined) =>
  typeof value === "string" && value.length > 0;

const isGone = (instance: CloudInstance | undefined) =>
  instance === undefined || isDeletedAt(instance.deletedAt) || goneState(instance.state);

const volumeIdOf = (instance: CloudInstance) => instance.volumeId || instance.volume.id;

const toAttrs = (
  instance: CloudInstance,
  options?: { name?: string; ownsAttach?: boolean },
): Volume["Attributes"] => ({
  volumeId: volumeIdOf(instance),
  volumeInstanceId: instance.id,
  name: instance.volume.name || options?.name || "",
  projectId: instance.volume.projectId,
  environmentId: instance.environmentId,
  mountPath: instance.mountPath,
  region: instance.region ?? undefined,
  serviceId: options?.ownsAttach === false ? undefined : (instance.serviceId ?? undefined),
  state: instance.state ?? undefined,
  sizeMB: instance.sizeMB,
  createdAt: instance.createdAt,
});

const resolveName = (id: string, name: string | undefined, existing?: string) =>
  Effect.gen(function* () {
    if (name !== undefined && name.length > 0) return name;
    if (existing !== undefined && existing.length > 0) return existing;
    return yield* createRailwayName(id);
  });

const readVolumeInstance = Query.fn((id: string) => volumeFields(Railway.volumeInstance({ id })));

const getByInstanceId = (volumeInstanceId: string) =>
  readVolumeInstance(volumeInstanceId).pipe(
    Effect.map((instance): CloudInstance | undefined => (isGone(instance) ? undefined : instance)),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const listVolumeInstances = (environmentId: string, projectId: string) =>
  environmentVolumes(environmentId, projectId, volumeFields).pipe(
    Effect.map((instances) => instances.filter((node) => !isGone(node))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as CloudInstance[])),
  );

/** Volumes currently attached to a service instance. Used by Service reconcile. */
export const listServiceVolumes = (environmentId: string, projectId: string, serviceId: string) =>
  listVolumeInstances(environmentId, projectId).pipe(
    Effect.map((rows) => rows.filter((row) => (row.serviceId ?? undefined) === serviceId)),
  );

const findInEnvironment = (
  environmentId: string,
  projectId: string,
  match: (instance: CloudInstance) => boolean,
) =>
  listVolumeInstances(environmentId, projectId).pipe(
    Effect.map((instances) => instances.find(match)),
  );

const findByIdOrName = (
  environmentId: string,
  projectId: string,
  volumeId: string | undefined,
  name: string | undefined,
) =>
  listVolumeInstances(environmentId, projectId).pipe(
    Effect.map(
      (instances) =>
        (volumeId !== undefined
          ? instances.find((instance) => volumeIdOf(instance) === volumeId)
          : undefined) ??
        (name !== undefined
          ? instances.find((instance) => instance.volume.name === name)
          : undefined),
    ),
  );

const findNameHolder = (projectId: string, name: string) =>
  Effect.gen(function* () {
    const environments = yield* projectEnvironments(projectId, (environment) => ({
      id: environment.id,
      deletedAt: environment.deletedAt,
    })).pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed([])));
    const liveIds = environments.filter((e) => e.deletedAt == null).map((e) => e.id);
    if (liveIds.length === 0) return undefined;
    const batches = yield* volumeInstancesIn(projectId, liveIds, volumeFields);
    return batches.flat().find((instance) => instance.volume.name === name);
  });

const holdsDeletedName = (holder: CloudInstance) =>
  holder.isPendingDeletion === true || isDeletedAt(holder.deletedAt);

const namePendingDeletion = (name: string, holder: CloudInstance) =>
  new VolumeNamePendingDeletion({
    resourceName: name,
    volumeId: holder.volumeId,
    environmentId: holder.environmentId,
    deletedAt: holder.deletedAt ?? undefined,
  });

const volumeInstanceUpdate = Query.fn((args: Parameters<typeof Railway.volumeInstanceUpdate>[0]) =>
  Railway.volumeInstanceUpdate(args),
);

const readServiceLatestDeployment = Query.fn((environmentId: string, serviceId: string) => {
  const instance = Railway.serviceInstance({ environmentId, serviceId });
  return {
    id: instance.latestDeployment.id,
    status: instance.latestDeployment.status,
  };
});

const isMountDeployTerminal = (status: string | undefined) =>
  status === "SUCCESS" ||
  status === "SLEEPING" ||
  status === "FAILED" ||
  status === "CRASHED" ||
  status === "REMOVED" ||
  status === "SKIPPED" ||
  status === "NEEDS_APPROVAL";

const getServiceLatestDeployment = (environmentId: string, serviceId: string) =>
  readServiceLatestDeployment(environmentId, serviceId).pipe(
    Effect.map((row) =>
      row.id != null && row.id.length > 0
        ? { id: row.id, status: row.status ?? undefined }
        : undefined,
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

// Railway starts a background redeploy ~2-5s after volumeCreate / volumeInstanceUpdate
// mounts a volume onto an already-deployed service. Wait for that mount deploy to appear
// and settle so an immediate region migration does not collide with it.
const waitForMountDeploy = Effect.fn(function* (input: {
  environmentId: string;
  serviceId: string;
  beforeDeploymentId: string | undefined;
}) {
  if (input.beforeDeploymentId === undefined) return;
  const appeared = yield* getServiceLatestDeployment(input.environmentId, input.serviceId).pipe(
    Effect.repeat({
      schedule: Schedule.spaced("2 seconds"),
      until: (row) =>
        row !== undefined &&
        (row.id !== input.beforeDeploymentId || !isMountDeployTerminal(row.status)),
      times: 5,
    }),
  );
  if (appeared === undefined || isMountDeployTerminal(appeared.status)) return;
  yield* getServiceLatestDeployment(input.environmentId, input.serviceId).pipe(
    Effect.repeat({
      schedule: Schedule.spaced("2 seconds"),
      until: (row) => row === undefined || isMountDeployTerminal(row.status),
      times: 45,
    }),
    Effect.asVoid,
  );
});

const withVolumeAttachLock = <A, E, R>(
  serviceId: string | undefined,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  serviceId === undefined
    ? effect
    : Effect.serviceOption(RailwayClientState).pipe(
        Effect.flatMap(
          Option.match({
            onNone: () => effect,
            onSome: (state) => state.withVolumeAttachLock(serviceId, effect),
          }),
        ),
      );

// Railway names a restored volume with the source's first 20 characters and the
// restore time.
const isRestoredFrom = (restored: string, source: string) => {
  const prefix = /^(.+)-\d{4}-\d{2}-\d{2} \d{2}:\d{2} UTC$/.exec(restored)?.[1];
  return prefix !== undefined && prefix === source.slice(0, Math.min(20, source.length));
};

// After a restore the service holds a copy of this volume. Rename the old volume
// so the copy can take the Volume's name.
const restoredCopy = Effect.fn(function* (input: {
  name: string;
  current: CloudInstance;
  environmentId: string;
  projectId: string;
  serviceId: string;
  instances?: ReadonlyArray<CloudInstance>;
}) {
  const { current } = input;
  if (current.serviceId != null) return undefined;
  const mounted =
    input.instances !== undefined
      ? input.instances.filter((row) => (row.serviceId ?? undefined) === input.serviceId)
      : yield* listServiceVolumes(input.environmentId, input.projectId, input.serviceId);
  const [restored] = mounted;
  if (
    mounted.length !== 1 ||
    restored === undefined ||
    restored.volumeId === current.volumeId ||
    (restored.volume.name !== input.name && !isRestoredFrom(restored.volume.name, input.name))
  ) {
    return undefined;
  }
  return restored;
});

const replacedVolumeName = (name: string, restoredName: string) =>
  `${name.slice(0, 16)}-old-${restoredName
    .slice(-20, -4)
    .replace(/[^0-9]/g, "")
    .slice(2)}`;

const renameReplacedVolume = Effect.fn(function* (input: {
  name: string;
  oldVolumeId: string;
  restored: CloudInstance;
  restoredName?: string;
}) {
  // Railway refuses the restore's own style of name ("Invalid volume name").
  const replaced = replacedVolumeName(input.name, input.restoredName ?? input.restored.volume.name);
  yield* stampName(input.oldVolumeId, replaced);
  yield* Effect.logWarning(
    `Railway.Volume follows volume ${input.restored.volumeId}, restored from ${input.oldVolumeId}. ` +
      `The old volume is kept unmounted as "${replaced}"; delete it when its data is no longer needed.`,
  );
});

const followRestore = Effect.fn(function* (input: {
  fqn: string;
  name: string;
  recordedName?: string;
  current: CloudInstance;
  environmentId: string;
  projectId: string;
  serviceId: string;
  reconcile: ownership.ReconcileState;
  instances?: ReadonlyArray<CloudInstance>;
}) {
  const { current } = input;
  // When `read()` already switched `output` to the restored copy, the old
  // unmounted volume may still hold `input.name`; free the name before stamping.
  const restoredName =
    current.volume.name !== input.name && isRestoredFrom(current.volume.name, input.name)
      ? current.volume.name
      : input.recordedName !== undefined &&
          input.recordedName !== input.name &&
          isRestoredFrom(input.recordedName, input.name)
        ? input.recordedName
        : undefined;
  if (current.serviceId === input.serviceId && restoredName !== undefined) {
    const all =
      input.instances ?? (yield* listVolumeInstances(input.environmentId, input.projectId));
    const old =
      current.volume.name !== input.name
        ? all.find(
            (row) =>
              row.volumeId !== current.volumeId &&
              row.serviceId == null &&
              row.volume.name === input.name,
          )
        : undefined;
    if (old !== undefined) {
      yield* ownership.beforeRename(
        {
          kind: "volume",
          environmentId: input.environmentId,
          name: old.volume.name,
          id: old.volumeId,
          creator: { fqn: input.fqn },
        },
        input.reconcile,
      );
      yield* renameReplacedVolume({
        name: input.name,
        oldVolumeId: old.volumeId,
        restored: current,
        restoredName,
      });
      return { instance: current, retiredVolumeId: old.volumeId };
    }
    const replaced = replacedVolumeName(input.name, restoredName);
    const alreadyRenamed = all.find(
      (row) =>
        row.volumeId !== current.volumeId && row.serviceId == null && row.volume.name === replaced,
    );
    return { instance: current, retiredVolumeId: alreadyRenamed?.volumeId };
  }
  const restored = yield* restoredCopy(input);
  if (restored === undefined) return { instance: current, retiredVolumeId: undefined };
  if (restored.volume.name === input.name) {
    return { instance: restored, retiredVolumeId: current.volumeId };
  }
  if (current.volume.name !== replacedVolumeName(input.name, restored.volume.name)) {
    yield* ownership.beforeRename(
      {
        kind: "volume",
        environmentId: input.environmentId,
        name: current.volume.name,
        id: current.volumeId,
        creator: { fqn: input.fqn },
      },
      input.reconcile,
    );
    yield* renameReplacedVolume({ name: input.name, oldVolumeId: current.volumeId, restored });
  }
  return { instance: restored, retiredVolumeId: current.volumeId };
});

const assertAttachTarget = Effect.fn(function* (input: {
  name: string;
  environmentId: string;
  projectId: string;
  serviceId: string;
  volumeId?: string;
  instances?: ReadonlyArray<CloudInstance>;
}) {
  const instances =
    input.instances ?? (yield* listVolumeInstances(input.environmentId, input.projectId));
  const others = instances.filter((row) => {
    if ((row.serviceId ?? undefined) !== input.serviceId) return false;
    if (input.volumeId !== undefined && row.volumeId === input.volumeId) {
      return false;
    }
    return true;
  });
  if (others.length > 0) {
    return yield* new MultipleVolumes({
      resourceName: input.name,
      paths: others.map((row) => row.mountPath),
      volumeIds: others.map((row) => row.volumeId),
    });
  }
});

const projectVolumeIds = (projectId: string) =>
  collect(
    Railway.project({ id: projectId })
      .volumes({ first: 50 })
      .pipe(Query.map((volume) => volume.id)),
  ).pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as string[])));

// Railway refuses a second volume on a service only after creating it: the refusal
// names the new volume, which no environment lists.
const deleteRefusedVolume = Effect.fn(function* (input: {
  environmentId: string;
  projectId: string;
  refusal: string;
}) {
  const instances = yield* listVolumeInstances(input.environmentId, input.projectId);
  const listed = new Set(instances.map((row) => row.volumeId));
  const refused = (yield* projectVolumeIds(input.projectId)).filter(
    (volumeId) => input.refusal.includes(volumeId) && !listed.has(volumeId),
  );
  yield* Effect.forEach(refused, (volumeId) =>
    deleteVolumeIfOrphaned({
      volumeId,
      environmentId: input.environmentId,
      projectId: input.projectId,
    }),
  );
});

const waitUntilSynced = (
  volumeInstanceId: string,
  volumeId: string,
  desired: { mountPath?: string; serviceId?: string },
) =>
  getByInstanceId(volumeInstanceId).pipe(
    Effect.flatMap((instance) => {
      const mountPending =
        desired.mountPath !== undefined && instance?.mountPath !== desired.mountPath;
      const servicePending =
        desired.serviceId !== undefined && (instance?.serviceId ?? undefined) !== desired.serviceId;
      if (
        instance === undefined ||
        transientState(instance.state) ||
        mountPending ||
        servicePending
      ) {
        return Effect.fail(new VolumePending({ volumeId, state: instance?.state ?? "creating" }));
      }
      return Effect.succeed(instance);
    }),
    Effect.retry({
      while: (e) => e._tag === "Railway.VolumePending",
      // A new environment creates many volumes, which sync slowly.
      times: 18,
      schedule: Schedule.spaced("5 seconds"),
    }),
  );

/**
 * Railway ignores a region change in the environment config's `volumes[id]`; it
 * migrates a mounted volume only when its Service moves.
 */
const syncVolumeRegion = Effect.fn(function* (current: CloudInstance, region: string | undefined) {
  if (region === undefined || (region === current.region && !transientState(current.state)))
    return current;
  if (region !== current.region && current.serviceId == null) {
    return yield* new VolumeRegionImmutable({
      volumeId: current.volumeId,
      region: current.region ?? "",
      requested: region,
    });
  }
  return yield* getByInstanceId(current.id).pipe(
    Effect.flatMap(
      (instance): Effect.Effect<CloudInstance, VolumeRegionNotApplied | VolumePending> =>
        instance === undefined || instance.region !== region
          ? Effect.fail(
              new VolumeRegionNotApplied({
                volumeId: current.volumeId,
                region,
                observed: instance?.region ?? undefined,
              }),
            )
          : transientState(instance.state)
            ? Effect.fail(
                new VolumePending({
                  volumeId: current.volumeId,
                  state: instance.state ?? "migrating",
                }),
              )
            : Effect.succeed(instance),
    ),
    Effect.retry({
      while: (e) =>
        e._tag === "Railway.VolumePending" || e._tag === "Railway.VolumeRegionNotApplied",
      times: 10,
      schedule: Schedule.spaced("6 seconds"),
    }),
  );
});

/** A new environment creates many volumes, which sync slowly. */
const waitForInstance = (environmentId: string, projectId: string, volumeId: string) =>
  findInEnvironment(environmentId, projectId, (instance) => volumeIdOf(instance) === volumeId).pipe(
    Effect.flatMap((instance) => {
      if (instance === undefined || transientState(instance.state)) {
        return Effect.fail(new VolumePending({ volumeId, state: instance?.state ?? "creating" }));
      }
      return Effect.succeed(instance);
    }),
    Effect.retry({
      while: (e) => e._tag === "Railway.VolumePending",
      times: 18,
      schedule: Schedule.spaced("5 seconds"),
    }),
    Effect.catchTag("Railway.VolumePending", () =>
      findInEnvironment(environmentId, projectId, (instance) => volumeIdOf(instance) === volumeId),
    ),
  );

/**
 * Attach a volume instance to a service and wait until Railway reports
 * the mount path and service id. Used by Service/Function reconcile
 * (`MountVolume`); uploading a build before the attach is READY is
 * how `railway up` deploys land FAILED. True when it sent the attach.
 */
export const attachVolumeToService = Effect.fn(function* (input: {
  environmentId: string;
  projectId: string;
  serviceId: string;
  volumeId: string;
  mountPath: string;
  resourceType: "Railway.Service" | "Railway.Function";
  adopt: boolean;
}) {
  if (input.volumeId.length === 0) return false;
  const observed = yield* findInEnvironment(
    input.environmentId,
    input.projectId,
    (instance) => volumeIdOf(instance) === input.volumeId,
  );
  const already =
    observed !== undefined &&
    (observed.serviceId ?? undefined) === input.serviceId &&
    observed.mountPath === input.mountPath &&
    !transientState(observed.state);
  if (already) return false;
  yield* ownership.beforeWriteToVolume(
    {
      environmentId: input.environmentId,
      volumeId: input.volumeId,
      volumeName: observed?.volume.name,
      resourceType: input.resourceType,
    },
    { adopt: input.adopt },
  );
  yield* volumeInstanceUpdate({
    volumeId: input.volumeId,
    environmentId: input.environmentId,
    input: { serviceId: input.serviceId, mountPath: input.mountPath },
  }).pipe(Effect.catchTag("RailwayNotFound", () => Effect.void));
  const instance =
    observed ?? (yield* waitForInstance(input.environmentId, input.projectId, input.volumeId));
  if (instance === undefined) return true;
  yield* waitUntilSynced(instance.id, input.volumeId, {
    mountPath: input.mountPath,
    serviceId: input.serviceId,
  });
  return true;
});

const stampName = Query.fn((volumeId: string, name: string) => ({
  id: Railway.volumeUpdate({ volumeId, input: { name } }).id,
}));

const stampVolumeName = (projectId: string, volumeId: string, name: string) =>
  stampName(volumeId, name).pipe(
    Effect.catchTag("RailwayNameTaken", (error) =>
      Effect.gen(function* () {
        const holder = yield* findNameHolder(projectId, name);
        if (holder === undefined) {
          return yield* new VolumeNamePendingDeletion({ resourceName: name });
        }
        if (holdsDeletedName(holder)) {
          return yield* namePendingDeletion(name, holder);
        }
        return yield* error;
      }),
    ),
  );

const projectPlan = Query.fn((projectId: string) => {
  const project = Railway.project({ id: projectId });
  return { plan: project.subscriptionType, limit: project.subscriptionPlanLimit };
});

const planVolumeLimit = Schema.decodeUnknownOption(
  Schema.Struct({ volumes: Schema.Struct({ maxSizeMB: Schema.Number }) }),
);

// Railway clamps a size above the plan maximum without an error.
const checkVolumeSize = Effect.fn(function* (projectId: string, requestedMB: number) {
  const { plan, limit } = yield* projectPlan(projectId);
  const maxSizeMB = Option.getOrUndefined(planVolumeLimit(limit))?.volumes.maxSizeMB;
  if (maxSizeMB !== undefined && requestedMB > maxSizeMB) {
    return yield* new VolumeSizeOverPlanLimit({ projectId, requestedMB, maxSizeMB, plan });
  }
});

const volumeCreate = Query.fn((input: VolumeCreateInput) => {
  const volume = Railway.volumeCreate({ input });
  return { id: volume.id, name: volume.name };
});

/**
 * Observe a Volume from its last known attributes or its props. `lookup`
 * passes the ids it was given as a partial `output`, as a refresh would.
 */
const readVolumeAttributes = Effect.fn(function* ({
  id,
  olds,
  output,
  previous,
}: {
  id: string;
  olds?: VolumeProps;
  output?: Partial<Volume["Attributes"]>;
  previous?: Volume["Attributes"];
}) {
  const projectId =
    output?.projectId ?? (olds !== undefined ? projectIdOf(olds.project) : undefined);
  const environmentId =
    output?.environmentId ??
    (olds !== undefined
      ? (environmentIdOf(olds.environment) ?? environmentIdOf(olds.project))
      : undefined);
  const sameAsPrevious =
    previous !== undefined &&
    olds?.volumeId === previous.volumeId &&
    projectId === previous.projectId &&
    environmentId === previous.environmentId;
  const adoptVolumeId =
    output === undefined && olds?.volumeId !== undefined && !sameAsPrevious
      ? olds.volumeId
      : undefined;
  if (adoptVolumeId !== undefined) {
    if (projectId === undefined || environmentId === undefined) return undefined;
    const adopted = yield* findByIdOrName(environmentId, projectId, adoptVolumeId, undefined);
    if (adopted === undefined) {
      return yield* new AdoptedVolumeNotFound({
        volumeId: adoptVolumeId,
        projectId,
        environmentId,
      });
    }
    const targetServiceId = olds !== undefined ? idOf(olds.service, "serviceId") : undefined;
    const restored =
      targetServiceId !== undefined && adopted.serviceId == null
        ? yield* restoredCopy({
            name: adopted.volume.name,
            current: adopted,
            environmentId: adopted.environmentId,
            projectId: adopted.volume.projectId,
            serviceId: targetServiceId,
          })
        : undefined;
    const resolved = restored ?? adopted;
    const attrs = toAttrs(resolved, {
      name: restored !== undefined ? resolved.volume.name : undefined,
      ownsAttach: targetServiceId !== undefined,
    });
    const judged = yield* ownership.judgeFound(
      { kind: "volume", environmentId: attrs.environmentId, name: attrs.name, id: attrs.volumeId },
      attrs,
    );
    if (judged !== undefined) return judged;
    return attrs;
  }
  const lookupName =
    output !== undefined
      ? output.name !== undefined
        ? output.name.length > 0
          ? output.name
          : undefined
        : yield* resolveName(id, olds?.name, undefined)
      : olds?.volumeId !== undefined
        ? undefined
        : yield* resolveName(id, olds?.name, undefined);

  const byInstance =
    output?.volumeInstanceId !== undefined && output.volumeInstanceId.length > 0
      ? yield* getByInstanceId(output.volumeInstanceId)
      : undefined;
  const lookupVolumeId = output !== undefined ? output.volumeId : olds?.volumeId;
  const found =
    byInstance ??
    (projectId !== undefined && environmentId !== undefined
      ? yield* findByIdOrName(
          environmentId,
          projectId,
          lookupVolumeId,
          lookupVolumeId !== undefined ? undefined : lookupName,
        )
      : undefined);
  if (found === undefined) return undefined;
  const targetServiceId = olds !== undefined ? idOf(olds.service, "serviceId") : undefined;
  const restored =
    targetServiceId !== undefined && found.serviceId == null
      ? yield* restoredCopy({
          name: lookupName ?? found.volume.name,
          current: found,
          environmentId: found.environmentId,
          projectId: found.volume.projectId,
          serviceId: targetServiceId,
        })
      : undefined;
  const resolved = restored ?? found;
  const attrs = toAttrs(resolved, {
    name: restored !== undefined ? resolved.volume.name : lookupName,
    ownsAttach: olds === undefined || targetServiceId !== undefined,
  });
  if (output !== undefined) return attrs;
  const judged = yield* ownership.judgeFound(
    { kind: "volume", environmentId: attrs.environmentId, name: attrs.name, id: attrs.volumeId },
    attrs,
  );
  if (judged !== undefined) return judged;
  if (sameAsPrevious) return attrs;
  return olds?.volumeId === undefined &&
    olds?.name === undefined &&
    matchesAlchemyPhysicalName(resolved.volume.name)
    ? attrs
    : Unowned(attrs);
});

export const VolumeProvider = () =>
  Provider.succeed(Volume, {
    stables: ["volumeId", "volumeInstanceId", "projectId", "environmentId", "createdAt"],
    nuke: { dependsOn: ["Railway.Project", "Railway.Environment", "Railway.Group"] },

    diff: Effect.fn(function* ({ id, olds, news, output }) {
      if (news === undefined || output === undefined) return undefined;
      const project = "project" in news ? news.project : undefined;
      const environment = "environment" in news ? news.environment : undefined;
      const nextProject = projectIdOf(project);
      const nextEnv =
        environment !== undefined ? environmentIdOf(environment) : environmentIdOf(project);
      if (
        nextProject === undefined ||
        nextEnv === undefined ||
        nextProject !== output.projectId ||
        nextEnv !== output.environmentId
      ) {
        return { action: "replace" as const };
      }
      if ("volumeId" in news && news.volumeId !== undefined) {
        if (
          !isResolved(news.volumeId) ||
          typeof news.volumeId !== "string" ||
          (news.volumeId !== olds?.volumeId && news.volumeId !== output.volumeId)
        ) {
          return { action: "replace" as const };
        }
      }
      // A region change never replaces a Volume (that would delete its data).
      // MountVolume attachments leave `output.serviceId` undefined (and run the
      // Volume before its Service, so MountVolume users either omit `region` or
      // move `Service.region` first), so unmounted region moves are rejected
      // against observed state in reconcile.
      // After Drift.repair adopts a restored volume with Railway's timestamp name,
      // plan an update so reconcile frees the old volume's name and renames the copy back.
      const rawName = "name" in news ? news.name : undefined;
      const expectedName =
        rawName === undefined || rawName === ""
          ? yield* optionalRailwayName(id)
          : typeof rawName === "string" && isResolved(rawName)
            ? rawName
            : undefined;
      if (
        expectedName !== undefined &&
        output.name !== expectedName &&
        isRestoredFrom(output.name, expectedName)
      ) {
        return { action: "update" as const, stables: ["projectId", "environmentId"] };
      }
      return undefined;
    }),

    lookup: ({ projectId, environmentId, volumeId }) =>
      // The ids find it; an empty name only stops `read` deriving a physical
      // name, which needs a deploy's resource context. Railway answers an id
      // it doesn't know with Not Authorized, so that is a miss too.
      readVolumeAttributes({
        id: volumeId,
        output: { projectId, environmentId, volumeId, name: "" },
      }).pipe(
        Effect.map((attrs) => (attrs === undefined ? undefined : stripUnowned(attrs))),
        Effect.catchTag("RailwayForbidden", () => Effect.undefined),
      ),

    read: readVolumeAttributes,

    list: () =>
      listInOwnedProjects(
        "volume",
        ({ project, environmentIds, owns }) =>
          volumeInstancesIn(
            project.projectId,
            // List the primary environment first so the dedupe keeps the primary's row of a
            // forked volume.
            [...environmentIds].sort(
              (a, b) => Number(b === project.environmentId) - Number(a === project.environmentId),
            ),
            volumeFields,
          ).pipe(
            Effect.map((rows) =>
              rows
                .flat()
                .filter(
                  (instance) =>
                    !isGone(instance) &&
                    owns(
                      "volume",
                      { id: volumeIdOf(instance), name: instance.volume.name },
                      instance.environmentId,
                    ),
                )
                .map((instance) => toAttrs(instance)),
            ),
          ),
        (row) => row.volumeId,
      ),

    reconcile: Effect.fn(function* ({ id, fqn, news, olds, output }) {
      const props = news;
      const projectId = projectIdOf(props.project) ?? output?.projectId;
      if (projectId === undefined) {
        return yield* new VolumeProjectRequired({
          message: "Volume requires a resolved Railway.Project",
        });
      }
      const environmentId =
        environmentIdOf(props.environment) ??
        environmentIdOf(props.project) ??
        output?.environmentId;
      if (environmentId === undefined) {
        return yield* new VolumeEnvironmentRequired({
          message:
            "Volume requires a Railway environment (pass environment or a Project with environmentId)",
        });
      }
      if (props.sizeMB !== undefined) {
        yield* checkVolumeSize(projectId, props.sizeMB);
      }

      let current: CloudInstance | undefined;
      if (props.volumeId !== undefined) {
        const sameAsRecorded = output?.volumeId === props.volumeId;
        let byKnownId =
          output?.volumeInstanceId !== undefined &&
          output.volumeInstanceId.length > 0 &&
          sameAsRecorded
            ? yield* getByInstanceId(output.volumeInstanceId)
            : undefined;
        if (byKnownId !== undefined && isGone(byKnownId)) {
          byKnownId = undefined;
        }
        const byTarget =
          byKnownId !== undefined
            ? undefined
            : yield* findByIdOrName(environmentId, projectId, props.volumeId, undefined);
        current = byKnownId ?? byTarget;
        if (current === undefined || isGone(current)) {
          return yield* new AdoptedVolumeNotFound({
            volumeId: props.volumeId,
            projectId,
            environmentId,
          });
        }
        if (!sameAsRecorded && byTarget !== undefined && !isGone(byTarget)) {
          const targetId = volumeIdOf(byTarget);
          const owned = yield* ownership.judgeRaced(
            {
              kind: "volume",
              environmentId,
              name: byTarget.volume.name,
              id: targetId,
              creator: { fqn, userGiven: true },
            },
            {
              generated: false,
              adopt: true,
              reconcile: { output, olds },
            },
          );
          if (!owned) {
            return yield* refuseRacedCreate(
              { id: targetId },
              {
                name: byTarget.volume.name,
                resourceType: "Railway.Volume",
                logicalId: id,
              },
            );
          }
        }
      } else {
        let byKnownId =
          output?.volumeInstanceId !== undefined && output.volumeInstanceId.length > 0
            ? yield* getByInstanceId(output.volumeInstanceId)
            : undefined;
        if (
          (byKnownId === undefined || isGone(byKnownId)) &&
          output?.volumeId !== undefined &&
          output.volumeId.length > 0
        ) {
          byKnownId = yield* findByIdOrName(environmentId, projectId, output.volumeId, undefined);
        }
        if (byKnownId !== undefined && !isGone(byKnownId)) {
          current = byKnownId;
        } else {
          const lookupName = yield* resolveName(id, props.name, output?.name);
          const byName = yield* findByIdOrName(environmentId, projectId, undefined, lookupName);
          if (byName !== undefined && !isGone(byName)) {
            yield* resolveRacedCreate(
              { id: volumeIdOf(byName) },
              {
                target: {
                  kind: "volume",
                  environmentId,
                  name: byName.volume.name,
                  creator: {
                    fqn,
                    userGiven: props.name !== undefined,
                  },
                },
                generated:
                  props.name === undefined && matchesAlchemyPhysicalName(byName.volume.name),
                resourceType: "Railway.Volume",
                logicalId: id,
                reconcile: { output, olds },
              },
            );
          }
          current = byName;
        }
      }

      const fallbackName =
        current !== undefined && !isGone(current)
          ? output?.name !== undefined && output.name.length > 0
            ? output.name
            : current.volume.name
          : output?.name;
      const name =
        props.name !== undefined && props.name.length > 0
          ? props.name
          : yield* Effect.map(createRailwayName(id), (generatedName) =>
              fallbackName !== undefined &&
              fallbackName.length > 0 &&
              !isRestoredFrom(fallbackName, generatedName)
                ? fallbackName
                : generatedName,
            );
      const desiredServiceId =
        props.service !== undefined ? idOf(props.service, "serviceId") : undefined;
      const adopt = yield* ownership.resolveAdopt(fqn);
      yield* ownership.beforeWriteToService(
        { environmentId, serviceId: desiredServiceId, resourceType: "Railway.Volume" },
        { adopt },
      );
      let serviceRegion: string | undefined;
      if (desiredServiceId !== undefined) {
        const placed = yield* readServiceReplicas({
          environmentId,
          projectId,
          serviceId: desiredServiceId,
        });
        yield* assertSingleReplica({
          name,
          serviceId: desiredServiceId,
          ...placed,
        });
        serviceRegion = placed.regions.length === 1 ? placed.regions[0] : undefined;
      }

      const observed = current !== undefined && !isGone(current);
      const observedName = observed ? current!.volume.name : undefined;
      const claimedId = observed ? volumeIdOf(current!) : undefined;
      const target = {
        kind: "volume",
        environmentId,
        name,
        id: claimedId,
        creator: { fqn, userGiven: props.name !== undefined },
      } as const;
      const reconcileState = { output, olds };

      let createdId: string | undefined;
      let previousName: string | undefined;
      let retiredVolumeId: string | undefined;
      let beforeMountDeployId: string | undefined;
      let mountedOnService = false;
      let newlyAttached = false;

      const findOrCreateAndRename = Effect.gen(function* () {
        const instances =
          desiredServiceId !== undefined
            ? yield* listVolumeInstances(environmentId, projectId)
            : undefined;
        if (desiredServiceId !== undefined && current !== undefined && !isGone(current)) {
          const followed = yield* followRestore({
            fqn,
            name,
            recordedName: output?.name,
            current,
            environmentId,
            projectId,
            serviceId: desiredServiceId,
            reconcile: reconcileState,
            ...(instances !== undefined ? { instances } : {}),
          });
          current = followed.instance;
          retiredVolumeId = followed.retiredVolumeId;
        }
        if (desiredServiceId !== undefined) {
          yield* assertAttachTarget({
            name,
            environmentId,
            projectId,
            serviceId: desiredServiceId,
            volumeId: current?.volumeId,
            ...(instances !== undefined ? { instances } : {}),
          });
        }

        if (current === undefined) {
          const holder = yield* findNameHolder(projectId, name);
          if (holder !== undefined && holdsDeletedName(holder)) {
            return yield* namePendingDeletion(name, holder);
          }
          if (desiredServiceId !== undefined) {
            beforeMountDeployId = (yield* getServiceLatestDeployment(
              environmentId,
              desiredServiceId,
            ))?.id;
          }
          const createRegion = props.region ?? serviceRegion;
          const createOnce = Effect.gen(function* () {
            const created = yield* retryVolumeCreateRateLimit(
              volumeCreate({
                projectId,
                environmentId,
                mountPath: props.mountPath,
                ...(createRegion !== undefined ? { region: createRegion } : {}),
                ...(desiredServiceId !== undefined ? { serviceId: desiredServiceId } : {}),
              }),
            ).pipe(
              Effect.catchTag("RailwayServiceHasVolume", (error) =>
                desiredServiceId === undefined
                  ? Effect.fail(error)
                  : deleteRefusedVolume({
                      environmentId,
                      projectId,
                      refusal: error.message,
                    }).pipe(
                      Effect.andThen(
                        assertAttachTarget({
                          name,
                          environmentId,
                          projectId,
                          serviceId: desiredServiceId,
                          volumeId: current?.volumeId,
                        }),
                      ),
                      Effect.flatMap(() => Effect.fail(error)),
                    ),
              ),
            );
            createdId = created.id;
            // Railway's `volumeCreate` accepts no `name`, so a process hard-kill between
            // `volumeCreate` and `stampVolumeName` can leave an unnamed volume on Railway.
            if (created.name !== name) {
              yield* stampVolumeName(projectId, created.id, name);
            }
            return {
              volumeId: created.id,
              instance: yield* waitForInstance(environmentId, projectId, created.id),
            };
          });
          // Railway's volumeCreate occasionally creates the project row without provisioning its
          // environment instance; rename the dead row to free the name, delete it, and try once more.
          const first = yield* createOnce;
          current = first.instance;
          if (current === undefined || isGone(current)) {
            yield* Effect.uninterruptible(
              stampVolumeName(
                projectId,
                first.volumeId,
                `deleted-${first.volumeId.slice(0, 8)}`,
              ).pipe(
                Effect.catchCause((cause) =>
                  Effect.logWarning(
                    `Failed to rename unprovisioned Railway volume ${first.volumeId}`,
                    cause,
                  ),
                ),
                Effect.andThen(
                  deleteVolumeInEnvironment({
                    volumeId: first.volumeId,
                    volumeInstanceId: "",
                    environmentId,
                    projectId,
                    label: `volume ${name}`,
                  }).pipe(
                    Effect.catchCause((cause) =>
                      Effect.logWarning(
                        `Failed to delete unprovisioned Railway volume ${first.volumeId}`,
                        cause,
                      ),
                    ),
                  ),
                ),
                Effect.andThen(
                  Effect.sync(() => {
                    createdId = undefined;
                  }),
                ),
              ),
            );
            current = (yield* createOnce).instance;
          }
          if (desiredServiceId !== undefined) {
            mountedOnService = true;
            newlyAttached = true;
          }
        }

        if (current === undefined || isGone(current)) {
          return yield* new VolumeNotCreated({ resourceName: name, projectId });
        }

        const mountChanged = current.mountPath !== props.mountPath;
        const observedServiceId = current.serviceId ?? undefined;
        const serviceChanged =
          desiredServiceId !== undefined && desiredServiceId !== observedServiceId;
        if ((mountChanged || serviceChanged) && observedServiceId !== desiredServiceId) {
          yield* ownership.beforeWriteToService(
            { environmentId, serviceId: observedServiceId, resourceType: "Railway.Volume" },
            { adopt },
          );
        }
        const effectiveServiceId = serviceChanged ? desiredServiceId : observedServiceId;
        if (
          effectiveServiceId === undefined &&
          props.region !== undefined &&
          props.region !== current.region
        ) {
          return yield* new VolumeRegionImmutable({
            volumeId: current.volumeId,
            region: current.region ?? "",
            requested: props.region,
          });
        }

        previousName = createdId === undefined ? current.volume.name : undefined;
        if (current.volume.name !== name) {
          const volumeId = volumeIdOf(current);
          if (createdId === undefined) {
            yield* ownership.beforeRename(
              { ...target, name: current.volume.name, id: volumeId },
              reconcileState,
            );
          }
          yield* stampVolumeName(projectId, volumeId, name);
          current =
            (yield* getByInstanceId(current.id)) ??
            (yield* findInEnvironment(
              environmentId,
              projectId,
              (instance) => volumeIdOf(instance) === volumeId,
            )) ??
            current;
        }
        return { instance: current, mountChanged, serviceChanged };
      });

      const mountAndSyncRegion = Effect.fn(function* (input: {
        instance: CloudInstance;
        mountChanged: boolean;
        serviceChanged: boolean;
      }) {
        let active = input.instance;
        if (input.mountChanged || input.serviceChanged) {
          if (desiredServiceId !== undefined && beforeMountDeployId === undefined) {
            beforeMountDeployId = (yield* getServiceLatestDeployment(
              environmentId,
              desiredServiceId,
            ))?.id;
          }
          yield* volumeInstanceUpdate({
            volumeId: active.volumeId,
            environmentId,
            input: {
              ...(input.mountChanged ? { mountPath: props.mountPath } : {}),
              ...(input.serviceChanged ? { serviceId: desiredServiceId } : {}),
            },
          });
          active = yield* waitUntilSynced(active.id, active.volumeId, {
            ...(input.mountChanged ? { mountPath: props.mountPath } : {}),
            ...(input.serviceChanged ? { serviceId: desiredServiceId } : {}),
          });
          current = active;
          if (desiredServiceId !== undefined) {
            mountedOnService = true;
          }
          if (input.serviceChanged) {
            newlyAttached = true;
          }
        }

        if (mountedOnService && desiredServiceId !== undefined) {
          yield* waitForMountDeploy({
            environmentId,
            serviceId: desiredServiceId,
            beforeDeploymentId: beforeMountDeployId,
          });
        }

        const targetRegion =
          props.region ??
          (!newlyAttached && desiredServiceId !== undefined ? serviceRegion : undefined);
        active = yield* syncVolumeRegion(active, targetRegion);
        current = active;
        if (isGone(active)) {
          return yield* new VolumeNotCreated({ resourceName: name, projectId });
        }
        return active;
      });

      const rollbackOrphan = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
        effect.pipe(
          Effect.onExit((exit) => {
            const orphanId = createdId;
            return Exit.isSuccess(exit) || orphanId === undefined
              ? Effect.void
              : Effect.uninterruptible(
                  // Wait for the volume instance to materialize so volumeDelete cannot race ahead of it.
                  (current !== undefined && !isGone(current)
                    ? Effect.succeed(current)
                    : findInEnvironment(
                        environmentId,
                        projectId,
                        (instance) => volumeIdOf(instance) === orphanId,
                      ).pipe(
                        Effect.repeat({
                          schedule: Schedule.spaced("3 seconds"),
                          until: (instance) => instance !== undefined,
                          times: 5,
                        }),
                      )
                  ).pipe(
                    Effect.flatMap((instance) =>
                      stampVolumeName(projectId, orphanId, `deleted-${orphanId.slice(0, 8)}`).pipe(
                        Effect.catchCause((cause) =>
                          Effect.logWarning(
                            `Failed to rename orphan Railway volume ${orphanId}`,
                            cause,
                          ),
                        ),
                        Effect.andThen(
                          deleteVolumeInEnvironment({
                            volumeId: orphanId,
                            volumeInstanceId: instance?.id ?? "",
                            environmentId,
                            projectId,
                            label: `volume ${name}`,
                          }),
                        ),
                      ),
                    ),
                    Effect.catchCause((cause) =>
                      Effect.logWarning(
                        `Failed to roll back orphan Railway volume ${orphanId}`,
                        cause,
                      ),
                    ),
                  ),
                );
          }),
        );

      const settled = yield* withVolumeAttachLock(
        desiredServiceId,
        observed
          ? findOrCreateAndRename.pipe(
              ownership.withCreateClaim(target, reconcileState),
              Effect.flatMap(mountAndSyncRegion),
            )
          : findOrCreateAndRename.pipe(
              Effect.flatMap(mountAndSyncRegion),
              rollbackOrphan,
              ownership.withCreateClaim(target, reconcileState),
            ),
      );

      yield* ownership.afterCreate(
        {
          ...target,
          id:
            retiredVolumeId ??
            (output?.volumeId && output.volumeId.length > 0 ? output.volumeId : claimedId),
        },
        volumeIdOf(settled),
        reconcileState,
      );

      const attrs = toAttrs(settled, { name, ownsAttach: desiredServiceId !== undefined });
      yield* ownership.releasePreviousNames(target, [
        observedName,
        previousName,
        output !== undefined && output.volumeId.length > 0 ? output.name : undefined,
      ]);
      return attrs;
    }),

    delete: Effect.fn(function* ({ output, force }) {
      const volumeId = output.volumeId;
      if (volumeId.length === 0) return;
      const target = {
        kind: "volume",
        environmentId: output.environmentId,
        name: output.name,
        id: volumeId,
      } as const;
      yield* ownership.beforeDelete(target, {
        force,
        isGone:
          output.volumeInstanceId.length > 0
            ? getByInstanceId(output.volumeInstanceId).pipe(
                Effect.map((instance) => instance === undefined),
              )
            : output.environmentId.length > 0 && output.projectId.length > 0
              ? findInEnvironment(
                  output.environmentId,
                  output.projectId,
                  (instance) => volumeIdOf(instance) === volumeId,
                ).pipe(Effect.map((instance) => instance === undefined))
              : Effect.succeed(false),
      });
      if (force === true) {
        const attached =
          output.volumeInstanceId.length > 0
            ? yield* getByInstanceId(output.volumeInstanceId)
            : undefined;
        yield* ownership.beforeWriteToService(
          {
            environmentId: output.environmentId,
            serviceId: attached?.serviceId ?? output.serviceId,
            resourceType: "Railway.Volume",
          },
          { adopt: true, force, requireClaim: false },
        );
      }
      // A fork holds the same volume, so delete only this environment's instance.
      // volumeDelete can answer true and do nothing, so the helper checks after.
      yield* deleteVolumeInEnvironment({
        volumeId,
        volumeInstanceId: output.volumeInstanceId,
        environmentId: output.environmentId,
        projectId: output.projectId,
        label: `volume ${output.name}`,
      });
      yield* ownership.afterDelete(target, { force });
    }),
  });

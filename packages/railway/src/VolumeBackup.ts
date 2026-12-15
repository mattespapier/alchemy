import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  type EnvironmentConfig,
  Railway,
  type VolumeInstance,
  type VolumeInstanceBackup,
  type VolumeInstanceBackupScheduleKind,
  type VolumeState,
  type WorkflowId,
} from "@distilled.cloud/railway";
import { Unowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import { Stack } from "alchemy/Stack";
import { isActionState, State } from "alchemy/State/State";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import {
  environmentVolumes,
  volumeInstancesIn,
  ResourceDeletionPending,
  idPending,
  placementPending,
  environmentIdOf,
  idOf,
  projectIdOf,
} from "./GraphQL.ts";
import { RailwayClientState, type VolumeScheduleSetter } from "./internal/clientState.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { refuseRacedCreate } from "./internal/racedCreate.ts";
import { createRailwayName, matchesAlchemyPhysicalName } from "./Metadata.ts";
import { listInOwnedProjects } from "./Project.ts";
import type { Providers } from "./Providers.ts";
import { retryDeleteOnShortRateLimit, withEnvironmentConfigLock } from "./transient.ts";

const backupFields = <E>(backup: Query<VolumeInstanceBackup, E>) => ({
  id: backup.id,
  name: backup.name,
  createdAt: backup.createdAt,
  expiresAt: backup.expiresAt,
  volumeInstanceSizeMB: backup.volumeInstanceSizeMB,
  scheduleId: backup.scheduleId,
});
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
});

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Volume(...)` and `Volume(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

/**
 * Volume identity a backup snapshots. Accepts a `Railway.Volume` or a
 * `{ volumeInstanceId }` stub.
 */
export type VolumeBackupVolume = {
  readonly volumeInstanceId: string;
  readonly volumeId?: string;
  readonly projectId?: string;
  readonly environmentId?: string;
};

/**
 * Environment identity used to pick a volume instance when the Volume
 * spans more than one. Accepts a `Railway.Project` (primary
 * environment), a `Railway.Environment`, or `{ environmentId }`.
 */
export type VolumeBackupEnvironment = { readonly environmentId: string };

export type VolumeBackupScheduleKind = VolumeInstanceBackupScheduleKind;

export interface VolumeBackupProps {
  /**
   * Volume to snapshot. Accepts a `Railway.Volume` or a
   * `{ volumeInstanceId }` stub. Changing it replaces the backup.
   */
  volume: Ref<VolumeBackupVolume>;
  /**
   * Environment whose volume instance to snapshot. Changing it replaces the
   * backup.
   *
   * @default the Volume's environment
   */
  environment?: Ref<VolumeBackupEnvironment>;
  /**
   * Backup name. Changing it replaces the backup. A custom name carries no
   * ownership mark, so `list` never reports it and a read without state finds it
   * unowned.
   *
   * @default a unique name generated from the stack, stage and logical ID
   */
  name?: string;
  /**
   * Lock the backup so it does not expire. One-way — Railway has no
   * unlock. Sent only while the backup has an expiration.
   *
   * @default false
   */
  lock?: boolean;
  /**
   * Backup schedules to turn on for the volume instance (`DAILY`, `WEEKLY`,
   * `MONTHLY`). Omit when never set to leave existing schedules alone. Removing
   * a kind (or omitting `schedules` after setting it) turns off only kinds this
   * backup listed before; kinds set elsewhere stay on. Deleting the backup
   * turns off its kinds unless another `VolumeBackup` in the stack on the same
   * volume still lists them.
   */
  schedules?: readonly VolumeBackupScheduleKind[];
}

export type VolumeBackup = Resource<
  "Railway.VolumeBackup",
  VolumeBackupProps,
  {
    /** Railway volume-instance backup id. */
    volumeInstanceBackupId: string;
    /** Volume instance the backup belongs to. */
    volumeInstanceId: string;
    /** Parent volume id, if known. */
    volumeId: string | undefined;
    /** Parent Railway project id, if known. */
    projectId: string | undefined;
    /** Environment the volume instance is in, if known. */
    environmentId: string | undefined;
    /** Backup name (defaults to `'Manual'` on the API). */
    name: string;
    /** RFC3339 creation timestamp. */
    createdAt: string;
    /** RFC3339 expiration, or `undefined` when locked / never expires. */
    expiresAt: string | undefined;
    /** Size of the volume instance when the backup was taken, in MB. */
    volumeInstanceSizeMB: number | undefined;
    /** Schedule that produced this backup, if it was not manual. */
    scheduleId: string | undefined;
    /** Whether expiration has been removed (`volumeInstanceBackupLock`). */
    locked: boolean;
    /** Observed schedule kinds on the volume instance. */
    schedules: VolumeBackupScheduleKind[];
  },
  never,
  Providers
>;

const resolveVolumeBackupProps = (
  props: VolumeBackupProps | Effect.Effect<VolumeBackupProps, never, Providers>,
): Effect.Effect<VolumeBackupProps, never, Providers> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const volume = Effect.isEffect(resolved.volume)
      ? yield* resolved.volume as Effect.Effect<VolumeBackupVolume, never, Providers>
      : resolved.volume;
    const environment =
      resolved.environment === undefined
        ? undefined
        : Effect.isEffect(resolved.environment)
          ? yield* resolved.environment as Effect.Effect<VolumeBackupEnvironment, never, Providers>
          : resolved.environment;
    return { ...resolved, volume, environment };
  });

const VolumeBackupResource = Resource<VolumeBackup>("Railway.VolumeBackup");

/**
 * A Railway.VolumeBackup is a snapshot of a volume instance. Create it
 * next to a `Railway.Volume`. A deploy waits until the backup appears in the
 * volume instance's backup list.
 *
 * {@link restoreVolumeBackup} restores a backup into a new volume and
 * redeploys the service. {@link restoreVolumePITR} forks a new Postgres or
 * MySQL service from a point in time.
 *
 * @see https://docs.railway.com/volumes/backups
 * @see https://docs.railway.com/integrations/api/manage-volumes
 *
 * ### Create a backup
 * Pass the Volume. Alchemy generates a unique name. The volume should
 * be attached to a Service — Railway only backups mounted volumes.
 *
 * **Example:** Manual snapshot
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 * });
 * const data = yield* Railway.Volume("Data", {
 *   project: site,
 *   mountPath: "/data",
 *   service: api,
 * });
 * const snap = yield* Railway.VolumeBackup("Nightly", { volume: data });
 * ```
 *
 * :::caution[Changing `volume` or `environment` replaces the backup]
 * A new snapshot is created on the new instance. The old backup is
 * deleted.
 * :::
 *
 * ### Name
 * Omit `name` for an ownership-stamped name. Pass one to label the
 * snapshot in the dashboard.
 *
 * **Example:** Explicit name
 * ```typescript
 * const snap = yield* Railway.VolumeBackup("Nightly", {
 *   volume: data,
 *   name: "pre-migrate",
 * });
 * ```
 *
 * :::caution[Changing `name` replaces the backup]
 * Railway cannot rename a backup. A new snapshot is created, then the
 * old one is deleted. The schedules the new one sets stay on.
 * :::
 *
 * ### Lock
 * Lock to drop the expiration. One-way. A manual backup may already read
 * back `locked: true`, and then `lock` changes nothing.
 *
 * **Example:** Lock a backup
 * ```typescript
 * const snap = yield* Railway.VolumeBackup("Nightly", {
 *   volume: data,
 *   lock: true,
 * });
 * ```
 *
 * ### Schedules
 * `schedules` belong to the volume instance, not the snapshot. A VolumeBackup
 * turns on the kinds it lists and turns off only kinds it listed before.
 * Kinds set elsewhere stay on, and so does a kind another VolumeBackup of the
 * stack on the same volume still lists.
 *
 * **Example:** Daily + weekly
 * ```typescript
 * const snap = yield* Railway.VolumeBackup("Nightly", {
 *   volume: data,
 *   schedules: ["DAILY", "WEEKLY"],
 * });
 * ```
 *
 * ### Restore
 * Restore is not a reconciler step. Call {@link restoreVolumeBackup}
 * or {@link restoreVolumePITR}. {@link restoreVolumeBackup} works like
 * `railway backup restore` and leaves the old volume unmounted. Unlike the
 * CLI, it fails with `Railway.VolumeBackupRestoreBlocked` when other changes
 * are staged in the environment.
 *
 * **Example:** Restore a snapshot
 * ```typescript
 * const { volumeId, deploymentStatus } = yield* Railway.restoreVolumeBackup({
 *   volumeInstanceId: snap.volumeInstanceId,
 *   volumeInstanceBackupId: snap.volumeInstanceBackupId,
 * });
 * ```
 *
 * :::note[A Volume attached with `service` follows the restored volume]
 * The next deploy moves a `Railway.Volume` that sets `service` onto the
 * restored volume and replaces its VolumeBackups with snapshots of it. The old
 * volume is renamed `<name>-old-<restore time>` and kept unmounted; delete it
 * when you no longer need it. A Volume attached with `MountVolume`, or a
 * volume attached by hand, does not follow: the next deploy fails with
 * `Railway.MultipleVolumes`.
 * :::
 *
 * ### Protecting the data
 * Changing a VolumeBackup's volume, environment or `name` takes a new snapshot
 * and deletes the old one. `RemovalPolicy.protect()` (from
 * `alchemy/RemovalPolicy`) fails any plan that would replace or delete it.
 * `RemovalPolicy.retain()` keeps the snapshot on Railway when the stack stops
 * managing it.
 *
 * **Example:** Protect it in production
 * ```typescript
 * const snap = yield* Railway.VolumeBackup("Nightly", { volume: data }).pipe(
 *   RemovalPolicy.protect(stack.stage === "prod"),
 * );
 * ```
 *
 * **Example:** Keep it when it leaves the stack
 * ```typescript
 * const snap = yield* Railway.VolumeBackup("Nightly", { volume: data }).pipe(
 *   RemovalPolicy.retain(),
 * );
 * ```
 *
 * ### Module-scope declarations
 * Resource-valued props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope backup
 * ```typescript
 * // src/data.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Data = Railway.Volume("Data", {
 *   project: Site,
 *   mountPath: "/data",
 * });
 * export const Nightly = Railway.VolumeBackup("Nightly", {
 *   volume: Data,
 * });
 * ```
 *
 * :::caution[Foreign-owned Volumes require `--adopt`]
 * Targeting a Volume owned by another Railway IaC partial fails with
 * `OwnedBySomeoneElse` unless you pass `--adopt` or wrap the VolumeBackup in
 * `adopt(true)`.
 * :::
 *
 * @resource
 * @product Volume
 */
export const VolumeBackup: typeof VolumeBackupResource = Object.assign(
  (id: string, props: VolumeBackupProps | Effect.Effect<VolumeBackupProps, never, Providers>) =>
    VolumeBackupResource(id, resolveVolumeBackupProps(props)),
  VolumeBackupResource,
);

export class VolumeBackupNotCreated extends Data.TaggedError("Railway.VolumeBackupNotCreated")<{
  resourceName: string;
  volumeInstanceId: string;
}> {
  override get message(): string {
    return `Railway did not create backup "${this.resourceName}" for volume instance ${this.volumeInstanceId}: the volume instance is missing or the backup never appeared.`;
  }
}

export class VolumeBackupVolumeRequired extends Data.TaggedError(
  "Railway.VolumeBackupVolumeRequired",
)<{ message: string }> {}

export class VolumeBackupWorkflowFailed extends Data.TaggedError(
  "Railway.VolumeBackupWorkflowFailed",
)<{ workflowId: string; error: string }> {
  override get message(): string {
    return `Railway volume backup workflow ${this.workflowId} failed: ${this.error}`;
  }
}

/**
 * A {@link restoreVolumeBackup} that did not finish. A restore committed before
 * the failure is not undone.
 */
export class VolumeBackupRestoreFailed extends Data.TaggedError(
  "Railway.VolumeBackupRestoreFailed",
)<{
  volumeInstanceId: string;
  volumeInstanceBackupId: string;
  reason: string;
}> {
  override get message(): string {
    return `Railway did not restore backup ${this.volumeInstanceBackupId} onto volume instance ${this.volumeInstanceId}: ${this.reason}`;
  }
}

/**
 * The backup was not taken in the volume instance's environment. Railway
 * restores a backup only into the project and environment it was taken in.
 */
export class VolumeBackupNotInEnvironment extends Data.TaggedError(
  "Railway.VolumeBackupNotInEnvironment",
)<{
  volumeInstanceId: string;
  volumeInstanceBackupId: string;
  environmentId: string;
}> {
  override get message(): string {
    return `Railway backup ${this.volumeInstanceBackupId} was not taken in environment ${this.environmentId}, where volume instance ${this.volumeInstanceId} is. Railway restores a backup only into the project and environment it was taken in.`;
  }
}

/**
 * The environment has staged changes besides the restore's swap, and the
 * restore's commit would deploy them too.
 */
export class VolumeBackupRestoreBlocked extends Data.TaggedError(
  "Railway.VolumeBackupRestoreBlocked",
)<{
  environmentId: string;
  staged: ReadonlyArray<string>;
  restoredVolumeId?: string;
}> {
  override get message(): string {
    const shown = this.staged.slice(0, 5).join(", ");
    const more = this.staged.length > 5 ? `, and ${this.staged.length - 5} more` : "";
    const staged = `${shown}${more}`;
    if (this.restoredVolumeId === undefined) {
      return `Environment ${this.environmentId} already has staged changes (${staged}). restoreVolumeBackup commits the environment's staged changes, so it would deploy these too. Deploy or discard them in the Railway dashboard, then restore again.`;
    }
    return `Railway staged the restore's swap to volume ${this.restoredVolumeId} in environment ${this.environmentId}, but other changes are staged there too (${staged}), so Alchemy did not commit them. In the Railway dashboard, deploy them together with the swap, or discard the others and deploy the swap. Restoring again would copy the backup into another volume.`;
  }
}

type CloudBackup = UnwrapPlan<ReturnType<typeof backupFields>>;
type CloudInstance = UnwrapPlan<ReturnType<typeof volumeFields>>;

const goneState = (state: VolumeState | null | undefined) =>
  state === "DELETED" || state === "DELETING";

const transientState = (state: VolumeState | null | undefined) =>
  state === "UPDATING" ||
  state === "MIGRATING" ||
  state === "MIGRATION_PENDING" ||
  state === "RESTORING";

const isGoneInstance = (instance: CloudInstance | undefined) =>
  instance === undefined ||
  instance.deletedAt != null ||
  instance.isPendingDeletion ||
  goneState(instance.state);

const uniqueKinds = (kinds: readonly VolumeBackupScheduleKind[]): VolumeBackupScheduleKind[] => {
  const seen = new Set<VolumeBackupScheduleKind>();
  const out: VolumeBackupScheduleKind[] = [];
  for (const kind of kinds) {
    if (seen.has(kind)) continue;
    seen.add(kind);
    out.push(kind);
  }
  return out;
};

/**
 * One schedule write per volume instance at a time. Railway's
 * `volumeInstanceBackupScheduleUpdate` replaces the whole list, so concurrent
 * writers would undo each other.
 */
const withScheduleLock = <A, E, R>(
  volumeInstanceId: string,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  Effect.serviceOption(RailwayClientState).pipe(
    Effect.flatMap(
      Option.match({
        onNone: () => effect,
        onSome: (state) => state.withVolumeScheduleLock(volumeInstanceId, effect),
      }),
    ),
  );

const getScheduleSetter = (volumeInstanceId: string, fqn: string) =>
  Effect.serviceOption(RailwayClientState).pipe(
    Effect.flatMap(
      Option.match({
        onNone: () => Effect.succeed<VolumeScheduleSetter | undefined>(undefined),
        onSome: (state) =>
          Ref.get(state.volumeScheduleSetters).pipe(
            Effect.map((all) => {
              const byFqn = Object.hasOwn(all, volumeInstanceId)
                ? all[volumeInstanceId]
                : undefined;
              return byFqn !== undefined && Object.hasOwn(byFqn, fqn) ? byFqn[fqn] : undefined;
            }),
          ),
      }),
    ),
  );

const setScheduleSetter = (volumeInstanceId: string, fqn: string, setter: VolumeScheduleSetter) =>
  Effect.serviceOption(RailwayClientState).pipe(
    Effect.flatMap(
      Option.match({
        onNone: () => Effect.void,
        onSome: (state) =>
          Ref.update(state.volumeScheduleSetters, (all) => {
            const byFqn = Object.hasOwn(all, volumeInstanceId) ? all[volumeInstanceId]! : {};
            return {
              ...all,
              [volumeInstanceId]: { ...byFqn, [fqn]: setter },
            };
          }),
      }),
    ),
  );

const clearScheduleSetter = (volumeInstanceId: string, fqn: string) =>
  Effect.serviceOption(RailwayClientState).pipe(
    Effect.flatMap(
      Option.match({
        onNone: () => Effect.void,
        onSome: (state) =>
          Ref.update(state.volumeScheduleSetters, (all) => {
            const byFqn = Object.hasOwn(all, volumeInstanceId) ? all[volumeInstanceId] : undefined;
            if (byFqn === undefined || !Object.hasOwn(byFqn, fqn)) return all;
            const { [fqn]: _removed, ...restByFqn } = byFqn;
            if (Object.keys(restByFqn).length === 0) {
              const { [volumeInstanceId]: _removedInstance, ...restAll } = all;
              return restAll;
            }
            return { ...all, [volumeInstanceId]: restByFqn };
          }),
      }),
    ),
  );

const applySchedules = (input: {
  volumeInstanceId: string;
  add: readonly VolumeBackupScheduleKind[];
  remove: ReadonlySet<VolumeBackupScheduleKind>;
}) =>
  Effect.gen(function* () {
    const observed = yield* listSchedules(input.volumeInstanceId);
    const next = uniqueKinds([...observed.filter((kind) => !input.remove.has(kind)), ...input.add]);
    if (kindsKey(next) !== kindsKey(observed)) {
      yield* volumeInstanceBackupScheduleUpdate(input.volumeInstanceId, next);
    }
    return next;
  });

/**
 * Schedule kinds the stack's other VolumeBackups on `volumeInstanceId` list, read
 * from their stored props and in-flight schedule updates. Railway keeps one schedule
 * list per volume instance, so a kind stays on while any of them lists it. `skip`
 * names the backup asking.
 */
const kindsListedByOthers = Effect.fn(function* (
  volumeInstanceId: string,
  skip: { fqn: string; instanceId?: string },
) {
  const stack = yield* Stack;
  const stateService = yield* State;
  const state = yield* stateService;
  const clientStateOpt = yield* Effect.serviceOption(RailwayClientState);
  const clientState = Option.getOrUndefined(clientStateOpt);
  const setters =
    clientState !== undefined
      ? yield* Ref.get(clientState.volumeScheduleSetters).pipe(
          Effect.map((all) =>
            Object.hasOwn(all, volumeInstanceId) ? all[volumeInstanceId] : undefined,
          ),
        )
      : undefined;
  const listed = new Set<VolumeBackupScheduleKind>();
  for (const fqn of yield* state.list({ stack: stack.name, stage: stack.stage })) {
    const row = yield* state.get({ stack: stack.name, stage: stack.stage, fqn });
    if (!row || isActionState(row) || row.resourceType !== "Railway.VolumeBackup") continue;
    if (row.status === "deleting" || row.attr?.volumeInstanceId !== volumeInstanceId) continue;
    const asking =
      row.fqn === skip.fqn && (skip.instanceId === undefined || row.instanceId === skip.instanceId);
    if (asking) continue;
    const inFlight =
      setters !== undefined && Object.hasOwn(setters, row.fqn) ? setters[row.fqn] : undefined;
    if (inFlight !== undefined) {
      for (const kind of inFlight.kinds) listed.add(kind);
      continue;
    }
    const kinds: unknown = row.props?.schedules;
    if (Array.isArray(kinds)) for (const kind of kinds) listed.add(kind);
  }
  if (setters !== undefined) {
    for (const [fqn, setter] of Object.entries(setters)) {
      const asking =
        fqn === skip.fqn &&
        (skip.instanceId === undefined || setter.instanceId === skip.instanceId);
      if (asking) continue;
      for (const kind of setter.kinds) listed.add(kind);
    }
  }
  return listed;
});

const kindsKey = (kinds: readonly VolumeBackupScheduleKind[]) =>
  [...kinds].slice().sort().join(",");

const resolveName = (id: string, existing?: string) =>
  Effect.gen(function* () {
    if (existing !== undefined && existing.length > 0) return existing;
    return yield* createRailwayName(id);
  });

const volumeInstanceBackupList = Query.fn((volumeInstanceId: string) =>
  Railway.volumeInstanceBackupList({ volumeInstanceId }).pipe(Query.map(backupFields)),
);

const volumeInstanceBackupScheduleList = Query.fn((volumeInstanceId: string) =>
  Railway.volumeInstanceBackupScheduleList({ volumeInstanceId }).pipe(
    Query.map((schedule) => schedule.kind),
  ),
);

const listBackups = (volumeInstanceId: string) =>
  volumeInstanceBackupList(volumeInstanceId).pipe(
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as CloudBackup[])),
  );

const listSchedules = (volumeInstanceId: string) =>
  volumeInstanceBackupScheduleList(volumeInstanceId).pipe(
    Effect.map((kinds) => uniqueKinds(kinds)),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as VolumeBackupScheduleKind[])),
  );

const toAttrs = (
  backup: CloudBackup,
  context: {
    volumeInstanceId: string;
    volumeId?: string;
    projectId?: string;
    environmentId?: string;
    schedules?: VolumeBackupScheduleKind[];
  },
): VolumeBackup["Attributes"] => ({
  volumeInstanceBackupId: backup.id,
  volumeInstanceId: context.volumeInstanceId,
  volumeId: context.volumeId,
  projectId: context.projectId,
  environmentId: context.environmentId,
  name: backup.name ?? "",
  createdAt: backup.createdAt,
  expiresAt: backup.expiresAt ?? undefined,
  volumeInstanceSizeMB: backup.volumeInstanceSizeMB ?? undefined,
  scheduleId: backup.scheduleId ?? undefined,
  locked: backup.expiresAt == null,
  schedules: context.schedules ?? [],
});

const findBackup = (backups: readonly CloudBackup[], match: { id?: string; name?: string }) => {
  if (match.id !== undefined && match.id.length > 0) {
    return backups.find((backup) => backup.id === match.id);
  }
  if (match.name !== undefined && match.name.length > 0) {
    return backups.find((backup) => backup.name === match.name);
  }
  return undefined;
};

const readVolumeInstance = Query.fn((id: string) => volumeFields(Railway.volumeInstance({ id })));

const getByInstanceId = (volumeInstanceId: string) =>
  readVolumeInstance(volumeInstanceId).pipe(
    Effect.map((instance): CloudInstance | undefined =>
      isGoneInstance(instance) ? undefined : instance,
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const listVolumeInstances = (environmentId: string, projectId: string) =>
  environmentVolumes(environmentId, projectId, volumeFields).pipe(
    Effect.map((rows) => rows.filter((node) => !isGoneInstance(node))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as CloudInstance[])),
  );

const readWorkflowStatus = Query.fn((workflowId: string) => {
  const workflow = Railway.workflowStatus({ workflowId });
  return { status: workflow.status, error: workflow.error };
});

const workflowIdFields = <E>(result: Query<WorkflowId, E>) => ({ workflowId: result.workflowId });

const volumeInstanceBackupRestore = Query.fn(
  (volumeInstanceBackupId: string, volumeInstanceId: string) =>
    workflowIdFields(
      Railway.volumeInstanceBackupRestore({ volumeInstanceBackupId, volumeInstanceId }),
    ),
);

const volumeInstancePITRRestore = Query.fn(
  (args: {
    volumeInstanceId: string;
    targetTimestamp: string;
    newServiceName?: string;
    sourceRepoPath?: string;
  }) => workflowIdFields(Railway.volumeInstancePITRRestore(args)),
);

const volumeInstanceBackupCreate = Query.fn((volumeInstanceId: string, name: string) =>
  workflowIdFields(Railway.volumeInstanceBackupCreate({ volumeInstanceId, name })),
);

const volumeInstanceBackupDelete = retryDeleteOnShortRateLimit(
  Query.fn((volumeInstanceBackupId: string, volumeInstanceId: string) =>
    workflowIdFields(
      Railway.volumeInstanceBackupDelete({ volumeInstanceBackupId, volumeInstanceId }),
    ),
  ),
);

const volumeInstanceBackupLock = Query.fn(
  (volumeInstanceBackupId: string, volumeInstanceId: string) =>
    Railway.volumeInstanceBackupLock({ volumeInstanceBackupId, volumeInstanceId }),
);

const volumeInstanceBackupScheduleUpdate = Query.fn(
  (volumeInstanceId: string, kinds: ReadonlyArray<VolumeInstanceBackupScheduleKind>) =>
    Railway.volumeInstanceBackupScheduleUpdate({ volumeInstanceId, kinds }),
);

const backupPollSchedule = Schedule.min([
  Schedule.exponential("2 seconds", 1.5),
  Schedule.spaced("5 seconds"),
]);

// Railway answers workflowStatus with Not Authorized for workspace tokens, so
// the first such answer returns "unknown" and the caller observes the backup
// list instead.
const waitForWorkflow = (workflowId: string) =>
  Effect.gen(function* () {
    const result = yield* readWorkflowStatus(workflowId).pipe(
      Effect.catchTag("RailwayForbidden", () => Effect.undefined),
    );
    if (result === undefined || result.status === "NotFound") return "unknown" as const;
    if (result.status === "Complete") return "complete" as const;
    if (result.status === "Error") {
      return yield* new VolumeBackupWorkflowFailed({
        workflowId,
        error: result.error ?? "backup workflow failed",
      });
    }
    return "pending" as const;
  }).pipe(
    Effect.repeat({
      schedule: backupPollSchedule,
      until: (status) => status !== "pending",
      times: 8,
    }),
    Effect.map((status) => (status === "pending" ? ("unknown" as const) : status)),
  );

const instanceReady = (instance: CloudInstance | undefined) =>
  instance !== undefined &&
  !isGoneInstance(instance) &&
  !transientState(instance.state) &&
  instance.state !== "ERROR";

const waitUntilReady = (volumeInstanceId: string) =>
  getByInstanceId(volumeInstanceId).pipe(
    Effect.repeat({
      schedule: backupPollSchedule,
      until: instanceReady,
      times: 8,
    }),
  );

const waitForBackup = (input: {
  volumeInstanceId: string;
  name: string;
  previousIds: ReadonlySet<string>;
}) =>
  listBackups(input.volumeInstanceId).pipe(
    Effect.map((backups) => {
      const candidates = backups.filter((backup) => !input.previousIds.has(backup.id));
      return (
        findBackup(candidates, { name: input.name }) ??
        candidates.find((backup) => backup.scheduleId == null)
      );
    }),
    Effect.repeat({
      schedule: backupPollSchedule,
      until: (found) => found !== undefined,
      times: 8,
    }),
  );

const ifInstanceGone = <A, E>(volumeInstanceId: string, error: E, onGone: A) =>
  getByInstanceId(volumeInstanceId).pipe(
    Effect.flatMap((after) =>
      after === undefined || isGoneInstance(after) ? Effect.succeed(onGone) : Effect.fail(error),
    ),
  );

const listBackupsIfInstanceLive = (volumeInstanceId: string) =>
  Effect.gen(function* () {
    const instance = yield* getByInstanceId(volumeInstanceId);
    if (instance === undefined || isGoneInstance(instance)) return undefined;
    return yield* listBackups(volumeInstanceId).pipe(
      Effect.catchTag("RailwayForbidden", (error) =>
        ifInstanceGone(volumeInstanceId, error, undefined),
      ),
    );
  });

const waitUntilGone = (volumeInstanceId: string, volumeInstanceBackupId: string) =>
  listBackupsIfInstanceLive(volumeInstanceId).pipe(
    Effect.map(
      (backups) =>
        backups === undefined || !backups.some((backup) => backup.id === volumeInstanceBackupId),
    ),
    Effect.repeat({
      schedule: Schedule.spaced("3 seconds"),
      until: (gone) => gone,
      times: 5,
    }),
    Effect.flatMap((gone) =>
      gone
        ? Effect.void
        : Effect.fail(
            new ResourceDeletionPending({
              resourceType: "VolumeBackup",
              resourceId: volumeInstanceBackupId,
            }),
          ),
    ),
  );

const otherEnvironment = (props: object) => {
  const environment = "environment" in props ? props.environment : undefined;
  const volume = "volume" in props ? props.volume : undefined;
  const requested = environmentIdOf(environment);
  const own = environmentIdOf(volume);
  return requested !== undefined && own !== undefined && requested !== own;
};

const observeInstance = Effect.fn(function* (input: {
  volumeInstanceId?: string;
  volumeId?: string;
  projectId?: string;
  environmentId?: string;
}) {
  if (input.volumeInstanceId !== undefined && input.volumeInstanceId.length > 0) {
    const byId = yield* getByInstanceId(input.volumeInstanceId);
    if (
      byId !== undefined &&
      (input.environmentId === undefined || byId.environmentId === input.environmentId)
    ) {
      return byId;
    }
  }
  if (
    input.environmentId !== undefined &&
    input.projectId !== undefined &&
    input.volumeId !== undefined
  ) {
    const instances = yield* listVolumeInstances(input.environmentId, input.projectId);
    return instances.find((instance) => instance.volumeId === input.volumeId);
  }
  return undefined;
});

const readStagedChanges = Query.fn(
  (environmentId: string) => Railway.environmentStagedChanges({ environmentId }).patch,
);

const commitStagedChanges = Query.fn((environmentId: string) =>
  Railway.environmentPatchCommitStaged({ environmentId, skipDeploys: false }),
);

const readLatestDeployment = Query.fn((environmentId: string, serviceId: string) => {
  const instance = Railway.serviceInstance({ environmentId, serviceId });
  return instance.latestDeployment.pipe(Query.map((d) => ({ id: d.id, status: d.status })));
});

const latestDeployment = (environmentId: string, serviceId: string) =>
  readLatestDeployment(environmentId, serviceId).pipe(
    Effect.map((deployment) => deployment ?? undefined),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const deploySettled = (status: string) =>
  status === "SUCCESS" ||
  status === "SLEEPING" ||
  status === "FAILED" ||
  status === "CRASHED" ||
  status === "REMOVED" ||
  status === "SKIPPED" ||
  status === "NEEDS_APPROVAL";

// The swap a restore stages: the new volume mounted on the service and the old
// volume's mount cleared.
const restoreSwap = (patch: EnvironmentConfig, from: { serviceId: string; volumeId: string }) => {
  const mounts = patch.services?.[from.serviceId]?.volumeMounts ?? {};
  return Object.entries(patch.volumes ?? {}).find(
    ([volumeId, volume]) =>
      volumeId !== from.volumeId &&
      volume?.isCreated === true &&
      mounts[volumeId]?.mountPath != null,
  )?.[0];
};

const stagedPaths = (patch: EnvironmentConfig, skip: ReadonlySet<string> = new Set()) => {
  const walk = (value: unknown, path: string): string[] => {
    if (skip.has(path)) return [];
    if (value === null || typeof value !== "object" || Array.isArray(value)) return [path];
    return Object.entries(value).flatMap(([name, child]) => walk(child, `${path}.${name}`));
  };
  return Object.entries(patch).flatMap(([name, value]) =>
    value === null ? [] : walk(value, name),
  );
};

/**
 * Restore a volume instance from a backup, like `railway backup restore`.
 * Railway copies the backup into a new volume and stages a swap onto the
 * service. Alchemy commits the swap, which redeploys the service. The old
 * volume is left unmounted.
 *
 * Unlike the CLI, it fails with `Railway.VolumeBackupRestoreBlocked` when the
 * environment has other staged changes. A backup from another environment
 * fails with `Railway.VolumeBackupNotInEnvironment`.
 *
 * Each wait is bounded at about 60 s. Returns the restored volume and the
 * redeploy's latest status. Fails with `Railway.VolumeBackupRestoreFailed`
 * when the volume instance is gone or unmounted, the swap is not staged in
 * time, the restored volume is not mounted in time, or the redeploy fails.
 */
export const restoreVolumeBackup = Effect.fn(function* (input: {
  volumeInstanceId: string;
  volumeInstanceBackupId: string;
}) {
  const failed = (reason: string) => new VolumeBackupRestoreFailed({ ...input, reason });
  const instance = yield* getByInstanceId(input.volumeInstanceId);
  if (instance === undefined) return yield* failed("the volume instance is gone");
  const serviceId = instance.serviceId;
  if (serviceId == null) return yield* failed("the volume instance is not mounted on a service");
  const { environmentId } = instance;
  const holdsBackup = (volumeInstanceId: string) =>
    listBackups(volumeInstanceId).pipe(
      Effect.map((backups) => backups.some((backup) => backup.id === input.volumeInstanceBackupId)),
    );
  if (!(yield* holdsBackup(instance.id))) {
    const local = yield* listVolumeInstances(environmentId, instance.volume.projectId);
    let found = false;
    for (const row of local) {
      if (row.id === instance.id) continue;
      if (yield* holdsBackup(row.id)) {
        found = true;
        break;
      }
    }
    if (!found) return yield* new VolumeBackupNotInEnvironment({ ...input, environmentId });
  }
  const previous = yield* latestDeployment(environmentId, serviceId);
  const stagedBefore = yield* readStagedChanges(environmentId);
  const already = stagedPaths(stagedBefore);
  if (already.length > 0) {
    return yield* new VolumeBackupRestoreBlocked({ environmentId, staged: already });
  }

  const waitForStagedCopy = readStagedChanges(environmentId).pipe(
    Effect.map((patch) => ({
      patch,
      volumeId: restoreSwap(patch, { serviceId, volumeId: instance.volumeId }),
    })),
    Effect.repeat({
      schedule: Schedule.spaced("6 seconds"),
      until: (observed) => observed.volumeId !== undefined,
      times: 5,
    }),
  );

  let { workflowId } = yield* volumeInstanceBackupRestore(
    input.volumeInstanceBackupId,
    input.volumeInstanceId,
  );
  let copied = yield* waitForStagedCopy;
  // Railway now and then accepts a restore without staging the copied volume
  // until the restore is sent again, and sending it twice stages a single copy.
  if (copied.volumeId === undefined) {
    workflowId = (yield* volumeInstanceBackupRestore(
      input.volumeInstanceBackupId,
      input.volumeInstanceId,
    )).workflowId;
    copied = yield* waitForStagedCopy;
  }
  const staged = copied.volumeId;
  if (staged === undefined) {
    return yield* failed(
      "Railway has not staged the restored volume within 60 seconds. When the copy finishes, the swap appears as staged changes on the environment: deploy them to finish the restore",
    );
  }

  const others = stagedPaths(
    copied.patch,
    new Set([
      `volumes.${staged}`,
      `services.${serviceId}.volumeMounts.${staged}`,
      `services.${serviceId}.volumeMounts.${instance.volumeId}`,
    ]),
  );
  if (others.length > 0) {
    return yield* new VolumeBackupRestoreBlocked({
      environmentId,
      staged: others,
      restoredVolumeId: staged,
    });
  }

  yield* withEnvironmentConfigLock(environmentId, commitStagedChanges(environmentId));

  const observeRestored = Effect.gen(function* () {
    const instances = yield* listVolumeInstances(environmentId, instance.volume.projectId);
    const restored = instances.find((row) => row.volumeId === staged);
    const deployment = yield* latestDeployment(environmentId, serviceId);
    return {
      restored: restored?.serviceId === serviceId && instanceReady(restored) ? restored : undefined,
      deployment: deployment?.id === previous?.id ? undefined : deployment,
    };
  });
  const settled = yield* observeRestored.pipe(
    Effect.repeat({
      schedule: Schedule.spaced("6 seconds"),
      until: (observed) =>
        observed.restored !== undefined &&
        observed.deployment !== undefined &&
        deploySettled(observed.deployment.status),
      times: 10,
    }),
  );
  if (settled.restored === undefined) {
    return yield* failed(
      `the staged changes were committed, but Railway has not mounted the restored volume ${staged} within 60 seconds`,
    );
  }
  const status = settled.deployment?.status;
  if (status === "FAILED" || status === "CRASHED") {
    return yield* failed(
      `the restored volume ${staged} is mounted, but the service's redeploy ${settled.deployment?.id} ended ${status}`,
    );
  }
  return {
    workflowId,
    volumeId: staged,
    volumeInstanceId: settled.restored.id,
    deploymentId: settled.deployment?.id,
    deploymentStatus: status,
  };
});

/**
 * Start a point-in-time restore. Railway forks a new Postgres or MySQL service
 * from the source archive and leaves the source online.
 *
 * Caution: the restored service reads the archive with a read-write credential,
 * so anyone who can see its variables can write to the source's archive.
 *
 * It returns once Railway accepts the restore and never waits for the new
 * service. A workflow failure it observes fails with
 * `Railway.VolumeBackupWorkflowFailed`.
 */
export const restoreVolumePITR = Effect.fn(function* (input: {
  volumeInstanceId: string;
  targetTimestamp: string;
  newServiceName?: string;
  sourceRepoPath?: string;
}) {
  const result = yield* volumeInstancePITRRestore({
    volumeInstanceId: input.volumeInstanceId,
    targetTimestamp: input.targetTimestamp,
    ...(input.newServiceName !== undefined ? { newServiceName: input.newServiceName } : {}),
    ...(input.sourceRepoPath !== undefined ? { sourceRepoPath: input.sourceRepoPath } : {}),
  });
  if (result.workflowId != null && result.workflowId.length > 0) {
    yield* waitForWorkflow(result.workflowId);
  }
  return result;
});

export const VolumeBackupProvider = () =>
  Provider.succeed(VolumeBackup, {
    stables: [
      "volumeInstanceBackupId",
      "volumeInstanceId",
      "volumeId",
      "projectId",
      "environmentId",
      "createdAt",
    ],
    nuke: {
      dependsOn: [
        "Railway.Volume",
        "Railway.Postgres",
        "Railway.MySQL",
        "Railway.Mongo",
        "Railway.Redis",
        "Railway.Template",
        "Railway.Environment",
        "Railway.Project",
      ],
    },

    diff: Effect.fn(function* ({ id, news, olds, output }) {
      if (news === undefined || output === undefined) return undefined;
      const environment = "environment" in news ? news.environment : undefined;
      const volume = "volume" in news ? news.volume : undefined;
      const name = "name" in news ? news.name : undefined;
      const nextEnv = environmentIdOf(environment);
      const environmentChanged =
        nextEnv !== undefined &&
        output.environmentId !== undefined &&
        nextEnv !== output.environmentId;
      const nextInstance = idOf(volume, "volumeInstanceId");
      const instancePending = volume !== undefined && nextInstance === undefined;
      const instanceChanged =
        nextInstance !== undefined &&
        !otherEnvironment(news) &&
        nextInstance !== output.volumeInstanceId;
      const nextVolumeId = idOf(volume, "volumeId");
      const volumeChanged =
        nextVolumeId !== undefined &&
        output.volumeId !== undefined &&
        nextVolumeId !== output.volumeId;
      if (!isResolved(name)) {
        return { action: "replace" as const };
      }
      const resolvedName = yield* resolveName(
        id,
        name ?? (olds?.name === undefined ? output.name : undefined),
      );
      const nameChanged = resolvedName !== output.name;
      // Create-first: deleting the old snapshot first could lose the only backup.
      if (
        placementPending(news) ||
        instancePending ||
        idPending(volume, "volumeId") ||
        environmentChanged ||
        instanceChanged ||
        volumeChanged ||
        nameChanged
      ) {
        return { action: "replace" as const };
      }
      return undefined;
    }),

    read: Effect.fn(function* ({ id, olds, output }) {
      const volumeId =
        output?.volumeId ?? (olds !== undefined ? idOf(olds.volume, "volumeId") : undefined);
      const projectId =
        output?.projectId ?? (olds !== undefined ? projectIdOf(olds.volume) : undefined);
      const environmentId =
        output?.environmentId ??
        (olds !== undefined
          ? (environmentIdOf(olds.environment) ?? environmentIdOf(olds.volume))
          : undefined);
      let volumeInstanceId =
        output?.volumeInstanceId ??
        (olds !== undefined && !otherEnvironment(olds)
          ? idOf(olds.volume, "volumeInstanceId")
          : undefined);
      if (volumeInstanceId === undefined && olds !== undefined && otherEnvironment(olds)) {
        volumeInstanceId = (yield* observeInstance({
          volumeInstanceId: undefined,
          volumeId,
          projectId,
          environmentId,
        }))?.id;
      }
      const name = yield* resolveName(id, output?.name ?? olds?.name);
      if (volumeInstanceId === undefined) return undefined;
      const backups = yield* listBackups(volumeInstanceId).pipe(
        Effect.catchTag("RailwayForbidden", (error) =>
          ifInstanceGone(volumeInstanceId, error, undefined),
        ),
      );
      if (backups === undefined) return undefined;
      const found = findBackup(backups, { id: output?.volumeInstanceBackupId, name });
      if (found === undefined) return undefined;
      const schedules = yield* listSchedules(volumeInstanceId).pipe(
        Effect.catchTag("RailwayForbidden", (error) =>
          ifInstanceGone(volumeInstanceId, error, undefined),
        ),
      );
      if (schedules === undefined) return undefined;
      const attrs = toAttrs(found, {
        volumeInstanceId,
        volumeId,
        projectId,
        environmentId,
        schedules,
      });
      if (output !== undefined) return attrs;
      return olds?.name === undefined && matchesAlchemyPhysicalName(found.name ?? undefined)
        ? attrs
        : Unowned(attrs);
    }),

    list: () =>
      listInOwnedProjects(
        "volume",
        ({ project, environmentIds, owns }) =>
          Effect.gen(function* () {
            const instances = (yield* volumeInstancesIn(
              project.projectId,
              environmentIds,
              volumeFields,
            ))
              .flat()
              .filter(
                (instance) =>
                  !isGoneInstance(instance) &&
                  owns(
                    "volume",
                    { id: instance.volumeId || instance.volume.id, name: instance.volume.name },
                    instance.environmentId,
                  ),
              );
            const nested = yield* Effect.forEach(instances, (instance) =>
              Effect.gen(function* () {
                const backups = yield* listBackups(instance.id).pipe(
                  Effect.catchTag("RailwayForbidden", (error) =>
                    ifInstanceGone(instance.id, error, undefined),
                  ),
                );
                if (backups === undefined) return [];
                const owned = backups.filter((backup) =>
                  matchesAlchemyPhysicalName(backup.name ?? undefined),
                );
                if (owned.length === 0) return [];
                const schedules = yield* listSchedules(instance.id).pipe(
                  Effect.catchTag("RailwayForbidden", (error) =>
                    ifInstanceGone(instance.id, error, undefined),
                  ),
                );
                if (schedules === undefined) return [];
                return owned.map((backup) =>
                  toAttrs(backup, {
                    volumeInstanceId: instance.id,
                    volumeId: instance.volumeId,
                    projectId: instance.volume.projectId,
                    environmentId: instance.environmentId,
                    schedules,
                  }),
                );
              }),
            );
            return nested.flat();
          }),
        (row) => row.volumeInstanceBackupId,
      ),

    reconcile: Effect.fn(function* ({ id, fqn, instanceId, news, olds, output }) {
      const props = news;
      const environmentId =
        environmentIdOf(props.environment) ??
        environmentIdOf(props.volume) ??
        output?.environmentId;
      const projectId = projectIdOf(props.volume) ?? output?.projectId;
      const volumeId = idOf(props.volume, "volumeId") ?? output?.volumeId;
      let volumeInstanceId =
        (otherEnvironment(props) ? undefined : idOf(props.volume, "volumeInstanceId")) ??
        output?.volumeInstanceId;

      const instance = yield* observeInstance({
        volumeInstanceId,
        volumeId,
        projectId,
        environmentId,
      });
      volumeInstanceId = instance?.id ?? (otherEnvironment(props) ? undefined : volumeInstanceId);
      if (volumeInstanceId === undefined || volumeInstanceId.length === 0) {
        return yield* new VolumeBackupVolumeRequired({
          message: "VolumeBackup requires a resolved Railway.Volume (volumeInstanceId)",
        });
      }

      const name = yield* resolveName(
        id,
        props.name ?? (olds === undefined || olds.name === undefined ? output?.name : undefined),
      );
      const resolvedVolumeId = instance?.volumeId ?? volumeId;
      const resolvedProjectId = instance?.volume.projectId ?? projectId;
      const resolvedEnvironmentId = instance?.environmentId ?? environmentId;
      const adoptTarget = yield* ownership.resolveAdopt(fqn);
      yield* ownership.beforeWriteToVolume(
        {
          environmentId: resolvedEnvironmentId,
          volumeId: resolvedVolumeId,
          volumeName: instance?.volume.name,
          resourceType: "Railway.VolumeBackup",
        },
        { adopt: adoptTarget },
      );

      const guardColdAdoption = Effect.fnUntraced(function* (found: CloudBackup) {
        if (
          output?.volumeInstanceBackupId !== undefined &&
          output.volumeInstanceBackupId.length > 0
        ) {
          return found;
        }
        const adoptable =
          (props.name === undefined && matchesAlchemyPhysicalName(found.name ?? undefined)) ||
          adoptTarget;
        if (!adoptable) {
          return yield* refuseRacedCreate(
            { id: found.id },
            {
              name,
              resourceType: "Railway.VolumeBackup",
              logicalId: id,
            },
          );
        }
        return found;
      });

      let current: CloudBackup | undefined;
      const existing = yield* listBackups(volumeInstanceId);
      current = findBackup(existing, { id: output?.volumeInstanceBackupId, name });
      if (current !== undefined) {
        current = yield* guardColdAdoption(current);
      }

      if (current === undefined) {
        const ready = yield* waitUntilReady(volumeInstanceId);
        if (ready === undefined || isGoneInstance(ready)) {
          return yield* new VolumeBackupNotCreated({ resourceName: name, volumeInstanceId });
        }
        const instanceId = volumeInstanceId;
        let attempts = 0;
        const ensure = Effect.gen(function* () {
          const observed = attempts++ === 0 ? existing : yield* listBackups(instanceId);
          const ours = findBackup(observed, { id: output?.volumeInstanceBackupId, name });
          if (ours !== undefined) return yield* guardColdAdoption(ours);
          const previousIds = new Set(observed.map((backup) => backup.id));
          const created = yield* volumeInstanceBackupCreate(instanceId, name);
          if (created.workflowId != null && created.workflowId.length > 0) {
            yield* waitForWorkflow(created.workflowId);
          }
          return yield* waitForBackup({ volumeInstanceId: instanceId, name, previousIds });
        });
        // Railway runs one backup at a time per volume and refuses another with
        // "Backup already in progress".
        current = yield* ensure.pipe(
          Effect.retry({
            while: (e) => e._tag === "RailwayVolumeBackupInProgress",
            times: 10,
            schedule: Schedule.spaced("5 seconds"),
          }),
        );
      }

      if (current === undefined) {
        return yield* new VolumeBackupNotCreated({ resourceName: name, volumeInstanceId });
      }

      if (props.lock === true && current.expiresAt != null) {
        const backupId = current.id;
        yield* volumeInstanceBackupLock(backupId, volumeInstanceId);
        const locked = yield* listBackups(volumeInstanceId).pipe(
          Effect.map((backups) => findBackup(backups, { id: backupId, name })),
        );
        if (locked !== undefined) current = locked;
      }

      let schedules: VolumeBackupScheduleKind[] | undefined;
      if (props.schedules !== undefined || (olds?.schedules?.length ?? 0) > 0) {
        const requestedSchedules = props.schedules ?? [];
        schedules = yield* withScheduleLock(
          volumeInstanceId,
          Effect.gen(function* () {
            const desired = uniqueKinds(requestedSchedules);
            const unlisted = (olds?.schedules ?? []).filter((kind) => !desired.includes(kind));
            const others =
              unlisted.length > 0
                ? yield* kindsListedByOthers(volumeInstanceId, { fqn })
                : new Set<VolumeBackupScheduleKind>();
            const dropped = new Set(unlisted.filter((kind) => !others.has(kind)));
            const next = yield* applySchedules({ volumeInstanceId, add: desired, remove: dropped });
            yield* setScheduleSetter(volumeInstanceId, fqn, { instanceId, kinds: desired });
            return next;
          }),
        );
      }
      schedules ??= yield* listSchedules(volumeInstanceId);

      return toAttrs(current, {
        volumeInstanceId,
        volumeId: resolvedVolumeId,
        projectId: resolvedProjectId,
        environmentId: resolvedEnvironmentId,
        schedules,
      });
    }),

    delete: Effect.fn(function* ({ fqn, instanceId, olds, output, force }) {
      const volumeInstanceBackupId = output.volumeInstanceBackupId;
      const volumeInstanceId = output.volumeInstanceId;
      if (volumeInstanceBackupId.length === 0 || volumeInstanceId.length === 0) {
        return;
      }
      if (force === true) {
        const instance = yield* getByInstanceId(volumeInstanceId);
        if (instance !== undefined && !isGoneInstance(instance)) {
          yield* ownership.beforeWriteToVolume(
            {
              environmentId: instance.environmentId,
              volumeId: instance.volumeId,
              volumeName: instance.volume.name,
              resourceType: "Railway.VolumeBackup",
            },
            { adopt: false, force },
          );
        }
      }
      if (instanceId.length > 0) {
        yield* withScheduleLock(
          volumeInstanceId,
          Effect.gen(function* () {
            const setter = yield* getScheduleSetter(volumeInstanceId, fqn);
            const successor =
              setter !== undefined && setter.instanceId !== instanceId
                ? new Set(setter.kinds)
                : new Set<VolumeBackupScheduleKind>();
            if (setter !== undefined && setter.instanceId === instanceId) {
              yield* clearScheduleSetter(volumeInstanceId, fqn);
            }
            const candidates = (olds?.schedules ?? []).filter((kind) => !successor.has(kind));
            const others =
              candidates.length > 0
                ? yield* kindsListedByOthers(volumeInstanceId, { fqn, instanceId })
                : new Set<VolumeBackupScheduleKind>();
            const ours = new Set(candidates.filter((kind) => !others.has(kind)));
            if (ours.size > 0) {
              yield* applySchedules({ volumeInstanceId, add: [], remove: ours }).pipe(
                Effect.catchTags({
                  RailwayNotFound: () => Effect.void,
                  RailwayForbidden: (error) => ifInstanceGone(volumeInstanceId, error, undefined),
                }),
              );
            }
          }),
        );
      }
      // Railway answers a delete of a missing backup with Not Authorized, so look
      // first.
      const send = Effect.gen(function* () {
        const backups = yield* listBackupsIfInstanceLive(volumeInstanceId);
        if (
          backups === undefined ||
          !backups.some((backup) => backup.id === volumeInstanceBackupId)
        ) {
          return false;
        }
        const deleted = yield* volumeInstanceBackupDelete(
          volumeInstanceBackupId,
          volumeInstanceId,
        ).pipe(
          Effect.catchTags({
            RailwayNotFound: () => Effect.succeed({ workflowId: null as string | null }),
            RailwayForbidden: (error) =>
              listBackupsIfInstanceLive(volumeInstanceId).pipe(
                Effect.flatMap((remaining) =>
                  remaining === undefined ||
                  !remaining.some((backup) => backup.id === volumeInstanceBackupId)
                    ? Effect.succeed({ workflowId: null as string | null })
                    : Effect.fail(error),
                ),
              ),
          }),
        );
        if (deleted.workflowId != null && deleted.workflowId.length > 0) {
          yield* waitForWorkflow(deleted.workflowId);
        }
        return true;
      });
      // Railway runs one backup deletion at a time per volume, and now and then
      // keeps listing a backup whose delete it accepted until the delete is sent
      // again.
      yield* send.pipe(
        Effect.retry({
          while: (e) => e._tag === "RailwayVolumeBackupDeletionInProgress",
          times: 10,
          schedule: Schedule.spaced("5 seconds"),
        }),
        Effect.flatMap((sent) =>
          sent ? waitUntilGone(volumeInstanceId, volumeInstanceBackupId) : Effect.void,
        ),
        Effect.retry({
          while: (e) => e._tag === "Railway.ResourceDeletionPending",
          times: 2,
          schedule: Schedule.spaced("2 seconds"),
        }),
      );
    }),
  });

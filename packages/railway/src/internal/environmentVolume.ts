import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import { Railway, type EnvironmentConfig, type VolumeInstance } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import {
  BATCH_PAGE,
  collect,
  deleteResendingOnGatewayError,
  environmentPatchCommit,
  environmentsPlan,
  environmentVolumes,
  forEachEnvironment,
  inOrder,
  isOutcomeUnknown,
  liveEnvironmentVolumes,
  projectEnvironments,
  readsAgainSeparately,
  ResourceDeletionPending,
  waitUntilDeleted,
  wholeConnection,
} from "../GraphQL.ts";
import { retryDeleteOnShortRateLimit, withEnvironmentConfigLock } from "../transient.ts";

const volumeSelection = <E>(instance: Query<VolumeInstance, E>) => ({
  volumeId: instance.volumeId,
  deletedAt: instance.deletedAt,
  isPendingDeletion: instance.isPendingDeletion,
  state: instance.state,
});

type VolumeRow = UnwrapPlan<ReturnType<typeof volumeSelection>>;

/**
 * Treats a non-empty `deletedAt` (including Railway's 48-hour pending-deletion
 * timestamp) or a `DELETED`/`DELETING` state as removed from that environment;
 * `holds` below keeps `isPendingDeletion` instances counted as still holding
 * the project-level volume.
 */
const isGone = (row: VolumeRow) =>
  (typeof row.deletedAt === "string" && row.deletedAt.length > 0) ||
  row.state === "DELETED" ||
  row.state === "DELETING";

/**
 * An instance removed through the environment config stays listed, pending
 * deletion, for 48 hours, and Railway ignores a `volumeDelete` while any
 * environment lists one.
 */
const holds = (row: VolumeRow) =>
  row.state !== "DELETED" &&
  row.state !== "DELETING" &&
  (row.isPendingDeletion === true || !isGone(row));

/** A fork's config names the volume before the fork lists its instance. */
const configDeclares = (config: EnvironmentConfig, volumeId: string) => {
  const entry = config.volumes?.[volumeId];
  return entry != null && entry.isDeleted !== true;
};

const readVolumeInstance = Query.fn((id: string) =>
  volumeSelection(Railway.volumeInstance({ id })),
);

const volumeDelete = retryDeleteOnShortRateLimit(
  Query.fn((volumeId: string) => Railway.volumeDelete({ volumeId })),
);

const goneFrom = (environmentId: string, projectId: string, volumeId: string) =>
  environmentVolumes(environmentId, projectId, volumeSelection).pipe(
    Effect.map((rows) => !rows.some((row) => row.volumeId === volumeId && !isGone(row))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
  );

/**
 * The project's environment list can lag a deletion, so read the environment
 * itself.
 */
const readEnvironmentState = Query.fn((id: string, projectId: string) => {
  const environment = Railway.environment({ id, projectId });
  return { deletedAt: environment.deletedAt, config: environment.config };
});

const readEnvironmentHoldings = Query.fn((ids: ReadonlyArray<string>, projectId: string) =>
  environmentsPlan(ids, (id) => {
    const environment = Railway.environment({ id, projectId });
    return {
      deletedAt: environment.deletedAt,
      config: environment.config,
      volumes: environment.volumeInstances({ first: BATCH_PAGE }).pipe(Query.map(volumeSelection)),
    };
  }),
);

type EnvironmentHoldings = Effect.Success<ReturnType<typeof readEnvironmentHoldings>>[string];

/**
 * The other environments that hold the volume. A fork copies volume instances
 * under the same volume id, so a volume can live on in a fork. An environment
 * whose volumes cannot be read counts as holding one.
 */
const otherHolders = (input: { volumeId: string; environmentId: string; projectId: string }) =>
  Effect.gen(function* () {
    const environments = yield* projectEnvironments(input.projectId, (environment) => ({
      id: environment.id,
      deletedAt: environment.deletedAt,
    }));
    const others = environments
      .filter(
        (environment) => environment.deletedAt == null && environment.id !== input.environmentId,
      )
      .map((environment) => environment.id);
    const readBatch = (ids: ReadonlyArray<string>) =>
      readEnvironmentHoldings(ids, input.projectId).pipe(Effect.map((read) => inOrder(ids, read)));
    const complete = (id: string, read: EnvironmentHoldings) =>
      Effect.gen(function* () {
        if (read.deletedAt != null) return false;
        if (configDeclares(read.config, input.volumeId)) return true;
        return yield* wholeConnection(
          read.volumes,
          liveEnvironmentVolumes(id, input.projectId, volumeSelection),
        ).pipe(
          Effect.map((rows) => rows.some((row) => row.volumeId === input.volumeId && holds(row))),
          Effect.catchTags({
            RailwayForbidden: () => Effect.succeed(true),
            RailwayNotFound: () => Effect.succeed(false),
          }),
        );
      });
    const readEachSeparately = (id: string) =>
      Effect.gen(function* () {
        const state = yield* readEnvironmentState(id, input.projectId).pipe(
          Effect.catchTag("RailwayNotFound", () => Effect.undefined),
        );
        if (state === undefined || state.deletedAt != null) return false;
        if (configDeclares(state.config, input.volumeId)) return true;
        return yield* liveEnvironmentVolumes(id, input.projectId, volumeSelection).pipe(
          Effect.map((rows) => rows.some((row) => row.volumeId === input.volumeId && holds(row))),
          Effect.catchTag("RailwayNotFound", () => Effect.succeed(false)),
        );
      }).pipe(Effect.catchTag("RailwayForbidden", () => Effect.succeed(true)));
    const held = yield* forEachEnvironment(others, readBatch, complete, (id) =>
      readBatch([id]).pipe(
        Effect.flatMap(([read]) => complete(id, read!)),
        Effect.catchIf(readsAgainSeparately, () => readEachSeparately(id)),
      ),
    );
    return others.filter((_, index) => held[index] === true);
  }).pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as string[])));

const pendingIn = (input: { volumeId: string; environmentId: string; projectId: string }) =>
  environmentVolumes(input.environmentId, input.projectId, volumeSelection).pipe(
    Effect.map((rows) =>
      rows.some(
        (row) => row.volumeId === input.volumeId && row.isPendingDeletion === true && holds(row),
      ),
    ),
    Effect.catchTags({
      RailwayNotFound: () => Effect.succeed(false),
      RailwayForbidden: () => Effect.succeed(true),
    }),
  );

const held = (input: { volumeId: string; environmentId: string; projectId: string }) =>
  Effect.gen(function* () {
    if (yield* pendingIn(input)) return true;
    return (yield* otherHolders(input)).length > 0;
  });

const listedInProject = (projectId: string, volumeId: string) =>
  collect(
    Railway.project({ id: projectId })
      .volumes({ first: 50 })
      .pipe(Query.map((volume) => volume.id)),
  ).pipe(
    Effect.map((ids) => ids.includes(volumeId)),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed(false)),
  );

/**
 * Delete the volume project-wide once no environment holds it. Railway answers a
 * `volumeDelete` sent just after the last environment went with `true` and
 * ignores it, while the same delete about 20 seconds later is applied, so it is
 * sent up to 6 times until the project no longer lists the volume. An
 * environment with a pending-deletion instance counts as holding the volume, and
 * then nothing is sent.
 */
export const deleteVolumeIfOrphaned = Effect.fn(function* (input: {
  volumeId: string;
  environmentId: string;
  projectId: string;
}) {
  if (input.volumeId.length === 0 || input.projectId.length === 0) return;
  const listed = listedInProject(input.projectId, input.volumeId);
  if (!(yield* listed)) return;
  if (yield* held(input)) return;
  for (let send = 0; send < ORPHAN_DELETE_SENDS; send++) {
    if (send > 0 && (yield* held(input))) return;
    const refused = yield* volumeDelete(input.volumeId).pipe(
      Effect.asVoid,
      Effect.catchTags({
        RailwayNotFound: () => Effect.void,
        RailwayForbidden: (error) => Effect.succeed(error),
      }),
      Effect.catchIf(isOutcomeUnknown, (error) => Effect.succeed(error)),
    );
    if (refused?._tag === "RailwayForbidden") {
      if (!(yield* listed)) return;
      return yield* refused;
    }
    const still = yield* listed.pipe(
      Effect.repeat({ schedule: Schedule.spaced("5 seconds"), until: (still) => !still, times: 4 }),
    );
    if (!still) return;
    if (refused !== undefined && send === ORPHAN_DELETE_SENDS - 1) {
      return yield* refused;
    }
  }
  return yield* new ResourceDeletionPending({ resourceType: "Volume", resourceId: input.volumeId });
});

/**
 * Railway deletes a volume asynchronously and can list it for more than a
 * minute under load, so its read-back waits 1 s and then half as long again
 * each time, 10 times (about 113 s).
 */
const volumeDeleteBackoff = Schedule.exponential("1 second", 1.5);

const ORPHAN_DELETE_SENDS = 6;
const ENVIRONMENT_VOLUME_DELETE_SENDS = 4;

/**
 * Delete a volume from one environment. `volumeDelete` removes it from every
 * environment, so it runs only when no other environment holds it. Otherwise
 * only this environment's instance is deleted, through the environment config,
 * and the fork keeps its data. volumeDelete's answer proves nothing, so this
 * waits until the environment no longer lists the instance.
 */
export const deleteVolumeInEnvironment = Effect.fn(function* (input: {
  volumeId: string;
  volumeInstanceId: string;
  environmentId: string;
  projectId: string;
  /** What the environment commit says is deleted, e.g. `volume of my-db`. */
  label: string;
}) {
  const { volumeId, environmentId, projectId } = input;
  if (volumeId.length === 0) return;
  const scoped = environmentId.length > 0 && projectId.length > 0;
  const gone = Effect.gen(function* () {
    if (scoped) return yield* goneFrom(environmentId, projectId, volumeId);
    if (input.volumeInstanceId.length === 0) return true;
    return yield* readVolumeInstance(input.volumeInstanceId).pipe(
      Effect.map(isGone),
      Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
    );
  });
  const observable = scoped || input.volumeInstanceId.length > 0;
  if (observable && (yield* gone)) {
    // A retry after the config commit still owes the project-wide delete.
    if (scoped) yield* deleteVolumeIfOrphaned({ volumeId, environmentId, projectId });
    return;
  }
  if (scoped && (yield* otherHolders({ volumeId, environmentId, projectId })).length > 0) {
    yield* deleteResendingOnGatewayError(
      withEnvironmentConfigLock(
        environmentId,
        environmentPatchCommit({
          environmentId,
          commitMessage: `Alchemy: delete ${input.label}`,
          patch: { volumes: { [volumeId]: { isDeleted: true } } },
        }),
      ).pipe(Effect.catchTag("RailwayNotFound", () => Effect.void)),
      gone,
    );
    yield* waitUntilDeleted("Volume", volumeId, gone, 10, volumeDeleteBackoff);
    yield* deleteVolumeIfOrphaned({ volumeId, environmentId, projectId });
    return;
  }
  yield* deleteResendingOnGatewayError(
    volumeDelete(volumeId).pipe(Effect.catchTag("RailwayNotFound", () => Effect.void)),
    observable ? gone : Effect.succeed(false),
  ).pipe(
    Effect.andThen(waitUntilDeleted("Volume", volumeId, gone, 4, Schedule.spaced("5 seconds"))),
    Effect.retry({
      while: (error) => error._tag === "Railway.ResourceDeletionPending",
      times: ENVIRONMENT_VOLUME_DELETE_SENDS - 1,
    }),
  );
});

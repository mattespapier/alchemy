import type { GqlTransport, OpaqueMapped } from "@distilled.cloud/core/graphql";
import {
  Query,
  type QueryError,
  type UnwrapOpaqueScalar,
  type UnwrapPlan,
} from "@distilled.cloud/core/query";
import {
  Railway,
  type Bucket,
  type Environment,
  type EnvironmentConfig,
  type Group,
  type RailwayForbidden,
  type RailwayGlobalError,
  type RailwayNotFound,
  type SandboxCheckpoint as RailwaySandboxCheckpoint,
  type Service,
  type ServiceInstance,
  type VolumeInstance,
} from "@distilled.cloud/railway";
import { isResolved } from "alchemy/Diff";
import * as Output from "alchemy/Output";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import { queryEnvironmentConfig, RailwayClientState } from "./internal/clientState.ts";
import { deploymentFailureReason } from "./internal/deploymentWait.ts";
import {
  isNoResponse,
  isOutcomeUnknown,
  retryDeleteOnShortRateLimit,
  withEnvironmentConfigLock,
} from "./transient.ts";

export { isNoResponse, isOutcomeUnknown } from "./transient.ts";

/**
 * Collect every node of a connection. `select` projects one node, e.g.
 * `(service) => ({ id: service.id, name: service.name })`.
 */
export const collect = <Item, Error>(connection: Query<ReadonlyArray<Item> | null, Error>) =>
  Stream.runCollect(Query.items(connection)).pipe(Effect.map((items) => Array.from(items)));

/** Every service of a project, projected by `select`. */
export const projectServices = <Mapped>(
  projectId: string,
  select: (service: Query<Service>) => Mapped,
) => collect(Railway.project({ id: projectId }).services({ first: 50 }).pipe(Query.map(select)));

/** Every bucket of a project, projected by `select`. */
export const projectBuckets = <Mapped>(
  projectId: string,
  select: (bucket: Query<Bucket>) => Mapped,
) => collect(Railway.project({ id: projectId }).buckets({ first: 50 }).pipe(Query.map(select)));

/** Every group of a project, projected by `select`. */
export const projectGroups = <Mapped>(projectId: string, select: (group: Query<Group>) => Mapped) =>
  collect(Railway.project({ id: projectId }).groups({ first: 50 }).pipe(Query.map(select)));

/** Input for {@link environmentPatchCommit}. */
export interface EnvironmentPatch {
  /** Railway environment id receiving the config patch. */
  environmentId: string;
  /** Commit message recorded in Railway's environment activity log. */
  commitMessage: string;
  /** Partial environment config merged into Railway's stored config. */
  patch: EnvironmentConfig | Record<string, unknown>;
  /** When `true`, commit the config change without triggering a deployment. */
  skipDeploys?: boolean;
}

/**
 * An environment's `config`: the document Railway's own IaC reads and
 * {@link environmentPatchCommit} patches. Pass `projectId` when it is known.
 */
export const readEnvironmentConfig = Effect.fnUntraced(function* (args: {
  id: string;
  projectId?: string;
}) {
  const state = yield* Effect.serviceOption(RailwayClientState);
  return Option.isSome(state)
    ? yield* state.value.readEnvironmentConfig(args)
    : yield* queryEnvironmentConfig(args);
});

const rawEnvironmentPatchCommit = Query.fn((input: EnvironmentPatch) =>
  Railway.environmentPatchCommit(input),
);

/**
 * Merge `patch` into an environment's config. `skipDeploys` commits without
 * starting a deploy. Wrap a read-modify-commit in `withEnvironmentConfigLock`.
 */
export const environmentPatchCommit = (input: EnvironmentPatch) =>
  Effect.serviceOption(RailwayClientState).pipe(
    Effect.flatMap((state) =>
      rawEnvironmentPatchCommit(input).pipe(
        Effect.ensuring(
          Option.isSome(state) ? state.value.bumpEnvWriteSeq(input.environmentId) : Effect.void,
        ),
      ),
    ),
  );

const readRecentEnvironmentPatches = Query.fn((environmentId: string) =>
  Railway.environmentPatches({ environmentId, first: 5 }).pipe(
    Query.map((patch) => ({ status: patch.status })),
  ),
);

/**
 * Add an existing service's instance to an environment. Railway doesn't fan an
 * existing service out to other environments, so a database another
 * environment created can have no instance here; this adds one, as Railway's
 * own IaC does.
 */
export const addServiceInstance = (environmentId: string, serviceId: string, image: string) =>
  withEnvironmentConfigLock(
    environmentId,
    environmentPatchCommit({
      environmentId,
      commitMessage: "Add service instance",
      patch: { services: { [serviceId]: { source: { image } } } },
    }),
  );

/**
 * Whether an environment other than `environmentId` holds an instance of the
 * service. A database {@link addServiceInstance} shared with another
 * environment keeps its volume when this environment's copy is deleted.
 */
export const sharedWithOtherEnvironments = (serviceId: string, environmentId: string) =>
  collect(
    Railway.service({ id: serviceId })
      .serviceInstances({ first: 50 })
      .pipe(
        Query.map((instance) => ({
          environmentId: instance.environmentId,
          deletedAt: instance.deletedAt,
        })),
      ),
  ).pipe(
    Effect.map((instances) =>
      instances.some(
        (instance) => instance.deletedAt == null && instance.environmentId !== environmentId,
      ),
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed(false)),
  );

const environmentPatchSettleSchedule = Schedule.min([
  Schedule.exponential("500 millis", 2),
  Schedule.spaced("2 seconds"),
]);

const patchesSettled = (patches: ReadonlyArray<{ readonly status: string }>) =>
  patches.every((patch) => patch.status !== "APPLYING");

/**
 * Best-effort wait (up to 15 polls, ~28 seconds) until recent
 * EnvironmentPatches on `environmentId` are no longer `"APPLYING"` before
 * starting `templateDeployV2` or `serviceDelete`, so an asynchronous config
 * commit is less likely to overwrite a newly deployed service or resurrect a
 * deleted one. Resolves to `true` when no recent patch is `"APPLYING"`, when
 * `environmentId` is empty, or when Railway answers `RailwayForbidden` (for
 * example on tokens without patch read access), and `false` when the poll
 * ceiling is reached with a patch still `"APPLYING"`.
 */
export const waitForPatches = (environmentId: string) =>
  environmentId.length === 0
    ? Effect.succeed(true)
    : readRecentEnvironmentPatches(environmentId).pipe(
        Effect.catchTag("RailwayForbidden", () => Effect.succeed([])),
        Effect.repeat({
          until: patchesSettled,
          schedule: environmentPatchSettleSchedule,
          times: 15,
        }),
        Effect.map(patchesSettled),
      );

export const projectEnvironments = <Mapped>(
  projectId: string,
  select: (environment: Query<Environment>) => Mapped,
) =>
  collect(Railway.project({ id: projectId }).environments({ first: 50 }).pipe(Query.map(select)));

const environmentDeleted = Query.fn((id: string, projectId: string) => ({
  deletedAt: Railway.environment({ id, projectId }).deletedAt,
}));

export const BATCH_PAGE = 50;

export const wholeConnection = <A, E, R>(
  page: ReadonlyArray<A> | null | undefined,
  all: Effect.Effect<ReadonlyArray<A>, E, R>,
): Effect.Effect<ReadonlyArray<A>, E, R> =>
  page == null ? Effect.succeed([]) : page.length < BATCH_PAGE ? Effect.succeed(page) : all;

/**
 * Whether a failed batched read is read again separately. A batch fails as a
 * whole, so its error may belong to one root or to a field the separate reads
 * never ask for. Rate limits, transport failures and broken cursors would fail
 * the separate reads too, so they propagate. A plan that can't compile is a
 * bug in the batch, so it propagates rather than hide behind the separate reads.
 */
export const readsAgainSeparately = <E extends { readonly _tag: string }>(error: E) =>
  error._tag !== "RailwayRateLimited" &&
  error._tag !== "GraphQLTransportError" &&
  error._tag !== "GraphQLPaginationError" &&
  error._tag !== "GqlError";

const ENVIRONMENTS_PER_BATCH = 10;

export const environmentsPlan = <Plan>(ids: ReadonlyArray<string>, plan: (id: string) => Plan) =>
  Object.fromEntries(ids.map((id, index) => [`e${index}`, plan(id)] as const));

export const inOrder = <A>(ids: ReadonlyArray<string>, read: Readonly<Record<string, A>>) =>
  ids.map((_, index) => read[`e${index}`]);

/**
 * Read several environments in one request per ten. A batch that fails as
 * {@link readsAgainSeparately} allows is read again one environment at a time.
 * Results are in the order of `ids`.
 */
export const forEachEnvironment = <
  T,
  A,
  EB extends { readonly _tag: string },
  RB,
  EC extends { readonly _tag: string },
  RC,
  ES,
  RS,
>(
  ids: ReadonlyArray<string>,
  readBatch: (ids: ReadonlyArray<string>) => Effect.Effect<ReadonlyArray<T>, EB, RB>,
  complete: (id: string, read: T) => Effect.Effect<A, EC, RC>,
  separately: (id: string) => Effect.Effect<A, ES, RS>,
) => {
  const batches: string[][] = [];
  for (let start = 0; start < ids.length; start += ENVIRONMENTS_PER_BATCH) {
    batches.push(ids.slice(start, start + ENVIRONMENTS_PER_BATCH));
  }
  return Effect.forEach(batches, (batch) =>
    batch.length === 1
      ? separately(batch[0]!).pipe(Effect.map((one) => [one]))
      : readBatch(batch).pipe(
          Effect.flatMap((reads) =>
            Effect.forEach(batch, (id, index) => complete(id, reads[index])),
          ),
          Effect.catchIf(readsAgainSeparately, () => Effect.forEach(batch, separately)),
        ),
  ).pipe(Effect.map((results) => results.flat()));
};

/**
 * Volume instances of an environment known not to be deleted. Read through the
 * environment so access checks stay scoped.
 */
export const liveEnvironmentVolumes = <Mapped>(
  environmentId: string,
  projectId: string,
  select: (volume: Query<VolumeInstance>) => Mapped,
) =>
  collect(
    Railway.environment({ id: environmentId, projectId })
      .volumeInstances({ first: 50 })
      .pipe(Query.map(select)),
  );

/** Service instances of an environment known not to be deleted. */
const liveEnvironmentServiceInstances = <Mapped>(
  environmentId: string,
  projectId: string,
  select: (instance: Query<ServiceInstance>) => Mapped,
) =>
  collect(
    Railway.environment({ id: environmentId, projectId })
      .serviceInstances({ first: 50 })
      .pipe(Query.map(select)),
  );

/**
 * An environment's `deletedAt` and first page of instances, read in one
 * request. TypeScript cannot unwrap a plan whose nested query maps a generic
 * `select`, so the readers below are given this type.
 */
type MappedItem<Mapped> = UnwrapOpaqueScalar<OpaqueMapped<UnwrapPlan<Mapped>>>;

type InstancesPage<Mapped> = (id: string) => Effect.Effect<
  {
    readonly deletedAt: string | null;
    readonly instances: ReadonlyArray<MappedItem<Mapped>> | null;
  },
  QueryError<RailwayNotFound | RailwayGlobalError>,
  GqlTransport
>;

/**
 * The instances of an environment, or none once it is deleted. A combined read
 * that fails as {@link readsAgainSeparately} allows reads `deletedAt` first.
 */
const instancesUnlessDeleted = <A, E1 extends { readonly _tag: string }, R1, E2, R2>(
  environmentId: string,
  projectId: string,
  page: Effect.Effect<
    { readonly deletedAt: string | null; readonly instances: ReadonlyArray<A> | null },
    E1,
    R1
  >,
  all: Effect.Effect<ReadonlyArray<A>, E2, R2>,
) =>
  Effect.gen(function* () {
    const read = yield* page.pipe(
      Effect.catchIf(readsAgainSeparately, () =>
        environmentDeleted(environmentId, projectId).pipe(
          Effect.map(({ deletedAt }) => ({ deletedAt, instances: undefined })),
        ),
      ),
    );
    if (read.deletedAt !== null) return [];
    return yield* read.instances === undefined ? all : wholeConnection(read.instances, all);
  });

export const environmentVolumes = <Mapped>(
  environmentId: string,
  projectId: string,
  select: (volume: Query<VolumeInstance>) => Mapped,
) => {
  // Query.fn cannot unwrap a plan whose nested query maps a generic select callback.
  const readPage = Query.fn((id: string) => {
    const environment = Railway.environment({ id, projectId });
    return {
      deletedAt: environment.deletedAt,
      instances: environment.volumeInstances({ first: BATCH_PAGE }).pipe(Query.map(select)),
    };
  }) as unknown as InstancesPage<Mapped>;
  return instancesUnlessDeleted(
    environmentId,
    projectId,
    readPage(environmentId),
    liveEnvironmentVolumes(environmentId, projectId, select),
  );
};

/** Enumerate existing service instances without probing absent service/environment pairs. */
export const environmentServiceInstances = <Mapped>(
  environmentId: string,
  projectId: string,
  select: (instance: Query<ServiceInstance>) => Mapped,
) => {
  // Query.fn cannot unwrap a plan whose nested query maps a generic select callback.
  const readPage = Query.fn((id: string) => {
    const environment = Railway.environment({ id, projectId });
    return {
      deletedAt: environment.deletedAt,
      instances: environment.serviceInstances({ first: BATCH_PAGE }).pipe(Query.map(select)),
    };
  }) as unknown as InstancesPage<Mapped>;
  return instancesUnlessDeleted(
    environmentId,
    projectId,
    readPage(environmentId),
    liveEnvironmentServiceInstances(environmentId, projectId, select),
  );
};

/**
 * Create a TCP proxy through the environment config, which replaces the
 * deprecated `tcpProxyCreate`, and poll `find` until Railway assigns it. Removal
 * stays on `tcpProxyDelete`: a `null` port in the config is not applied promptly.
 */
export const createTcpProxy = <A, E, R>(input: {
  environmentId: string;
  serviceId: string;
  applicationPort: number;
  find: Effect.Effect<A | undefined, E, R>;
}) =>
  withEnvironmentConfigLock(
    input.environmentId,
    environmentPatchCommit({
      environmentId: input.environmentId,
      commitMessage: `Add TCP proxy on port ${input.applicationPort}`,
      patch: {
        services: {
          [input.serviceId]: {
            networking: { tcpProxies: { [String(input.applicationPort)]: {} } },
          },
        },
      },
      skipDeploys: true,
    }),
  ).pipe(
    Effect.flatMap(() =>
      input.find.pipe(
        Effect.repeat({
          schedule: Schedule.spaced("2500 millis"),
          until: (proxy) => proxy !== undefined,
          times: 10,
        }),
      ),
    ),
  );

/** A delete remains pending until its read path confirms absence. */
export class ResourceDeletionPending extends Data.TaggedError("Railway.ResourceDeletionPending")<{
  resourceType: string;
  resourceId: string;
}> {
  override get message(): string {
    return `Railway still lists ${this.resourceType} ${this.resourceId} after waiting for it to be deleted.`;
  }
}

/**
 * Railway refused to delete a resource's service with `RailwayForbidden`. Only a
 * project Admin can delete a service, so a "Can edit" member's destroy stops here
 * and the service stays in state. Destroy again with an Admin token.
 */
export class DeleteNeedsAdmin extends Data.TaggedError("Railway.DeleteNeedsAdmin")<{
  resourceType: string;
  resourceName: string;
  serviceId: string;
  projectId: string;
  cause: RailwayForbidden;
}> {
  override get message(): string {
    return `Railway refused to delete ${this.resourceType} "${this.resourceName}" (service ${this.serviceId}) in project ${this.projectId}: deleting a service needs the Admin role on the project, and the account behind this token does not have it (a project member with "Can edit" cannot delete services). Destroy with a token whose account is an Admin of the project.`;
  }
}

export const waitUntilDeleted = <E, R>(
  resourceType: string,
  resourceId: string,
  absent: Effect.Effect<boolean, E, R>,
  times: 4 | 8 | 10 = 8,
  schedule: Schedule.Schedule<unknown> = Schedule.exponential("1 second", 1.5),
) =>
  absent.pipe(
    Effect.repeat({ schedule, until: (gone) => gone, times }),
    Effect.flatMap((gone) =>
      gone ? Effect.void : Effect.fail(new ResourceDeletionPending({ resourceType, resourceId })),
    ),
  );

/**
 * Railway answered a create with a gateway failure or not at all, and nothing by
 * that name was found afterwards. Railway may still be creating it.
 */
export class CreateOutcomeUnknown extends Data.TaggedError("Railway.CreateOutcomeUnknown")<{
  resourceType: string;
  resourceName: string;
}> {
  override get message(): string {
    return `Railway answered the create of ${this.resourceType} "${this.resourceName}" with a gateway error or not in time, and none by that name was found. Railway may still create it. Deploy again.`;
  }
}

export const failNothingFound = <E extends { readonly _tag: string }>(
  error: E,
  resourceType: string,
  name: string,
) =>
  Effect.fail(
    isOutcomeUnknown(error)
      ? new CreateOutcomeUnknown({ resourceType, resourceName: name })
      : error,
  );

const DELETE_RESENDS = 3;
const PROCESSING_ERROR_RESENDS = 2;

/**
 * Railway keeps running a delete it did not answer: a Template's Postgres
 * `serviceDelete` can outlast the 60-second request budget.
 */
const NO_ANSWER_RESENDS = 1;

/**
 * Send a delete, and resend it after a gateway failure or no answer only while
 * `absent` still sees the resource. Railway can finish a delete seconds after a
 * 5xx, so `absent` is polled before each resend. Set `resendOnProcessingError`
 * when a mutation can return `RailwayRequestProcessingError` either after an
 * async delete or after aborting before deleting. A failing `absent` keeps the
 * delete's own error.
 */
export const deleteResendingOnGatewayError = <
  A,
  E extends { readonly _tag: string },
  R,
  E2 extends { readonly _tag: string },
  R2,
>(
  send: Effect.Effect<A, E, R>,
  absent: Effect.Effect<boolean, E2, R2>,
  options?: { readonly resendOnProcessingError?: boolean },
): Effect.Effect<void, E, R | R2> => {
  const goneAfterWaiting = absent.pipe(
    Effect.repeat({ schedule: Schedule.spaced("2 seconds"), until: (gone) => gone, times: 3 }),
  );
  const goneAfterNoAnswer = absent.pipe(
    Effect.repeat({ schedule: Schedule.spaced("3 seconds"), until: (gone) => gone, times: 10 }),
  );
  const resendOnProcessingError = options?.resendOnProcessingError === true;
  const attempt = (resends: number): Effect.Effect<void, E, R | R2> =>
    send.pipe(
      Effect.asVoid,
      Effect.catchIf(
        (error) => {
          // After any resend, check whether the earlier attempt already deleted the resource
          // before surfacing an error (e.g. a secondary rejection on an already-gone target).
          const isResendAttempt = resends > 0;
          return (
            isOutcomeUnknown(error) ||
            (resendOnProcessingError && error._tag === "RailwayRequestProcessingError") ||
            isResendAttempt
          );
        },
        (error) =>
          Effect.gen(function* () {
            const unknownOutcome = isOutcomeUnknown(error);
            const processingError =
              resendOnProcessingError && error._tag === "RailwayRequestProcessingError";
            const noAnswer = isNoResponse(error);
            const looked = yield* Effect.result(noAnswer ? goneAfterNoAnswer : goneAfterWaiting);
            if (Result.isFailure(looked)) return yield* Effect.fail(error);
            if (looked.success) return;
            const limit = noAnswer
              ? NO_ANSWER_RESENDS
              : unknownOutcome
                ? DELETE_RESENDS
                : processingError
                  ? PROCESSING_ERROR_RESENDS
                  : 0;
            if (resends >= limit) return yield* Effect.fail(error);
            return yield* attempt(resends + 1);
          }),
      ),
    );
  return attempt(0);
};

const otherInstanceSelection = (instance: Query<ServiceInstance>) => ({
  serviceId: instance.serviceId,
  deletedAt: instance.deletedAt,
});

const readOtherInstances = Query.fn((ids: ReadonlyArray<string>, projectId: string) =>
  environmentsPlan(ids, (id) => {
    const environment = Railway.environment({ id, projectId });
    return {
      deletedAt: environment.deletedAt,
      instances: environment
        .serviceInstances({ first: BATCH_PAGE })
        .pipe(Query.map(otherInstanceSelection)),
    };
  }),
);

// An environment the token cannot read counts as still holding an instance.
const otherInstanceEnvironments = (input: {
  serviceId: string;
  environmentId: string;
  projectId: string;
}) =>
  Effect.gen(function* () {
    const environments = yield* projectEnvironments(input.projectId, (environment) => ({
      id: environment.id,
      deletedAt: environment.deletedAt,
    }));
    const others = environments
      .filter((env) => env.deletedAt == null && env.id !== input.environmentId)
      .map((env) => env.id);
    const holds = (rows: ReadonlyArray<{ serviceId: string; deletedAt: string | null }>) =>
      rows.some((row) => row.serviceId === input.serviceId && row.deletedAt == null);
    const allInstances = (id: string) =>
      liveEnvironmentServiceInstances(id, input.projectId, otherInstanceSelection);
    const held = yield* forEachEnvironment(
      others,
      (batch) =>
        readOtherInstances(batch, input.projectId).pipe(Effect.map((read) => inOrder(batch, read))),
      (id, read) =>
        read.deletedAt != null
          ? Effect.succeed(false)
          : wholeConnection(read.instances, allInstances(id)).pipe(
              Effect.map(holds),
              Effect.catchTags({
                RailwayForbidden: () => Effect.succeed(true),
                RailwayNotFound: () => Effect.succeed(false),
              }),
            ),
      (id) =>
        environmentServiceInstances(id, input.projectId, otherInstanceSelection).pipe(
          Effect.map(holds),
          Effect.catchTags({
            RailwayForbidden: () => Effect.succeed(true),
            RailwayNotFound: () => Effect.succeed(false),
          }),
        ),
    );
    return others.filter((_, index) => held[index] === true);
  }).pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed([])));

const serviceDelete = retryDeleteOnShortRateLimit(
  Query.fn((id: string, environmentId: string | undefined) =>
    Railway.serviceDelete({ id, environmentId }),
  ),
);

const serviceDeletedAt = Query.fn((id: string) => ({
  deletedAt: Railway.service({ id }).deletedAt,
}));

const serviceInstanceDeletedAt = Query.fn((environmentId: string, serviceId: string) => ({
  deletedAt: Railway.serviceInstance({ environmentId, serviceId }).deletedAt,
}));

const serviceGone = (serviceId: string) =>
  serviceDeletedAt(serviceId).pipe(
    Effect.map((service) => service.deletedAt != null),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
  );

const isConfigRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const hasLiveServiceConfigEntry = (config: unknown, serviceId: string): boolean => {
  if (!isConfigRecord(config) || !isConfigRecord(config.services)) return false;
  const entry = config.services[serviceId];
  return isConfigRecord(entry) && entry.isDeleted !== true;
};

/**
 * Delete a service from one environment. `serviceDelete` without an environment
 * removes it from every environment, forks included. Waits for the instance,
 * then for the service once no other environment holds one.
 * `RailwayForbidden` fails as {@link DeleteNeedsAdmin}.
 */
export const deleteServiceInEnvironment = (input: {
  serviceId: string;
  environmentId: string;
  projectId: string;
  /** The alchemy resource type, such as `Service` or `Postgres`, for {@link DeleteNeedsAdmin}. */
  resourceType: string;
  /** The Railway service name, for {@link DeleteNeedsAdmin}. */
  resourceName: string;
}) =>
  Effect.gen(function* () {
    const { serviceId, projectId } = input;
    const environmentId = input.environmentId.length > 0 ? input.environmentId : undefined;
    const missingInstance = yield* Ref.make(false);
    const wholeServiceGone = serviceGone(serviceId);
    const instanceGone =
      environmentId === undefined
        ? wholeServiceGone
        : serviceInstanceDeletedAt(environmentId, serviceId).pipe(
            Effect.map((instance) => instance.deletedAt != null),
            Effect.catchTag("RailwayNotFound", () =>
              Ref.set(missingInstance, true).pipe(Effect.as(true)),
            ),
          );
    const sendDelete = <E extends { readonly _tag: string }, R>(
      targetEnvironmentId: string | undefined,
      gone: Effect.Effect<boolean, E, R>,
    ) =>
      deleteResendingOnGatewayError(
        serviceDelete(serviceId, targetEnvironmentId).pipe(
          Effect.catchTags({
            RailwayNotFound: () => Effect.void,
            RailwayForbidden: (cause) =>
              Effect.fail(
                new DeleteNeedsAdmin({
                  resourceType: input.resourceType,
                  resourceName: input.resourceName,
                  serviceId,
                  projectId,
                  cause,
                }),
              ),
          }),
        ),
        gone,
        { resendOnProcessingError: true },
      );
    if (environmentId !== undefined) {
      yield* waitForPatches(environmentId);
    }
    yield* sendDelete(environmentId, instanceGone);
    if (yield* wholeServiceGone) {
      return;
    }
    if (environmentId === undefined) {
      yield* waitUntilDeleted("Service", serviceId, wholeServiceGone);
      return;
    }
    yield* waitUntilDeleted("Service", serviceId, instanceGone);
    const wasMissingInstance = yield* Ref.get(missingInstance);
    const hasOtherEnvironments =
      projectId.length > 0
        ? (yield* otherInstanceEnvironments({
            serviceId,
            environmentId,
            projectId,
          })).length > 0
        : yield* sharedWithOtherEnvironments(serviceId, environmentId);
    if (!hasOtherEnvironments) {
      if (wasMissingInstance) {
        const alreadyGone = yield* wholeServiceGone;
        if (!alreadyGone) {
          yield* sendDelete(undefined, wholeServiceGone);
        }
      }
      yield* waitUntilDeleted("Service", serviceId, wholeServiceGone, 10);
    }
    if (wasMissingInstance) {
      const current = yield* readEnvironmentConfig({
        id: environmentId,
        ...(projectId.length > 0 ? { projectId } : {}),
      }).pipe(Effect.catchTag("RailwayNotFound", () => Effect.undefined));
      if (current !== undefined && hasLiveServiceConfigEntry(current.config, serviceId)) {
        yield* withEnvironmentConfigLock(
          environmentId,
          environmentPatchCommit({
            environmentId,
            commitMessage: `Alchemy: delete ${input.resourceName}`,
            patch: { services: { [serviceId]: { isDeleted: true } } },
            skipDeploys: true,
          }),
        ).pipe(Effect.catchTag("RailwayNotFound", () => Effect.void));
      }
    }
  });

const deploymentLogs = Query.fn((deploymentId: string) =>
  Railway.deploymentLogs({ deploymentId, limit: 80 }).pipe(
    Query.map((row) => ({ message: row.message, severity: row.severity })),
  ),
);

const buildLogs = Query.fn((deploymentId: string) =>
  Railway.buildLogs({ deploymentId, limit: 80 }).pipe(
    Query.map((row) => ({ message: row.message, severity: row.severity })),
  ),
);

type LogRow = { readonly message: string; readonly severity?: string | null };

// A deployment whose build failed never ran, so its error is only in the build
// logs.
const readLogs = (deploymentId: string) =>
  deploymentLogs(deploymentId).pipe(
    Effect.flatMap((rows) => (rows.length > 0 ? Effect.succeed(rows) : buildLogs(deploymentId))),
  );

const LOG_SETTLE_SPACING = "3 seconds";
const LOG_SETTLE_REREADS = 4;

// Railway closes a failed build's log with a severity `error` row, so a tail
// that has it is complete.
const hasFailureRow = (rows: ReadonlyArray<LogRow>) =>
  rows.some((row) => row.severity?.toLowerCase() === "error");

// Railway marks a deployment FAILED before its logs arrive, so reread a few
// times until the failure row is there.
const settledLogs = (deploymentId: string) =>
  readLogs(deploymentId).pipe(
    Effect.repeat({
      schedule: Schedule.spaced(LOG_SETTLE_SPACING),
      until: hasFailureRow,
      times: LOG_SETTLE_REREADS,
    }),
  );

const fetchDeployLogLines = (deploymentId: string | undefined) =>
  deploymentId === undefined || deploymentId.length === 0
    ? Effect.succeed("")
    : settledLogs(deploymentId).pipe(
        Effect.map((rows) =>
          rows
            .map((row) => (row.severity != null ? `[${row.severity}] ${row.message}` : row.message))
            .join("\n"),
        ),
        Effect.option,
        Effect.map(Option.getOrElse(() => "")),
      );

/**
 * Why a database deployment failed: the errors in its events, or else the
 * last lines of its log. A container that crashes after starting records no
 * event error, so its log is the only cause there is.
 */
export const databaseFailureReason = (deploymentId: string | undefined) =>
  deploymentFailureReason(deploymentId).pipe(
    Effect.flatMap((reason) =>
      reason !== undefined
        ? Effect.succeed(reason)
        : fetchDeployLogLines(deploymentId).pipe(
            Effect.map((logs) => (logs.length > 0 ? logs : undefined)),
          ),
    ),
  );

/**
 * The last log lines of a deployment, for a deploy-failed error. A deployment
 * that failed before logging anything reports its errors in deployment events.
 */
export const fetchDeployLogs = (deploymentId: string | undefined) =>
  deploymentId === undefined || deploymentId.length === 0
    ? Effect.succeed("")
    : fetchDeployLogLines(deploymentId).pipe(
        Effect.flatMap((logs) =>
          logs.length > 0
            ? Effect.succeed(logs)
            : deploymentFailureReason(deploymentId).pipe(Effect.map((reason) => reason ?? "")),
        ),
      );

/**
 * A batched read of environments' instances. TypeScript cannot unwrap a plan
 * whose nested query maps a generic `select`, so the batch readers below are
 * given this type.
 */
type InstancesBatch<Mapped> = (
  ids: ReadonlyArray<string>,
) => Effect.Effect<
  Readonly<
    Record<
      string,
      { readonly deletedAt: string | null; readonly instances: ReadonlyArray<MappedItem<Mapped>> }
    >
  >,
  QueryError<RailwayNotFound | RailwayGlobalError>,
  GqlTransport
>;

/**
 * The service instances of each of `environmentIds`, in their order, read ten
 * environments to a request so a `list()` costs one read per ten
 * environments, not two per environment. A deleted or missing environment
 * holds none.
 */
export const serviceInstancesIn = <Mapped>(
  projectId: string,
  environmentIds: ReadonlyArray<string>,
  select: (instance: Query<ServiceInstance>) => Mapped,
) => {
  // Query.fn cannot unwrap a plan whose nested query maps a generic select callback.
  const readBatch = Query.fn((ids: ReadonlyArray<string>) =>
    environmentsPlan(ids, (id) => {
      const environment = Railway.environment({ id, projectId });
      return {
        deletedAt: environment.deletedAt,
        instances: environment.serviceInstances({ first: BATCH_PAGE }).pipe(Query.map(select)),
      };
    }),
  ) as unknown as InstancesBatch<Mapped>;
  return forEachEnvironment(
    environmentIds,
    (ids) => readBatch(ids).pipe(Effect.map((read) => inOrder(ids, read))),
    (id, read) =>
      wholeConnection(
        read.deletedAt != null ? [] : read.instances,
        liveEnvironmentServiceInstances(id, projectId, select),
      ),
    (id) =>
      environmentServiceInstances(id, projectId, select).pipe(
        Effect.catchTag("RailwayNotFound", () => Effect.succeed([])),
      ),
  );
};

/** {@link serviceInstancesIn} for volume instances. */
export const volumeInstancesIn = <Mapped>(
  projectId: string,
  environmentIds: ReadonlyArray<string>,
  select: (instance: Query<VolumeInstance>) => Mapped,
) => {
  // Query.fn cannot unwrap a plan whose nested query maps a generic select callback.
  const readBatch = Query.fn((ids: ReadonlyArray<string>) =>
    environmentsPlan(ids, (id) => {
      const environment = Railway.environment({ id, projectId });
      return {
        deletedAt: environment.deletedAt,
        instances: environment.volumeInstances({ first: BATCH_PAGE }).pipe(Query.map(select)),
      };
    }),
  ) as unknown as InstancesBatch<Mapped>;
  return forEachEnvironment(
    environmentIds,
    (ids) => readBatch(ids).pipe(Effect.map((read) => inOrder(ids, read))),
    (id, read) =>
      wholeConnection(
        read.deletedAt != null ? [] : read.instances,
        liveEnvironmentVolumes(id, projectId, select),
      ),
    (id) =>
      environmentVolumes(id, projectId, select).pipe(
        Effect.catchTag("RailwayNotFound", () => Effect.succeed([])),
      ),
  );
};

export const readConfigEtag = Query.fn((id: string) => ({
  configEtag: Railway.environment({ id }).configEtag,
}));

export const idOf = (value: unknown, key: string): string | undefined => {
  if (value == null || (typeof value !== "object" && !Output.isExpr(value))) return undefined;
  const id = (value as Record<string, unknown>)[key];
  return typeof id === "string" && id.length > 0 ? id : undefined;
};

export const projectIdOf = (value: unknown): string | undefined => idOf(value, "projectId");

export const environmentIdOf = (value: unknown): string | undefined => idOf(value, "environmentId");

export const idPending = (value: unknown, key: string): boolean =>
  value !== undefined && idOf(value, key) === undefined && !isResolved(value);

export const placementPending = (props: object): boolean =>
  ("environment" in props && idPending(props.environment, "environmentId")) ||
  ("project" in props && idPending(props.project, "projectId")) ||
  (!("environment" in props && props.environment !== undefined) &&
    "project" in props &&
    idPending(props.project, "environmentId"));

/**
 * Whether the props place the resource outside its current project or
 * environment, or in one whose id is not resolved yet. Either is a replace.
 */
export const placementChanged = (
  props: object,
  output: { readonly projectId?: string | undefined; readonly environmentId?: string | undefined },
): boolean => {
  const project = "project" in props ? props.project : undefined;
  const environment = "environment" in props ? props.environment : undefined;
  const nextProject = projectIdOf(project);
  const nextEnv = environmentIdOf(environment) ?? environmentIdOf(project);
  return (
    placementPending(props) ||
    (nextProject !== undefined && nextProject !== output.projectId) ||
    (nextEnv !== undefined && nextEnv !== output.environmentId)
  );
};

interface DeploymentFields {
  deploymentId: string | undefined;
}

// Railway marks a deployment REMOVED when a newer one supersedes it, so REMOVED
// alone is routine.
const deploymentBrokeService = (status: string | undefined, hasActiveDeployment: boolean) =>
  status === "FAILED" || status === "CRASHED" || (status === "REMOVED" && !hasActiveDeployment);

/**
 * Railway rolls new deployments of an unchanged configuration on its own, so
 * `read` keeps the recorded deployment while the newer one has not failed,
 * crashed, or been removed with nothing left serving. Otherwise it reports the
 * latest, so a broken rollout shows as drift.
 */
export const keepRecordedDeployment = <A extends DeploymentFields>(
  observed: A,
  recorded: DeploymentFields | undefined,
  observedStatus: string | undefined,
  hasActiveDeployment: boolean,
): A =>
  recorded?.deploymentId !== undefined &&
  observed.deploymentId !== undefined &&
  observed.deploymentId !== recorded.deploymentId &&
  !deploymentBrokeService(observedStatus, hasActiveDeployment)
    ? {
        ...observed,
        deploymentId: recorded.deploymentId,
      }
    : observed;

const tcpProxyDelete = retryDeleteOnShortRateLimit(
  Query.fn((id: string) => Railway.tcpProxyDelete({ id })),
);

/**
 * Deletes a TCP proxy, retrying while Railway's per-environment lock reports
 * "an operation is already in progress". A missing proxy is a no-op.
 */
export const deleteProxy = (id: string) =>
  tcpProxyDelete(id).pipe(
    Effect.retry({
      while: (e) => e._tag === "RailwayOperationInProgress",
      schedule: Schedule.spaced("3 seconds"),
      times: 10,
    }),
    Effect.catchTag("RailwayNotFound", () => Effect.void),
    Effect.asVoid,
  );

/**
 * The proxy id a database owns: the recorded `tcpProxyId`, unless the previous
 * props set `public: false`, in which case the id belongs to a separate
 * Railway.TcpProxy. Railway records no owner on a proxy.
 */
export const ownedProxyId = (
  olds: { readonly public?: boolean } | undefined,
  output: { readonly tcpProxyId?: string | undefined } | undefined,
): string | undefined =>
  olds?.public === false || !output?.tcpProxyId ? undefined : output.tcpProxyId;

const checkpointFields = <E>(checkpoint: Query<RailwaySandboxCheckpoint, E>) => ({
  createdAt: checkpoint.createdAt,
  environmentId: checkpoint.environmentId,
  id: checkpoint.id,
  key: checkpoint.key,
});

export type CloudCheckpoint = UnwrapPlan<ReturnType<typeof checkpointFields>>;

export const sandboxCheckpointCreate = Query.fn(
  (input: { environmentId: string; name: string; sandboxId: string }) =>
    checkpointFields(Railway.sandboxCheckpointCreate(input)),
);

export const sandboxCheckpoints = Query.fn((environmentId: string) =>
  Railway.sandboxCheckpoints({ environmentId }).pipe(Query.map(checkpointFields)),
);

export const sandboxCheckpointRename = Query.fn(
  (input: { environmentId: string; id: string; name: string }) =>
    checkpointFields(Railway.sandboxCheckpointRename(input)),
);

/** Railway answers a missing checkpoint with `false`, not an error. */
export const sandboxCheckpointDelete = retryDeleteOnShortRateLimit(
  Query.fn((input: { environmentId: string; id: string }) =>
    Railway.sandboxCheckpointDelete(input),
  ),
);

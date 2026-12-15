import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  Railway,
  type EnvironmentConfig,
  type ServiceInstance,
  type TCPProxy,
  type TemplateDeployV2Input,
  type TemplateRevertInput,
  type VolumeInstance,
  type VolumeState,
} from "@distilled.cloud/railway";
import { stripUnowned, Unowned } from "alchemy/AdoptPolicy";
import { type DeletedItem, isResolved } from "alchemy/Diff";
import type { Input } from "alchemy/Input";
import { unwrapRedacted } from "alchemy/Util/data";
import * as Data from "effect/Data";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import {
  createTcpProxy,
  databaseFailureReason,
  deleteProxy,
  deleteResendingOnGatewayError,
  deleteServiceInEnvironment,
  environmentIdOf,
  environmentVolumes,
  failNothingFound,
  idPending,
  isOutcomeUnknown,
  placementChanged,
  projectIdOf,
  readEnvironmentConfig,
  serviceInstancesIn,
  volumeInstancesIn,
  waitForPatches,
} from "../GraphQL.ts";
import { matchesAlchemyPhysicalName, RAILWAY_NAME_MAX_LENGTH } from "../Metadata.ts";
import { listInOwnedProjects, type Project, type ProjectRef } from "../Project.ts";
import type { Providers } from "../Providers.ts";
import {
  imageUpdatesPatch,
  normalizeObservedImageUpdates,
  ServiceImageUpdatesConfig,
  syncServiceImageUpdates,
  validateImageUpdates,
  type ImageUpdates,
  type ObservedImageUpdates,
} from "../ServiceImageUpdates.ts";
import { syncServicePlacement } from "../ServiceRegion.ts";
import { TcpProxyNotCreated } from "../TcpProxy.ts";
import { withEnvironmentConfigLock } from "../transient.ts";
import { watchDeployment } from "./deploymentWait.ts";
import { EnvironmentServicesEnvelope } from "./environmentPatch.ts";
import { deleteVolumeInEnvironment } from "./environmentVolume.ts";
import * as ownership from "./ownershipClaims.ts";
import { resolveRacedCreate } from "./racedCreate.ts";
import { asVariableMap, resolveName } from "./serviceInstance.ts";
import {
  type CloudService,
  getById,
  isGoneService,
  listLiveProjectServices,
  serviceInstanceDeploy,
  serviceUpdate,
} from "./serviceQueries.ts";

const attributeInstanceFields = <E>(instance: Query<ServiceInstance, E>) => ({
  source: instance.source.pipe(Query.map((source) => ({ image: source.image }))),
  region: instance.region,
  latestDeployment: instance.latestDeployment.pipe(
    Query.map((deployment) => ({ id: deployment.id, status: deployment.status })),
  ),
});
const volumeFields = <E>(instance: Query<VolumeInstance, E>) => ({
  id: instance.id,
  volumeId: instance.volumeId,
  environmentId: instance.environmentId,
  serviceId: instance.serviceId,
  deletedAt: instance.deletedAt,
  isPendingDeletion: instance.isPendingDeletion,
  state: instance.state,
  region: instance.region,
  mountPath: instance.mountPath,
  sizeMB: instance.sizeMB,
  volume: { id: instance.volume.id, name: instance.volume.name },
});
const proxyFields = <E>(proxy: Query<TCPProxy, E>) => ({
  id: proxy.id,
  applicationPort: proxy.applicationPort,
  deletedAt: proxy.deletedAt,
  syncStatus: proxy.syncStatus,
  domain: proxy.domain,
  proxyPort: proxy.proxyPort,
});
export type CloudAttributeInstance = UnwrapPlan<ReturnType<typeof attributeInstanceFields>>;
export type CloudInstance = UnwrapPlan<ReturnType<typeof volumeFields>>;
export type CloudProxy = UnwrapPlan<ReturnType<typeof proxyFields>>;

const readVolumeInstance = Query.fn((id: string) => volumeFields(Railway.volumeInstance({ id })));
const readProxies = Query.fn((environmentId: string, serviceId: string) =>
  Railway.tcpProxies({ environmentId, serviceId }).pipe(Query.map(proxyFields)),
);
const readRenderedVariables = Query.fn(
  (projectId: string, environmentId: string, serviceId: string) =>
    Railway.variables({ projectId, environmentId, serviceId }),
);

const databaseInstanceFields = <E>(instance: Query<ServiceInstance, E>) => ({
  ...attributeInstanceFields(instance),
  deletedAt: instance.deletedAt,
  startCommand: instance.startCommand,
});

const readDatabaseInstance = Query.fn((environmentId: string, serviceId: string) =>
  databaseInstanceFields(Railway.serviceInstance({ environmentId, serviceId })),
);

export const getDatabaseInstance = (environmentId: string, serviceId: string) =>
  readDatabaseInstance(environmentId, serviceId).pipe(
    Effect.map((instance) => (instance.deletedAt != null ? undefined : instance)),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

export const deployReady = (status: string | undefined) => status === "SUCCESS";

export const deployFailed = (status: string | undefined) =>
  status === "FAILED" || status === "CRASHED" || status === "REMOVED";

const goneVolumeState = (state: VolumeState | null | undefined) =>
  state === "DELETED" || state === "DELETING";

const isGoneVolume = (instance: CloudInstance | undefined) =>
  instance === undefined ||
  instance.deletedAt != null ||
  instance.isPendingDeletion ||
  goneVolumeState(instance.state);

const isGoneProxy = (proxy: CloudProxy | undefined) =>
  proxy === undefined || proxy.deletedAt != null || proxy.syncStatus === "DELETED";

export const normalizeDomain = (domain: string) => domain.replace(/\.+$/, "");

export const findByName = (projectId: string, name: string) =>
  listLiveProjectServices(projectId).pipe(
    Effect.map((services) => services.find((service) => service.name === name)),
  );

export const getVolumeByInstanceId = (volumeInstanceId: string) =>
  readVolumeInstance(volumeInstanceId).pipe(
    Effect.map((instance) => (isGoneVolume(instance) ? undefined : instance)),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

export const listVolumeInstances = (environmentId: string, projectId: string) =>
  environmentVolumes(environmentId, projectId, volumeFields).pipe(
    Effect.map((instances) => instances.filter((node) => !isGoneVolume(node))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as CloudInstance[])),
  );

const findVolume = (
  environmentId: string,
  projectId: string,
  match: (instance: CloudInstance) => boolean,
) =>
  listVolumeInstances(environmentId, projectId).pipe(
    Effect.map((instances) => instances.find(match)),
  );

export const dataNodeVolumes = (input: {
  readonly environmentId: string;
  readonly projectId: string;
  readonly serviceIds: ReadonlyArray<string>;
}) =>
  listVolumeInstances(input.environmentId, input.projectId).pipe(
    Effect.map((rows) =>
      rows.filter((row) => row.serviceId != null && input.serviceIds.includes(row.serviceId)),
    ),
  );

export const listProxies = (environmentId: string, serviceId: string) =>
  readProxies(environmentId, serviceId).pipe(
    Effect.map((items) => items.filter((proxy) => !isGoneProxy(proxy))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as CloudProxy[])),
  );

export const deleteListedProxy = (environmentId: string, serviceId: string, id: string) =>
  deleteResendingOnGatewayError(
    deleteProxy(id),
    listProxies(environmentId, serviceId).pipe(
      Effect.map((proxies) => !proxies.some((proxy) => proxy.id === id)),
    ),
  );

export const findProxy = (environmentId: string, serviceId: string, applicationPort: number) =>
  listProxies(environmentId, serviceId).pipe(
    Effect.map((items) => items.find((proxy) => proxy.applicationPort === applicationPort)),
  );

/**
 * Extracts the raw password portion of a connection URI (`postgresql://`,
 * `mysql://`, `redis://`, or multi-host `mongodb://h1,h2/`).
 */
const extractRawUriPassword = (uri: string | undefined): string | undefined => {
  if (uri == null || uri.length === 0) return undefined;
  try {
    const parsed = new URL(uri);
    return parsed.password.length > 0 ? parsed.password : undefined;
  } catch {
    const match = /^[a-zA-Z][a-zA-Z0-9+.-]*:\/\/[^:/?#]*:([^@/?#]+)@/.exec(uri);
    return match?.[1];
  }
};

/**
 * Compares the password carried in `uri` against `desiredPassword`, matching
 * URL-encoded userinfo consistently without throwing on raw `%` characters.
 */
const uriPasswordMatches = (uri: string | undefined, desiredPassword: string): boolean => {
  const raw = extractRawUriPassword(uri);
  if (raw === undefined) return desiredPassword.length === 0;
  if (raw === encodeURIComponent(desiredPassword)) return true;
  try {
    const decoded = decodeURIComponent(raw);
    return encodeURIComponent(decoded) === encodeURIComponent(desiredPassword);
  } catch {
    return raw === desiredPassword;
  }
};

type DatabaseType = "postgres" | "mysql" | "redis" | "mongo";

const passwordReset = Query.fn(
  (input: { databaseType: string; environmentId: string; serviceId: string }) => {
    const reset = Railway.databasePasswordReset({ input });
    return { newPassword: reset.newPassword, rotationInProgress: reset.rotationInProgress };
  },
);

const rotationProgress = Query.fn((environmentId: string, serviceId: string) =>
  Railway.databasePasswordRotationProgress({ environmentId, serviceId }).pipe(
    Query.map((progress) => ({ phase: progress.phase, error: progress.error })),
  ),
);

/**
 * Railway's password rotation for an HA cluster failed or did not finish in
 * time. Members may hold the old or new password; check the dashboard before
 * deploying again.
 */
export class DatabasePasswordRotationFailed extends Data.TaggedError(
  "Railway.DatabasePasswordRotationFailed",
)<{
  serviceId: string;
  phase: string | undefined;
  error: string | undefined;
}> {
  override get message(): string {
    return this.error !== undefined
      ? `Railway's password rotation for database service ${this.serviceId} failed in phase ${this.phase ?? "unknown"}: ${this.error}`
      : `Railway's password rotation for database service ${this.serviceId} did not finish (last phase ${this.phase ?? "unknown"}).`;
  }
}

/**
 * A service with this database's name already exists in another environment of
 * the same project. Railway enforces project-wide service names, and managed
 * database templates cannot be shared across blank environments.
 */
export class DatabaseServiceInOtherEnvironment extends Data.TaggedError(
  "Railway.DatabaseServiceInOtherEnvironment",
)<{
  resourceType: "Railway.Postgres" | "Railway.MySQL" | "Railway.Redis" | "Railway.Mongo";
  resourceName: string;
  projectId: string;
  environmentId: string;
  serviceId: string;
}> {
  override get message(): string {
    return `${this.resourceType} "${this.resourceName}" cannot be created in environment ${this.environmentId}: Railway service ${this.serviceId} already exists in another environment of project ${this.projectId}, and managed database templates cannot be shared across blank environments. Use a distinct name per environment or fork the environment.`;
  }
}

/**
 * Regenerates a database's password through Railway's Regenerate
 * (`databasePasswordReset`), which writes it into the password variable and
 * redeploys the database and the services that reference it. Retried only on
 * `RailwayDatabaseUnreachable`, which changed nothing; any other retry would
 * rotate again.
 */
const resetDatabasePassword = Effect.fn(function* (input: {
  databaseType: DatabaseType;
  environmentId: string;
  serviceId: string;
}) {
  const reset = yield* passwordReset(input).pipe(
    // Railway could not reach the database and changed nothing, so retrying is safe.
    Effect.retry({
      while: (error) => error._tag === "RailwayDatabaseUnreachable",
      times: 6,
      schedule: Schedule.spaced("10 seconds"),
    }),
  );
  if (reset.rotationInProgress === true) {
    yield* rotationProgress(input.environmentId, input.serviceId).pipe(
      Effect.repeat({
        until: (progress) =>
          progress === null ||
          progress.phase === "DONE" ||
          progress.phase === "FAILED" ||
          (progress.error ?? "").length > 0,
        times: 18,
        schedule: Schedule.spaced("5 seconds"),
      }),
      Effect.filterOrFail(
        (progress) =>
          progress === null || (progress.phase === "DONE" && (progress.error ?? "").length === 0),
        (progress) =>
          new DatabasePasswordRotationFailed({
            serviceId: input.serviceId,
            phase: progress?.phase,
            error: (progress?.error ?? "").length > 0 ? (progress?.error ?? undefined) : undefined,
          }),
      ),
    );
  }
  return reset.newPassword satisfies Redacted.Redacted<string>;
});

type DatabaseInstance = UnwrapPlan<ReturnType<typeof databaseInstanceFields>>;

export const waitForDatabaseInstance = (environmentId: string, serviceId: string) =>
  getDatabaseInstance(environmentId, serviceId).pipe(
    // serviceCreate fans the instance out to each environment
    // asynchronously; wait a bounded interval for it to appear.
    Effect.repeat({
      until: (instance) => instance !== undefined,
      times: 19,
      schedule: Schedule.spaced("3 seconds"),
    }),
  );

// Railway restarts a crashed database container under its default ON_FAILURE
// restart policy, so a CRASHED read gets a few more reads to reach SUCCESS.
const CRASH_REREAD_SPACING = "5 seconds";
const CRASH_REREADS = 3;

export const waitForDatabaseDeployment = (
  resource: string,
  environmentId: string,
  serviceId: string,
  deploymentId?: string,
  options?: { readonly times?: number },
) => {
  const observeDeployment = () =>
    Effect.gen(function* () {
      const instance = yield* getDatabaseInstance(environmentId, serviceId);
      const watched = yield* watchDeployment({
        resource,
        environmentId,
        serviceId,
        deploymentId,
        latest: instance?.latestDeployment,
        follow: true,
        byId: true,
      });
      return { instance, deploymentId: watched.id, status: watched.status };
    });
  return observeDeployment().pipe(
    Effect.repeat({
      until: (observed) =>
        observed.instance !== undefined &&
        (deployReady(observed.status) || deployFailed(observed.status)),
      times: options?.times ?? 11,
      schedule: Schedule.spaced("5 seconds"),
    }),
    Effect.flatMap((observed) =>
      observed.status !== "CRASHED"
        ? Effect.succeed(observed)
        : observeDeployment().pipe(
            Effect.delay(CRASH_REREAD_SPACING),
            Effect.repeat({
              until: (later) => deployReady(later.status),
              times: CRASH_REREADS - 1,
            }),
            Effect.flatMap((later) =>
              deployReady(later.status)
                ? Effect.logWarning(
                    `${resource} ${serviceId}: deployment ${observed.deploymentId} crashed, then reached SUCCESS after a restart`,
                  ).pipe(Effect.as(later))
                : Effect.succeed(observed),
            ),
          ),
    ),
  );
};

/**
 * A migration gives the volume a new instance id and tombstones the old one, so
 * look the volume up by `volumeId`, not by instance id.
 */
const waitForVolumeMove = (
  environmentId: string,
  projectId: string,
  volumeId: string,
  region: string,
) =>
  findVolume(environmentId, projectId, (row) => row.volumeId === volumeId).pipe(
    Effect.repeat({
      until: (instance) =>
        instance !== undefined && instance.state === "READY" && instance.region === region,
      times: 19,
      schedule: Schedule.spaced("5 seconds"),
    }),
  );

/**
 * Polls briefly for a newly queued deployment (`latestDeployment.id !== previousId`,
 * or a non-ready status) after a password reset or staged commit, then waits for
 * that deployment to settle when one started.
 */
export const awaitDatabaseRedeployment = (
  resource: string,
  environmentId: string,
  serviceId: string,
  previousId: string | undefined,
  options?: {
    readonly times?: number;
    readonly interval?: Duration.Input;
    readonly waitTimes?: number;
  },
) =>
  Effect.gen(function* () {
    const observed = yield* getDatabaseInstance(environmentId, serviceId).pipe(
      Effect.map((instance) => instance?.latestDeployment ?? undefined),
      Effect.repeat({
        until: (deployment) =>
          deployment !== undefined &&
          (deployment.id !== previousId || !deployReady(deployment.status ?? undefined)),
        schedule: Schedule.spaced(options?.interval ?? "1 second"),
        times: options?.times ?? 10,
      }),
    );
    if (
      observed === undefined ||
      (observed.id === previousId && deployReady(observed.status ?? undefined))
    ) {
      return undefined;
    }
    return yield* waitForDatabaseDeployment(
      resource,
      environmentId,
      serviceId,
      observed.id !== previousId ? observed.id : undefined,
      options?.waitTimes !== undefined ? { times: options.waitTimes } : undefined,
    );
  });

export const isJsonRecord = Schema.is(Schema.Record(Schema.String, Schema.Unknown));

export const clipDatabaseName = (base: string, suffix: string) =>
  `${base.slice(0, RAILWAY_NAME_MAX_LENGTH - suffix.length)}${suffix}`;

export const readOptionalEnvironmentConfig = (environmentId: string) =>
  environmentId.length === 0
    ? Effect.undefined
    : readEnvironmentConfig({ id: environmentId }).pipe(
        Effect.map(({ config }) => config),
        Effect.catchTag("RailwayNotFound", () => Effect.undefined),
      );

export const namedGroupIdsIn = (
  config: EnvironmentConfig | null | undefined,
  name: string | undefined,
): ReadonlyArray<string> =>
  name === undefined
    ? []
    : Object.entries(config?.groups ?? {})
        .filter(([, group]) => group != null && group.isDeleted !== true && group.name === name)
        .map(([id]) => id);

export const resolveDatabaseProps = <
  P extends {
    project: Project | ProjectRef | Effect.Effect<Project | ProjectRef, never, Providers>;
    environment?:
      | { readonly environmentId: string }
      | Effect.Effect<{ readonly environmentId: string }, never, Providers>;
    public?: boolean;
  },
>(
  props: P | Effect.Effect<P, never, Providers>,
): Effect.Effect<P, never, Providers> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const project = Effect.isEffect(resolved.project) ? yield* resolved.project : resolved.project;
    const environment =
      resolved.environment === undefined
        ? undefined
        : Effect.isEffect(resolved.environment)
          ? yield* resolved.environment
          : resolved.environment;
    return { ...resolved, project, environment, public: resolved.public ?? false };
  });

export const readDatabaseTarget = Effect.fn(function* (input: {
  readonly id: string;
  readonly olds?: {
    readonly project: unknown;
    readonly environment?: unknown;
    readonly name?: string;
  };
  readonly output?: {
    readonly projectId?: string;
    readonly environmentId?: string;
    readonly serviceId?: string;
    readonly name?: string;
  };
}) {
  const { id, olds, output } = input;
  const projectId =
    output?.projectId ?? (olds !== undefined ? projectIdOf(olds.project) : undefined) ?? "";
  const environmentId =
    output?.environmentId ??
    (olds !== undefined
      ? (environmentIdOf(olds.environment) ?? environmentIdOf(olds.project))
      : undefined) ??
    "";
  if (projectId.length === 0 || environmentId.length === 0) {
    return undefined;
  }
  const name = yield* resolveName(id, olds?.name, output?.name);
  const service =
    output?.serviceId !== undefined && output.serviceId.length > 0
      ? yield* getById(output.serviceId)
      : output?.serviceId === undefined
        ? yield* findByName(projectId, name)
        : undefined;
  if (service === undefined) return undefined;
  const instance = yield* getDatabaseInstance(environmentId, service.id);
  if (instance === undefined) {
    return undefined;
  }
  return { projectId, environmentId, service, instance };
});

export const judgeFoundDatabase = <
  A extends {
    readonly environmentId: string;
    readonly name: string;
    readonly serviceId: string;
  },
>(
  attrs: A,
  fqn?: string,
  previous?: Partial<{ readonly serviceId: string; readonly environmentId: string }>,
) =>
  Effect.gen(function* () {
    const judged = yield* ownership.judgeFound(
      {
        kind: "service",
        environmentId: attrs.environmentId,
        name: attrs.name,
        id: attrs.serviceId,
        creator: fqn === undefined ? undefined : { fqn },
      },
      attrs,
    );
    if (judged !== undefined && Unowned.is(judged)) return judged;
    if (previous?.serviceId === attrs.serviceId && previous.environmentId === attrs.environmentId) {
      return undefined;
    }
    if (judged !== undefined) return judged;
    return matchesAlchemyPhysicalName(attrs.name) ? attrs : Unowned(attrs);
  });

/** Railway's IaC tool lists the database's volume as its own address. */
export const claimDatabaseVolume = (
  environmentId: string,
  volume: { readonly volumeId: string; readonly volume: { readonly name: string } },
  fqn: string,
  reconcile: ownership.ReconcileState,
) =>
  ownership.beforeCreate(
    {
      kind: "volume",
      environmentId,
      name: volume.volume.name,
      id: volume.volumeId,
      creator: { fqn },
    },
    reconcile,
  );

export const findDatabaseVolume = Effect.fn(function* (input: {
  readonly environmentId: string;
  readonly projectId: string;
  readonly serviceId: string;
  readonly volumeInstanceId?: string;
  readonly volumeId?: string;
}) {
  if (input.volumeInstanceId !== undefined && input.volumeInstanceId.length > 0) {
    const recorded = yield* getVolumeByInstanceId(input.volumeInstanceId);
    if (recorded !== undefined) return recorded;
  }
  if (input.environmentId.length === 0 || input.projectId.length === 0) return undefined;
  return yield* findVolume(
    input.environmentId,
    input.projectId,
    (row) =>
      (row.serviceId ?? undefined) === input.serviceId ||
      (input.volumeId !== undefined &&
        input.volumeId.length > 0 &&
        row.volumeId === input.volumeId),
  );
});

export const readDatabaseVariables = (
  projectId: string,
  environmentId: string,
  serviceId: string,
) =>
  projectId.length === 0 || environmentId.length === 0
    ? Effect.succeed({} as Record<string, string>)
    : readRenderedVariables(projectId, environmentId, serviceId).pipe(
        Effect.map(asVariableMap),
        Effect.catchTag("RailwayNotFound", () => Effect.succeed({} as Record<string, string>)),
      );

const readServiceTemplateLink = Query.fn((id: string) => {
  const service = Railway.service({ id });
  return { templateId: service.templateId, templateServiceId: service.templateServiceId };
});

const readDatabaseService = Query.fn((id: string) => {
  const service = Railway.service({ id });
  return {
    id: service.id,
    name: service.name,
    deletedAt: service.deletedAt,
    templateId: service.templateId,
    templateServiceId: service.templateServiceId,
  };
});

type DatabaseCloudService = CloudService & {
  readonly templateId?: string | null;
  readonly templateServiceId?: string | null;
};

const getDatabaseServiceById = (serviceId: string) =>
  readDatabaseService(serviceId).pipe(
    Effect.map((service) => (isGoneService(service) ? undefined : service)),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const isDatabaseTemplateLinked = (service: DatabaseCloudService) =>
  service.templateId !== undefined || service.templateServiceId !== undefined
    ? Effect.succeed(Boolean(service.templateId && service.templateServiceId))
    : readServiceTemplateLink(service.id).pipe(
        Effect.map((link) => Boolean(link.templateId && link.templateServiceId)),
      );

export const readTemplateByCode = Query.fn((code: string) => {
  const template = Railway.template({ code });
  return { id: template.id, serializedConfig: template.serializedConfig };
});

export const templateDeployV2 = Query.fn((input: TemplateDeployV2Input) => ({
  workflowId: Railway.templateDeployV2({ input }).workflowId,
}));

export const templateRevertV2 = Query.fn((input: TemplateRevertInput) => ({
  workflowId: Railway.templateRevert({ input }).workflowId,
}));

const TemplateVariableSchema = Schema.StructWithRest(
  Schema.Struct({
    value: Schema.NullOr(Schema.String).pipe(Schema.optional),
    defaultValue: Schema.NullOr(Schema.String).pipe(Schema.optional),
  }),
  [Schema.Record(Schema.String, Schema.Unknown)],
);

const TemplateRoleOptionSchema = Schema.StructWithRest(
  Schema.Struct({
    options: Schema.Array(Schema.Number).pipe(Schema.NullOr, Schema.optional),
  }),
  [Schema.Record(Schema.String, Schema.Unknown)],
);

const TemplateConversionSchema = Schema.StructWithRest(
  Schema.Struct({
    replica: Schema.NullOr(TemplateRoleOptionSchema).pipe(Schema.optional),
    internal: Schema.NullOr(TemplateRoleOptionSchema).pipe(Schema.optional),
    edge: Schema.NullOr(TemplateRoleOptionSchema).pipe(Schema.optional),
    supportedImageMajorVersions: Schema.Array(Schema.Number).pipe(Schema.NullOr, Schema.optional),
  }),
  [Schema.Record(Schema.String, Schema.Unknown)],
);

const TemplateClusterWiringSchema = Schema.StructWithRest(
  Schema.Struct({
    replicaNodeNameVariable: Schema.NullOr(Schema.String).pipe(Schema.optional),
    dataNodesVariable: Schema.NullOr(Schema.String).pipe(Schema.optional),
    dataNodesEntryFormat: Schema.NullOr(Schema.String).pipe(Schema.optional),
    peerHostsVariable: Schema.NullOr(Schema.String).pipe(Schema.optional),
    peerHostsEntryFormat: Schema.NullOr(Schema.String).pipe(Schema.optional),
    internalNodeNameVariable: Schema.NullOr(Schema.String).pipe(Schema.optional),
    coordinatorHostsVariable: Schema.NullOr(Schema.String).pipe(Schema.optional),
    coordinatorPort: Schema.NullOr(Schema.Number).pipe(Schema.optional),
    quorumVariable: Schema.NullOr(Schema.String).pipe(Schema.optional),
  }),
  [Schema.Record(Schema.String, Schema.Unknown)],
);

const TemplateDeploySchema = Schema.StructWithRest(
  Schema.Struct({
    numReplicas: Schema.NullOr(Schema.Number).pipe(Schema.optional),
    startCommand: Schema.NullOr(Schema.String).pipe(Schema.optional),
    multiRegionConfig: Schema.NullOr(Schema.Record(Schema.String, Schema.Unknown)).pipe(
      Schema.optional,
    ),
  }),
  [Schema.Record(Schema.String, Schema.Unknown)],
);

const TemplateSourceSchema = Schema.StructWithRest(
  Schema.Struct({
    image: Schema.NullOr(Schema.String).pipe(Schema.optional),
  }),
  [Schema.Record(Schema.String, Schema.Unknown)],
);

const TemplateServiceSchema = Schema.StructWithRest(
  Schema.Struct({
    name: Schema.NullOr(Schema.String).pipe(Schema.optional),
    clusterRole: Schema.NullOr(Schema.String).pipe(Schema.optional),
    parentServiceId: Schema.NullOr(Schema.String).pipe(Schema.optional),
    source: Schema.NullOr(TemplateSourceSchema).pipe(Schema.optional),
    deploy: Schema.NullOr(TemplateDeploySchema).pipe(Schema.optional),
    variables: Schema.NullOr(
      Schema.Record(Schema.String, Schema.NullOr(TemplateVariableSchema)),
    ).pipe(Schema.optional),
    volumeMounts: Schema.NullOr(Schema.Record(Schema.String, Schema.Unknown)).pipe(Schema.optional),
    haConversionConfig: Schema.NullOr(TemplateConversionSchema).pipe(Schema.optional),
    clusterWiring: Schema.NullOr(TemplateClusterWiringSchema).pipe(Schema.optional),
  }),
  [Schema.Record(Schema.String, Schema.Unknown)],
);

const TemplateConfigSchema = Schema.StructWithRest(
  Schema.Struct({
    services: Schema.Record(Schema.String, TemplateServiceSchema),
  }),
  [Schema.Record(Schema.String, Schema.Unknown)],
);

export type TemplateServiceConfig = typeof TemplateServiceSchema.Type;
export type TemplateConfig = typeof TemplateConfigSchema.Type;

const decodeTemplateConfig = Schema.decodeUnknownEffect(TemplateConfigSchema);

/**
 * Parse a template's `serializedConfig` (JSON string or decoded object) and
 * decode it with {@link TemplateConfigSchema}.
 */
export const parseTemplateJson = <E>(
  serializedConfig: unknown,
  onUnsupported: (detail: string) => E,
): Effect.Effect<TemplateConfig, E> =>
  Effect.gen(function* () {
    const parsed =
      typeof serializedConfig === "string"
        ? yield* Effect.try({
            try: (): unknown => JSON.parse(serializedConfig),
            catch: () => onUnsupported("its config is not JSON"),
          })
        : serializedConfig;
    return yield* decodeTemplateConfig(parsed).pipe(
      Effect.mapError((error) => onUnsupported(error.message)),
    );
  });

/** Fill each template variable's `value` from `defaultValue` when `value` is absent. */
const withTemplateDefaultValues = <S extends Record<string, unknown>>(service: S): S =>
  isJsonRecord(service.variables)
    ? {
        ...service,
        variables: Object.fromEntries(
          Object.entries(service.variables).map(([key, variable]) => [
            key,
            isJsonRecord(variable) &&
            variable.value == null &&
            typeof variable.defaultValue === "string" &&
            variable.defaultValue.length > 0
              ? { ...variable, value: variable.defaultValue }
              : variable,
          ]),
        ),
      }
    : service;

type DatabaseBackupSchedule = "daily" | "weekly" | "monthly";
type WireBackupScheduleKind = "DAILY" | "WEEKLY" | "MONTHLY";

const BACKUP_SCHEDULE_TO_WIRE: Readonly<Record<DatabaseBackupSchedule, WireBackupScheduleKind>> = {
  daily: "DAILY",
  weekly: "WEEKLY",
  monthly: "MONTHLY",
};

const BACKUP_WIRE_TO_SCHEDULE: Readonly<Record<string, DatabaseBackupSchedule>> = {
  DAILY: "daily",
  WEEKLY: "weekly",
  MONTHLY: "monthly",
};

const readVolumeBackupSchedules = Query.fn((volumeInstanceId: string) =>
  Railway.volumeInstanceBackupScheduleList({ volumeInstanceId }).pipe(
    Query.map((schedule) => ({ kind: schedule.kind })),
  ),
);

const updateVolumeBackupSchedule = Query.fn(
  (volumeInstanceId: string, kinds: ReadonlyArray<WireBackupScheduleKind>) =>
    Railway.volumeInstanceBackupScheduleUpdate({ volumeInstanceId, kinds: [...kinds] }),
);

/** Observed sorted backup schedules for one volume instance, or `undefined` when unavailable. */
export const observedDatabaseBackups = (volumeInstanceId: string) =>
  readVolumeBackupSchedules(volumeInstanceId).pipe(
    Effect.map((rows) =>
      [
        ...new Set(
          rows.flatMap((row) => {
            const schedule = BACKUP_WIRE_TO_SCHEDULE[row.kind];
            return schedule !== undefined ? [schedule] : [];
          }),
        ),
      ].sort(),
    ),
    Effect.catchTags({
      RailwayNotFound: () => Effect.undefined,
      RailwayForbidden: () => Effect.undefined,
    }),
  );

/** Sync backup schedules across one or more data-node volume instances. */
export const syncDatabaseBackups = (
  volumeInstanceIds: ReadonlyArray<string>,
  backups: ReadonlyArray<DatabaseBackupSchedule> | undefined,
) => {
  if (backups === undefined) return Effect.void;
  const desired = [...new Set(backups.map((kind) => BACKUP_SCHEDULE_TO_WIRE[kind]))].sort();
  return Effect.forEach(
    volumeInstanceIds,
    Effect.fnUntraced(function* (volumeInstanceId) {
      const scheduleRows = yield* readVolumeBackupSchedules(volumeInstanceId);
      const observed = [...new Set(scheduleRows.map((row) => row.kind))].sort();
      if (observed.join(",") !== desired.join(",")) {
        yield* updateVolumeBackupSchedule(volumeInstanceId, desired);
      }
    }),
    { concurrency: 4, discard: true },
  );
};

/**
 * Check current sizes of all data-node volumes and fail with `onShrink` if any
 * volume is already larger than `desiredMB` (Railway rejects volume shrinks).
 */
export const refuseDatabaseVolumeShrink = <ShrinkE>(input: {
  readonly serviceId: string;
  readonly volumes: ReadonlyArray<CloudInstance>;
  readonly desiredMB: number;
  readonly onShrink: (info: {
    readonly serviceId: string;
    readonly volumeId: string;
    readonly sizeMB: number;
    readonly desiredMB: number;
  }) => ShrinkE;
}): Effect.Effect<void, ShrinkE> => {
  const smaller = input.volumes.find((volume) => volume.sizeMB > input.desiredMB);
  return smaller !== undefined
    ? Effect.fail(
        input.onShrink({
          serviceId: input.serviceId,
          volumeId: smaller.volumeId,
          sizeMB: smaller.sizeMB,
          desiredMB: input.desiredMB,
        }),
      )
    : Effect.void;
};

const DATABASE_RESOURCE: Readonly<Record<"postgres" | "mysql" | "redis" | "mongo", string>> = {
  postgres: "Railway.Postgres",
  mysql: "Railway.MySQL",
  redis: "Railway.Redis",
  mongo: "Railway.Mongo",
};

/**
 * Regenerate a database's password when `passwordRotation` changed from `olds`.
 * A failed deploy keeps the old `passwordRotation`, so its retry asks again; a
 * live password different from the URI recorded on the last deploy means this
 * rotation already ran.
 */
export const rotateDatabasePassword = <DeployFailE>(input: {
  readonly databaseType: "postgres" | "mysql" | "redis" | "mongo";
  readonly projectId: string;
  readonly environmentId: string;
  readonly serviceId: string;
  readonly frontServiceId: string;
  readonly passwordRotation: string | number | undefined;
  readonly previousPasswordRotation: string | number | undefined;
  readonly hasOlds: boolean;
  readonly recordedConnectionUri: string | Redacted.Redacted<string> | undefined;
  readonly extractLivePassword: (vars: Readonly<Record<string, string>>) => string | undefined;
  readonly waitTimes?: number;
  readonly onDeployFailed: (failure: {
    readonly serviceId: string;
    readonly status: string | undefined;
    readonly deploymentId: string | undefined;
    readonly reason: string | undefined;
  }) => DeployFailE;
}) =>
  Effect.gen(function* () {
    if (
      !input.hasOlds ||
      input.passwordRotation === undefined ||
      input.passwordRotation === input.previousPasswordRotation
    ) {
      return false;
    }
    const vars = yield* readDatabaseVariables(
      input.projectId,
      input.environmentId,
      input.serviceId,
    );
    const live = input.extractLivePassword(vars);
    const recorded =
      input.recordedConnectionUri !== undefined ? unwrapRedacted(input.recordedConnectionUri) : "";
    if (live !== undefined && recorded.length > 0 && !uriPasswordMatches(recorded, live)) {
      return false;
    }
    const resource = DATABASE_RESOURCE[input.databaseType];
    const beforeDeploymentId = (yield* getDatabaseInstance(input.environmentId, input.serviceId))
      ?.latestDeployment?.id;
    const beforeFrontDeploymentId =
      input.frontServiceId !== input.serviceId
        ? (yield* getDatabaseInstance(input.environmentId, input.frontServiceId))?.latestDeployment
            ?.id
        : undefined;
    yield* resetDatabasePassword({
      databaseType: input.databaseType,
      environmentId: input.environmentId,
      serviceId: input.serviceId,
    });
    const settled = yield* awaitDatabaseRedeployment(
      resource,
      input.environmentId,
      input.serviceId,
      beforeDeploymentId,
      input.waitTimes !== undefined ? { waitTimes: input.waitTimes } : undefined,
    );
    if (settled !== undefined && !deployReady(settled.status)) {
      const reason = yield* databaseFailureReason(settled.deploymentId);
      return yield* Effect.fail(
        input.onDeployFailed({
          serviceId: input.serviceId,
          status: settled.status,
          deploymentId: settled.deploymentId,
          reason,
        }),
      );
    }
    if (input.frontServiceId !== input.serviceId) {
      const settledFront = yield* awaitDatabaseRedeployment(
        resource,
        input.environmentId,
        input.frontServiceId,
        beforeFrontDeploymentId,
        {
          times: 5,
          interval: "1 second",
          ...(input.waitTimes !== undefined ? { waitTimes: input.waitTimes } : {}),
        },
      );
      if (settledFront !== undefined && !deployReady(settledFront.status)) {
        const reason = yield* databaseFailureReason(settledFront.deploymentId);
        return yield* Effect.fail(
          input.onDeployFailed({
            serviceId: input.frontServiceId,
            status: settledFront.status,
            deploymentId: settledFront.deploymentId,
            reason,
          }),
        );
      }
    }
    return true;
  });

const isDatabaseVolumeSettled = (row: CloudInstance | undefined): row is CloudInstance =>
  row !== undefined && row.state !== "UPDATING" && row.state !== "RESTORING";

export const waitForDatabaseVolume = <NotCreatedE>(input: {
  readonly environmentId: string;
  readonly projectId: string;
  readonly serviceId: string;
  readonly times?: number;
  readonly interval?: Duration.Input;
  readonly requireSettled?: boolean;
  readonly onNotCreated: () => NotCreatedE;
}) => {
  const ready =
    input.requireSettled === false
      ? (row: CloudInstance | undefined): row is CloudInstance => row !== undefined
      : isDatabaseVolumeSettled;
  return findVolume(
    input.environmentId,
    input.projectId,
    (row) => (row.serviceId ?? undefined) === input.serviceId,
  ).pipe(
    Effect.repeat({
      until: ready,
      times: input.times ?? 18,
      schedule: Schedule.spaced(input.interval ?? "5 seconds"),
    }),
    Effect.filterOrFail(ready, input.onNotCreated),
  );
};

/**
 * Ensures the database's front service has a public TCP proxy when `wantPublic`
 * is `true`, cleans up any stale Alchemy-owned proxy on a previous front
 * service (e.g. when PgBouncer or HAProxy moves the front), and removes the
 * Alchemy-owned proxy when `wantPublic` is `false`.
 */
export const syncDatabasePublicProxy = Effect.fn(function* (input: {
  readonly environmentId: string;
  readonly serviceId: string;
  readonly applicationPort: number;
  readonly wantPublic: boolean;
  readonly ownedId: string | undefined;
  readonly priorServiceId?: string | undefined;
}) {
  const { environmentId, serviceId, applicationPort, ownedId, priorServiceId } = input;
  if (!input.wantPublic && ownedId === undefined) return undefined;
  let proxy = yield* findProxy(environmentId, serviceId, applicationPort);
  if (input.wantPublic && proxy === undefined) {
    proxy = yield* createTcpProxy({
      environmentId,
      serviceId,
      applicationPort,
      find: findProxy(environmentId, serviceId, applicationPort),
    }).pipe(
      Effect.catchTag("RailwayValidationError", (error) =>
        findProxy(environmentId, serviceId, applicationPort).pipe(
          Effect.flatMap((found) =>
            found !== undefined ? Effect.succeed(found) : Effect.fail(error),
          ),
        ),
      ),
    );
    if (proxy === undefined) {
      return yield* new TcpProxyNotCreated({
        serviceId,
        environmentId,
        applicationPort,
      });
    }
  }
  if (
    ownedId !== undefined &&
    priorServiceId !== undefined &&
    priorServiceId.length > 0 &&
    priorServiceId !== serviceId
  ) {
    const stale = yield* findProxy(environmentId, priorServiceId, applicationPort);
    if (stale?.id === ownedId && stale.id !== proxy?.id) {
      yield* deleteListedProxy(environmentId, priorServiceId, ownedId);
    }
  }
  if (!input.wantPublic && ownedId !== undefined && proxy?.id === ownedId) {
    yield* deleteListedProxy(environmentId, serviceId, ownedId);
  }
  return input.wantPublic ? proxy : undefined;
});

/**
 * Syncs service region placement when `region` is set and waits for Railway's
 * in-place volume region migration and its accompanying `MIGRATE_VOLUMES`
 * deployment when the target region differs from the volume's observed region
 * or a migration is already in flight.
 */
export const syncDatabaseVolumeMove = <MoveFailedE>(input: {
  readonly resource: string;
  readonly projectId: string;
  readonly environmentId: string;
  readonly serviceId: string;
  readonly region: string | undefined;
  readonly legacy: string | null | undefined;
  readonly volume: CloudInstance;
  readonly onMoveFailed: (failure: {
    readonly serviceId: string;
    readonly volumeId: string;
    readonly region: string;
    readonly observed: string | undefined;
    readonly state: string | undefined;
    readonly reason: string | undefined;
  }) => MoveFailedE;
}) =>
  Effect.gen(function* () {
    const { projectId, environmentId, serviceId, volume } = input;
    const placed =
      input.region !== undefined
        ? yield* syncServicePlacement({
            environmentId,
            projectId,
            serviceId,
            region: input.region,
            legacy: input.legacy,
          })
        : undefined;
    const patched = placed?.patched === true;
    // Railway's placement commit starts its own MIGRATE_VOLUMES deployment, and a
    // second deployment beside it fails with "Volume migration failed.".
    const migrating = volume.state === "MIGRATING" || volume.state === "MIGRATION_PENDING";
    const moveTo =
      input.region !== undefined &&
      (patched || (volume.region != null && volume.region !== input.region) || migrating)
        ? input.region
        : undefined;
    if (moveTo === undefined) {
      return {
        moved: false as const,
        patched,
        region: placed?.region,
        config: !patched ? placed?.config : undefined,
        volume,
        instance: undefined as DatabaseInstance | undefined,
      };
    }
    let deploymentId: string | undefined;
    if (!patched) {
      const latest = (yield* getDatabaseInstance(environmentId, serviceId))?.latestDeployment;
      const deploying =
        latest?.status != null && !deployReady(latest.status) && !deployFailed(latest.status);
      if (!deploying) {
        deploymentId = yield* serviceInstanceDeploy(environmentId, serviceId);
      }
    }
    let settled = yield* waitForVolumeMove(environmentId, projectId, volume.volumeId, moveTo);
    const migration = yield* waitForDatabaseDeployment(
      input.resource,
      environmentId,
      serviceId,
      deploymentId,
      { times: 47 },
    );
    if (
      deployReady(migration.status) &&
      (settled?.state !== "READY" || settled.region !== moveTo)
    ) {
      settled = yield* waitForVolumeMove(environmentId, projectId, volume.volumeId, moveTo);
    }
    if (settled?.state !== "READY" || settled.region !== moveTo || !deployReady(migration.status)) {
      const reason = yield* databaseFailureReason(migration.deploymentId);
      return yield* Effect.fail(
        input.onMoveFailed({
          serviceId,
          volumeId: volume.volumeId,
          region: moveTo,
          observed: settled?.region ?? undefined,
          state: settled?.state ?? undefined,
          reason,
        }),
      );
    }
    return {
      moved: true as const,
      patched,
      region: placed?.region,
      config: undefined,
      volume: settled,
      instance: migration.instance,
    };
  });

const decodeEnvelope = Schema.decodeUnknownOption(EnvironmentServicesEnvelope);
const decodeImageUpdatesSlice = Schema.decodeUnknownOption(ServiceImageUpdatesConfig);

/**
 * Decode `source.autoUpdates` for `serviceId` from an already-fetched
 * environment config with zero extra GraphQL reads.
 */
export const databaseImageUpdatesFromConfig = (
  config: unknown,
  serviceId: string,
): ObservedImageUpdates | undefined => {
  if (config === undefined || serviceId.length === 0) return undefined;
  const envelope = decodeEnvelope(config);
  if (Option.isNone(envelope)) return undefined;
  const entry = envelope.value?.services?.[serviceId];
  if (entry == null) return undefined;
  const slice = decodeImageUpdatesSlice(entry);
  if (Option.isNone(slice)) return undefined;
  return normalizeObservedImageUpdates(slice.value?.source?.autoUpdates ?? undefined);
};

/**
 * Converge `source.autoUpdates` on a database root service using an already
 * observed environment config when available, avoiding redundant reads.
 */
export const syncDatabaseImageUpdates = Effect.fn(function* (input: {
  readonly projectId: string;
  readonly environmentId: string;
  readonly serviceId: string;
  readonly desired: ImageUpdates | undefined;
  readonly knownConfig: EnvironmentConfig | undefined;
}) {
  if (input.desired === undefined) {
    return input.knownConfig;
  }
  const synced = yield* syncServiceImageUpdates({
    projectId: input.projectId,
    environmentId: input.environmentId,
    serviceId: input.serviceId,
    desired: input.desired,
    knownConfig: input.knownConfig !== undefined ? { config: input.knownConfig } : undefined,
  });
  return synced.knownConfig?.config ?? input.knownConfig;
});

interface CommonDatabaseDiffProps {
  readonly name?: string;
  readonly region?: string;
  readonly volumeSizeMB?: number;
  readonly backups?: ReadonlyArray<string>;
  readonly passwordRotation?: string | number;
  readonly imageUpdates?: ImageUpdates;
  readonly public?: boolean;
  readonly highAvailability?: unknown;
  readonly pointInTimeRecovery?: boolean;
}

export const shouldDisableHighAvailability = (
  highAvailability: unknown,
  oldsHighAvailability: unknown,
): boolean => {
  if (!isResolved(highAvailability)) return false;
  return (
    highAvailability === false ||
    (highAvailability === undefined &&
      oldsHighAvailability !== undefined &&
      oldsHighAvailability !== false)
  );
};

export const shouldDisableRecovery = (
  pointInTimeRecovery: unknown,
  oldsPointInTimeRecovery: boolean | undefined,
): boolean => {
  if (!isResolved(pointInTimeRecovery)) return false;
  return (
    pointInTimeRecovery === false ||
    (pointInTimeRecovery === undefined && oldsPointInTimeRecovery === true)
  );
};

const plannedDatabaseDeletions = <P extends CommonDatabaseDiffProps>(input: {
  readonly news: Input<P>;
  readonly olds: P | undefined;
  readonly output: {
    readonly pointInTimeRecovery?: boolean;
    readonly pointInTimeRecoveryBucketId?: string;
    readonly highAvailability?: {
      readonly proxyServiceId: string;
      readonly replicaServiceIds: ReadonlyArray<string>;
      readonly coordinatorServiceIds?: ReadonlyArray<string>;
      readonly volumeIds: ReadonlyArray<string>;
    };
  };
  readonly checkRecovery?: boolean;
  readonly recoveryArchiveLabel?: string;
  readonly extraDeletes?: ReadonlyArray<DeletedItem>;
}): DeletedItem[] => {
  const { news, olds, output } = input;
  const deletes: DeletedItem[] = [];
  const newsRecovery = "pointInTimeRecovery" in news ? news.pointInTimeRecovery : undefined;
  if (
    input.checkRecovery &&
    shouldDisableRecovery(newsRecovery, olds?.pointInTimeRecovery) &&
    (output.pointInTimeRecovery === true || output.pointInTimeRecoveryBucketId !== undefined)
  ) {
    const label = input.recoveryArchiveLabel ?? "WAL archive bucket";
    deletes.push({
      name: output.pointInTimeRecoveryBucketId
        ? `${label} ${output.pointInTimeRecoveryBucketId}`
        : label,
      type: "Railway.Bucket",
    });
  }
  const newsHighAvailability = "highAvailability" in news ? news.highAvailability : undefined;
  if (
    shouldDisableHighAvailability(newsHighAvailability, olds?.highAvailability) &&
    output.highAvailability !== undefined
  ) {
    deletes.push({ name: output.highAvailability.proxyServiceId, type: "Railway.Service" });
    for (const replicaServiceId of output.highAvailability.replicaServiceIds) {
      deletes.push({ name: replicaServiceId, type: "Railway.Service" });
    }
    for (const coordinatorServiceId of output.highAvailability.coordinatorServiceIds ?? []) {
      deletes.push({ name: coordinatorServiceId, type: "Railway.Service" });
    }
    for (const volumeId of output.highAvailability.volumeIds) {
      deletes.push({ name: volumeId, type: "Railway.Volume" });
    }
  }
  if (input.extraDeletes !== undefined) {
    deletes.push(...input.extraDeletes);
  }
  return deletes;
};

/**
 * Shared provider `diff` checks across all four managed database engines:
 * placement, resolution, `Redacted` URIs, name, region, volume size, HA shape,
 * optional PITR, backups, password rotation, and public TCP proxy.
 */
export const diffDatabaseCommonProps = <P extends CommonDatabaseDiffProps>(input: {
  readonly id: string;
  readonly news: Input<P> | undefined;
  readonly olds: P | undefined;
  readonly output:
    | {
        readonly projectId?: string;
        readonly environmentId?: string;
        readonly name: string;
        readonly region?: string;
        readonly volumeSizeMB?: number;
        readonly backups?: ReadonlyArray<string>;
        readonly imageUpdates?: ObservedImageUpdates | undefined;
        readonly tcpProxyId?: string;
        readonly pointInTimeRecovery?: boolean;
        readonly pointInTimeRecoveryBucketId?: string;
        readonly highAvailability?: {
          readonly proxyServiceId: string;
          readonly replicaServiceIds: ReadonlyArray<string>;
          readonly coordinatorServiceIds?: ReadonlyArray<string>;
          readonly proxies: number;
          readonly volumeIds: ReadonlyArray<string>;
        };
      }
    | undefined;
  readonly redactedFields: ReadonlyArray<unknown>;
  readonly resolveCluster: (news: P) => {
    readonly desired:
      | {
          readonly replicas?: number;
          readonly coordinators?: number;
          readonly proxies?: number;
        }
      | undefined;
    readonly disable: boolean;
  };
  readonly checkRecovery?: boolean;
  readonly recoveryArchiveLabel?: string;
  readonly extraDeletes?: ReadonlyArray<DeletedItem>;
}) =>
  Effect.gen(function* () {
    const { id, news, olds, output } = input;
    if (news === undefined || output === undefined) return undefined;
    if (placementChanged(news, output)) {
      const project = "project" in news ? news.project : undefined;
      const nextProject = projectIdOf(project);
      const sameProject =
        !idPending(project, "projectId") &&
        (nextProject === undefined || nextProject === output.projectId);
      const name = "name" in news ? news.name : undefined;
      const sameOrPendingName = name !== undefined && (!isResolved(name) || name === output.name);
      return sameProject && sameOrPendingName
        ? { action: "replace" as const, deleteFirst: true }
        : { action: "replace" as const };
    }
    const deletes = plannedDatabaseDeletions({
      news,
      olds,
      output,
      checkRecovery: input.checkRecovery,
      recoveryArchiveLabel: input.recoveryArchiveLabel,
      extraDeletes: input.extraDeletes,
    });
    const update = () =>
      deletes.length > 0
        ? ({ action: "update" as const, deletes } as const)
        : ({ action: "update" as const } as const);
    if (!isResolved(news)) {
      return deletes.length > 0 ? update() : undefined;
    }
    if (input.redactedFields.some((field) => !Redacted.isRedacted(field))) {
      return update();
    }
    const desiredName = yield* resolveName(id, news.name, output.name);
    if (desiredName !== output.name) {
      return update();
    }
    if (
      news.region !== undefined &&
      (output.region !== undefined ? news.region !== output.region : news.region !== olds?.region)
    ) {
      return update();
    }
    if (
      news.volumeSizeMB !== undefined &&
      (output.volumeSizeMB !== undefined
        ? news.volumeSizeMB !== output.volumeSizeMB
        : news.volumeSizeMB !== olds?.volumeSizeMB)
    ) {
      return update();
    }
    const { desired, disable } = input.resolveCluster(news);
    if (desired !== undefined) {
      if (output.highAvailability === undefined) return update();
      if (
        desired.replicas !== undefined &&
        desired.replicas !== output.highAvailability.replicaServiceIds.length
      ) {
        return update();
      }
      if (
        desired.coordinators !== undefined &&
        desired.coordinators !== output.highAvailability.coordinatorServiceIds?.length
      ) {
        return update();
      }
      if (desired.proxies !== undefined && desired.proxies !== output.highAvailability.proxies) {
        return update();
      }
    } else if (disable && output.highAvailability !== undefined) {
      return update();
    }
    if (input.checkRecovery) {
      if (news.pointInTimeRecovery === true && output.pointInTimeRecovery !== true) {
        return update();
      }
      if (
        shouldDisableRecovery(news.pointInTimeRecovery, olds?.pointInTimeRecovery) &&
        (output.pointInTimeRecovery === true || output.pointInTimeRecoveryBucketId !== undefined)
      ) {
        return update();
      }
    }
    const wantBackups = news.backups ?? (olds?.backups !== undefined ? [] : undefined);
    if (wantBackups !== undefined) {
      const desiredSchedules = [...new Set(wantBackups)].sort();
      const observedSchedules =
        output.backups !== undefined
          ? [...output.backups].sort()
          : [...new Set(olds?.backups ?? [])].sort();
      if (desiredSchedules.join(",") !== observedSchedules.join(",")) {
        return update();
      }
    }
    if (news.passwordRotation !== olds?.passwordRotation) {
      return update();
    }
    if (news.imageUpdates !== undefined) {
      const desiredImageUpdates = yield* validateImageUpdates(news.imageUpdates);
      if (Option.isSome(imageUpdatesPatch(desiredImageUpdates, output.imageUpdates ?? {}))) {
        return update();
      }
    }
    const hasProxy = output.tcpProxyId !== undefined && output.tcpProxyId.length > 0;
    if ((news.public === true) !== hasProxy) {
      return update();
    }
    if (deletes.length > 0) {
      return update();
    }
    return { action: "noop" as const };
  });

/**
 * Shared provider `lookup` implementation: reads by explicit ids with an empty
 * name (so `read` does not derive a physical name), strips `Unowned`, and maps
 * `RailwayForbidden` on unknown ids to `undefined`.
 */
export const lookupDatabase =
  <A extends object, E extends { readonly _tag: string }, R>(
    readAttributes: (input: {
      readonly id: string;
      readonly output: {
        readonly projectId: string;
        readonly environmentId: string;
        readonly serviceId: string;
        readonly name: string;
      };
    }) => Effect.Effect<A | undefined, E, R>,
  ) =>
  ({
    projectId,
    environmentId,
    serviceId,
  }: {
    readonly projectId: string;
    readonly environmentId: string;
    readonly serviceId: string;
  }): Effect.Effect<A | undefined, Exclude<E, { readonly _tag: "RailwayForbidden" }>, R> =>
    // The ids find it; an empty name only stops `read` deriving a physical
    // name, which needs a deploy's resource context. Railway answers an id
    // it doesn't know with Not Authorized, so that is a miss too.
    projectId.length === 0 || environmentId.length === 0 || serviceId.length === 0
      ? Effect.undefined
      : readAttributes({
          id: serviceId,
          output: { projectId, environmentId, serviceId, name: "" },
        }).pipe(
          Effect.map((attrs) => (attrs === undefined ? undefined : stripUnowned(attrs))),
          Effect.catch((error) =>
            error._tag === "RailwayForbidden"
              ? Effect.undefined
              : Effect.fail(error as Exclude<E, { readonly _tag: "RailwayForbidden" }>),
          ),
        );

/**
 * Shared provider `list` scanner: lists Alchemy-owned root database services
 * matching `isImage` across every owned project/environment, excluding HA
 * replica and edge members.
 */
export const listDatabase = <Attrs>(input: {
  readonly isImage: (image: string | null | undefined) => boolean;
  readonly toAttrs: (row: {
    readonly service: CloudService;
    readonly instance: CloudAttributeInstance;
    readonly volume: CloudInstance | undefined;
    readonly envConfig: EnvironmentConfig | undefined;
    readonly serviceNamesById: ReadonlyMap<string, string>;
    readonly projectId: string;
    readonly environmentId: string;
  }) => Attrs;
}) =>
  listInOwnedProjects("service", ({ project, environmentIds, owns }) =>
    Effect.gen(function* () {
      const liveServices = yield* listLiveProjectServices(project.projectId);
      const serviceNamesById = new Map(liveServices.map((service) => [service.id, service.name]));
      const services = new Map(
        liveServices
          .filter((service) => owns("service", service))
          .map((service) => [service.id, service]),
      );
      if (services.size === 0) return [] as Attrs[];
      const ids = environmentIds;
      const instanceRows = yield* serviceInstancesIn(project.projectId, ids, (instance) => ({
        ...attributeInstanceFields(instance),
        serviceId: instance.serviceId,
        deletedAt: instance.deletedAt,
      }));
      const matchedByEnv = ids.flatMap((environmentId, index) => {
        const matched = instanceRows[index]!.filter(
          (instance) =>
            instance.deletedAt == null &&
            services.has(instance.serviceId) &&
            owns("service", services.get(instance.serviceId)!, environmentId) &&
            input.isImage(instance.source?.image),
        );
        return matched.length > 0 ? [{ environmentId, matched }] : [];
      });
      if (matchedByEnv.length === 0) return [] as Attrs[];
      const matchingEnvIds = matchedByEnv.map((entry) => entry.environmentId);
      const volumeRows = yield* volumeInstancesIn(project.projectId, matchingEnvIds, volumeFields);
      const configs = yield* Effect.forEach(matchingEnvIds, readOptionalEnvironmentConfig, {
        concurrency: 4,
      });
      return matchedByEnv.flatMap(({ environmentId, matched }, index) => {
        const envConfig = configs[index];
        const config = envConfig?.services ?? {};
        const volumes = volumeRows[index]!.filter((node) => !isGoneVolume(node));
        return matched.flatMap((instance) => {
          const service = services.get(instance.serviceId);
          if (
            service === undefined ||
            config[instance.serviceId]?.parentServiceId != null ||
            config[instance.serviceId]?.clusterRole === "replica" ||
            config[instance.serviceId]?.clusterRole === "edge" ||
            config[instance.serviceId]?.clusterRole === "internal"
          ) {
            return [];
          }
          return [
            input.toAttrs({
              service,
              instance,
              volume: volumes.find((row) => row.serviceId === service.id),
              envConfig,
              serviceNamesById,
              projectId: project.projectId,
              environmentId,
            }),
          ];
        });
      });
    }),
  );

/**
 * Prepares a standalone database template's serialized config: copies variable
 * defaults into values, sets the root service's name and optional region
 * placement, and runs optional engine customization (e.g. Mongo's 8.0 cluster
 * image pin).
 */
const standaloneDatabaseTemplateConfig = <UnsupportedE = never>(input: {
  readonly config: TemplateConfig;
  readonly name: string;
  readonly region: string | undefined;
  readonly requireSingleService?: boolean;
  readonly onUnsupported?: (detail: string) => UnsupportedE;
  readonly customizeRoot?: (service: TemplateServiceConfig) => TemplateServiceConfig;
}) =>
  Effect.gen(function* () {
    const entries = Object.entries(input.config.services);
    if (
      input.requireSingleService === true &&
      input.onUnsupported !== undefined &&
      entries.length !== 1
    ) {
      return yield* Effect.fail(input.onUnsupported(`it has ${entries.length} services, not one`));
    }
    const rootKey =
      entries.find(([, service]) => service.clusterRole === "root")?.[0] ?? entries[0]?.[0];
    return {
      ...input.config,
      services: Object.fromEntries(
        entries.map(([key, service]) => {
          const filled = withTemplateDefaultValues(service);
          if (key !== rootKey) return [key, filled];
          const placed: TemplateServiceConfig = {
            ...filled,
            name: input.name,
            ...(input.region === undefined
              ? {}
              : {
                  deploy: {
                    ...(isJsonRecord(filled.deploy) ? filled.deploy : {}),
                    multiRegionConfig: { [input.region]: { numReplicas: 1 } },
                  },
                }),
          };
          return [key, input.customizeRoot !== undefined ? input.customizeRoot(placed) : placed];
        }),
      ),
    } satisfies TemplateConfig;
  });

/**
 * Reads, parses, customizes, and deploys a standalone database template under
 * the environment's config lock after any in-flight `EnvironmentPatch` commits
 * settle. Returns `undefined` immediately without calling `templateDeployV2`
 * when patches remain `"APPLYING"`, and otherwise cleans up an uninstantiated
 * service or orphan volume and retries once if Railway completes the workflow
 * without creating the service instance.
 */
export const deployStandaloneDatabaseTemplate = <UnsupportedE, AwaitE, AwaitR>(input: {
  readonly resourceType: "Postgres" | "MySQL" | "Redis" | "Mongo";
  readonly templateCode: string;
  readonly projectId: string;
  readonly environmentId: string;
  readonly name: string;
  readonly region: string | undefined;
  readonly requireSingleService?: boolean;
  readonly requireTemplateLink?: "any" | "exact";
  readonly findTimes?: number;
  readonly findInterval?: Duration.Input;
  readonly onUnsupported: (detail: string) => UnsupportedE;
  readonly customizeRoot?: (service: TemplateServiceConfig) => TemplateServiceConfig;
  readonly awaitWorkflow: (
    workflowId: string | null | undefined,
  ) => Effect.Effect<void, AwaitE, AwaitR>;
}) =>
  Effect.gen(function* () {
    const template = yield* readTemplateByCode(input.templateCode);
    const parsed = yield* parseTemplateJson(template.serializedConfig, input.onUnsupported);
    const serializedConfig = yield* standaloneDatabaseTemplateConfig({
      config: parsed,
      name: input.name,
      region: input.region,
      requireSingleService: input.requireSingleService,
      onUnsupported: input.onUnsupported,
      customizeRoot: input.customizeRoot,
    });
    const findDeployed = (preExistingServiceIds: ReadonlySet<string>) =>
      listLiveProjectServices(input.projectId).pipe(
        Effect.map((services) =>
          services.find(
            (service) => !preExistingServiceIds.has(service.id) && service.name === input.name,
          ),
        ),
        Effect.flatMap((service) => {
          if (service === undefined || input.requireTemplateLink === undefined) {
            return Effect.succeed(service);
          }
          return readServiceTemplateLink(service.id).pipe(
            Effect.map((link) => {
              const linked =
                input.requireTemplateLink === "exact"
                  ? link.templateId === template.id
                  : Boolean(link.templateId && link.templateServiceId);
              return linked ? service : undefined;
            }),
            Effect.catchTag("RailwayNotFound", () => Effect.undefined),
          );
        }),
        Effect.repeat({
          until: (service) => service !== undefined,
          times: input.findTimes ?? 10,
          schedule: Schedule.spaced(input.findInterval ?? "2 seconds"),
        }),
      );
    return yield* Effect.gen(function* () {
      const attempt = yield* withEnvironmentConfigLock(
        input.environmentId,
        Effect.gen(function* () {
          const settled = yield* waitForPatches(input.environmentId);
          // Firing templateDeployV2 while an older EnvironmentPatch is still APPLYING can
          // drop the new service instance and resurrect deleted siblings when that patch commits.
          if (!settled) {
            return {
              stop: true as const,
              found: undefined,
              instance: undefined,
              attachedVolumes: [] as CloudInstance[],
            };
          }
          const preExistingServiceIds = new Set(
            (yield* listLiveProjectServices(input.projectId)).map((service) => service.id),
          );
          const deployed = yield* templateDeployV2({
            templateId: template.id,
            projectId: input.projectId,
            environmentId: input.environmentId,
            serializedConfig,
          });
          yield* input.awaitWorkflow(deployed.workflowId);
          const found = yield* findDeployed(preExistingServiceIds);
          const instance =
            found === undefined
              ? undefined
              : yield* waitForDatabaseInstance(input.environmentId, found.id);
          if (found !== undefined && instance !== undefined) {
            return {
              stop: false as const,
              found,
              instance,
              attachedVolumes: [] as CloudInstance[],
            };
          }
          const attachedVolumes =
            found !== undefined
              ? (yield* listVolumeInstances(input.environmentId, input.projectId)).filter(
                  (row) => row.serviceId === found.id,
                )
              : [];
          return { stop: false as const, found, instance, attachedVolumes };
        }),
      );
      if (attempt.stop) return { done: true as const, service: undefined };
      if (attempt.found !== undefined && attempt.instance !== undefined) {
        return { done: true as const, service: attempt.found };
      }
      if (attempt.found !== undefined) {
        yield* deleteServiceInEnvironment({
          serviceId: attempt.found.id,
          environmentId: input.environmentId,
          projectId: input.projectId,
          resourceType: input.resourceType,
          resourceName: attempt.found.name || input.name,
        });
      }
      yield* Effect.forEach(
        attempt.attachedVolumes,
        (row) =>
          deleteVolumeInEnvironment({
            volumeId: row.volumeId,
            volumeInstanceId: row.id,
            environmentId: input.environmentId,
            projectId: input.projectId,
            label: `volume the ${input.resourceType} template left without ${input.name}`,
          }),
        { concurrency: 4 },
      );
      return { done: false as const, service: undefined };
    }).pipe(
      Effect.repeat({
        until: (result) => result.done,
        times: 1,
      }),
      Effect.map((result) => result.service),
    );
  });

/**
 * Resolves `projectId`, `environmentId`, and physical `name` at the start of
 * `reconcile`, failing with the engine's `*ProjectRequired` error when missing.
 */
export const resolveDatabasePlacement = <ProjectRequiredE>(input: {
  readonly id: string;
  readonly engine: string;
  readonly project: unknown;
  readonly environment: unknown;
  readonly name: string | undefined;
  readonly output:
    | {
        readonly projectId?: string;
        readonly environmentId?: string;
        readonly name?: string;
      }
    | undefined;
  readonly onProjectRequired: (message: string) => ProjectRequiredE;
}) =>
  Effect.gen(function* () {
    const projectId = projectIdOf(input.project) ?? input.output?.projectId;
    if (projectId === undefined) {
      return yield* Effect.fail(
        input.onProjectRequired(`${input.engine} requires a resolved Railway.Project`),
      );
    }
    const environmentId =
      environmentIdOf(input.environment) ??
      environmentIdOf(input.project) ??
      input.output?.environmentId;
    if (environmentId === undefined) {
      return yield* Effect.fail(
        input.onProjectRequired(
          `${input.engine} requires a Railway environment (pass environment or a Project with environmentId)`,
        ),
      );
    }
    const name = yield* resolveName(input.id, input.name, input.output?.name);
    return { projectId, environmentId, name };
  });

/**
 * Shared `reconcile` create/adopt preamble: finds any existing service by id or
 * name, refuses non-template services before writing, runs pre-write checks
 * (volume shrink refusal), handles raced creates and gateway-error recovery,
 * and renames when `props.name` changed.
 */
export const reconcileDatabaseCreate = <
  MismatchE,
  BeforeE,
  BeforeR,
  DeployE extends { readonly _tag: string },
  DeployR,
  NotCreatedE,
>(input: {
  readonly id: string;
  readonly fqn: string;
  readonly resourceType: "Railway.Postgres" | "Railway.MySQL" | "Railway.Redis" | "Railway.Mongo";
  readonly projectId: string;
  readonly environmentId: string;
  readonly name: string;
  readonly propsName: string | undefined;
  readonly olds: unknown;
  readonly output:
    | {
        readonly serviceId?: string;
        readonly name?: string;
      }
    | undefined;
  readonly onTemplateMismatch: (service: CloudService) => MismatchE;
  readonly beforeExisting?: (existing: CloudService) => Effect.Effect<void, BeforeE, BeforeR>;
  readonly deployTemplate: () => Effect.Effect<CloudService | undefined, DeployE, DeployR>;
  readonly onNotCreated: () => NotCreatedE;
}) =>
  Effect.gen(function* () {
    const { id, fqn, resourceType, projectId, environmentId, name, propsName, olds, output } =
      input;
    const byId =
      output?.serviceId !== undefined && output.serviceId.length > 0
        ? yield* getDatabaseServiceById(output.serviceId)
        : undefined;
    let existingInstance: Effect.Success<ReturnType<typeof getDatabaseInstance>>;
    if (byId !== undefined) {
      existingInstance = yield* getDatabaseInstance(environmentId, byId.id);
      if (existingInstance === undefined) {
        return yield* new DatabaseServiceInOtherEnvironment({
          resourceType,
          resourceName: name,
          projectId,
          environmentId,
          serviceId: byId.id,
        });
      }
    }
    const byName = byId === undefined ? yield* findByName(projectId, name) : undefined;
    if (byName !== undefined) {
      existingInstance = yield* getDatabaseInstance(environmentId, byName.id);
      if (existingInstance === undefined) {
        return yield* new DatabaseServiceInOtherEnvironment({
          resourceType,
          resourceName: name,
          projectId,
          environmentId,
          serviceId: byName.id,
        });
      }
    }
    const owned = {
      kind: "service",
      environmentId,
      name,
      creator: { fqn, userGiven: propsName !== undefined },
    } as const;
    const reconcile = { output, olds };

    const { current, created, previousName } = yield* ownership.withCreateClaim(
      { ...owned, id: output?.serviceId },
      reconcile,
      findByName(projectId, name).pipe(Effect.map((found) => found !== undefined)),
    )(
      Effect.gen(function* () {
        const existing: DatabaseCloudService | undefined =
          byId ??
          (byName !== undefined
            ? yield* resolveRacedCreate(byName, {
                target: owned,
                generated:
                  propsName === undefined &&
                  (!output?.serviceId || matchesAlchemyPhysicalName(name)),
                projectId,
                resourceType,
                logicalId: id,
                reconcile,
              })
            : undefined);
        if (existing !== undefined) {
          const existingLinked = yield* isDatabaseTemplateLinked(existing);
          if (!existingLinked) {
            return yield* Effect.fail(input.onTemplateMismatch(existing));
          }
          if (input.beforeExisting !== undefined) {
            yield* input.beforeExisting(existing);
          }
        }
        let found: CloudService | undefined = existing;
        const wasCreated = found === undefined;
        if (found === undefined) {
          found = yield* input.deployTemplate().pipe(
            Effect.catchIf(isOutcomeUnknown, (error) =>
              findByName(projectId, name).pipe(
                Effect.flatMap(
                  Effect.fnUntraced(function* (raced) {
                    if (raced === undefined) {
                      return yield* failNothingFound(error, resourceType, name);
                    }
                    const racedInstance = yield* waitForDatabaseInstance(environmentId, raced.id);
                    if (racedInstance === undefined) {
                      return yield* new DatabaseServiceInOtherEnvironment({
                        resourceType,
                        resourceName: name,
                        projectId,
                        environmentId,
                        serviceId: raced.id,
                      });
                    }
                    const ownedRaced = yield* resolveRacedCreate(raced, {
                      target: owned,
                      generated:
                        propsName === undefined &&
                        (!output?.serviceId || matchesAlchemyPhysicalName(name)),
                      projectId,
                      resourceType,
                      logicalId: id,
                      reconcile,
                    });
                    const racedLinked = yield* isDatabaseTemplateLinked(ownedRaced);
                    if (!racedLinked) {
                      return yield* Effect.fail(input.onTemplateMismatch(ownedRaced));
                    }
                    existingInstance = racedInstance;
                    return ownedRaced;
                  }),
                ),
              ),
            ),
          );
        }
        if (found === undefined || isGoneService(found)) {
          return yield* Effect.fail(input.onNotCreated());
        }
        const previousName = found.name;
        if (found.name !== name) {
          yield* ownership.beforeRename({ ...owned, name: found.name, id: found.id }, reconcile);
          const renamed = yield* serviceUpdate(found.id, name);
          found = { ...found, name: renamed.name };
        }
        return { current: found, created: wasCreated, previousName };
      }),
    );
    yield* ownership.afterCreate({ ...owned, id: output?.serviceId }, current.id, reconcile);
    const releasePreviousName = ownership.releasePreviousNames(owned, [
      previousName,
      output?.serviceId !== undefined && output.serviceId.length > 0 ? output.name : undefined,
    ]);
    return { service: current, instance: existingInstance, created, releasePreviousName };
  });

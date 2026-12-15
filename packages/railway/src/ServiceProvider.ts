import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  Railway,
  type Builder,
  type Deployment as RailwayDeployment,
  type DeploymentTriggerCreateInput,
  type DeploymentTriggerUpdateInput,
  type EnvironmentConfig,
  type RestartPolicyType,
  type ServiceInstance as RailwayServiceInstance,
  type ServiceInstanceAutoDeployUpdateInput,
  type ServiceInstanceUpdateInput,
} from "@distilled.cloud/railway";
import { Unowned, Unresolved } from "alchemy/AdoptPolicy";
import { AlchemyContext } from "alchemy/AlchemyContext";
import * as Bundle from "alchemy/Bundle/Bundle";
import { deepEqual, isResolved, stripEffects } from "alchemy/Diff";
import * as Output from "alchemy/Output";
import * as Provider from "alchemy/Provider";
import { Stack } from "alchemy/Stack";
import { tarGzipDirectory } from "alchemy/Util/tarGzip";
import * as Data from "effect/Data";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import type * as Types from "effect/Types";
import {
  collect,
  deleteServiceInEnvironment,
  fetchDeployLogs,
  isNoResponse,
  readEnvironmentConfig,
  serviceInstancesIn,
  placementChanged,
  keepRecordedDeployment,
  environmentIdOf,
  projectIdOf,
} from "./GraphQL.ts";
import {
  collectBindingState,
  createRailwayHostedSupport,
  DEFAULT_PORT,
  plainEnvValue,
  toEnvRecord,
  toEnvVariables,
} from "./hosted.ts";
import { DeploymentListTimedOut, watchDeployment } from "./internal/deploymentWait.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { resolveRacedCreate } from "./internal/racedCreate.ts";
import { syncServiceEdge } from "./internal/serviceEdge.ts";
import {
  addServiceInstance,
  deployAwaitingApproval,
  deployFailed,
  deployReady,
  resolveName,
  sameImage,
  syncEnv,
  syncMounts,
  managedTracingEnv,
  tracingSwitches,
  type TracingProp,
} from "./internal/serviceInstance.ts";
import {
  type CloudService,
  getById,
  isGoneService,
  listLiveProjectServices,
  serviceCreate,
  serviceFields,
  serviceInstanceDeploy,
  serviceInstanceGone,
  serviceUpdate,
} from "./internal/serviceQueries.ts";
import {
  clearServiceRegistryCredentials,
  hasStoredRegistryCredentials,
  registryCredentialsDigest,
  registryCredentialsToSend,
  sameRegistryCredentialsDigest,
  validateRegistryCredentials,
} from "./internal/serviceRegistryCredentials.ts";
import {
  ensureServiceKindWebsite,
  isStaticWebsiteMeta,
  serviceWebsite,
  syncServiceWebsite,
  validateServiceWebsite,
  websitePatch,
  type ObservedServiceWebsite,
} from "./internal/serviceWebsite.ts";
import {
  hashRailwayLocalContext,
  prepareRailwayLocalContext,
  resolveRailwayServiceSource,
  ServiceSourceInvalid,
  type RailwayLocalContextSource,
} from "./local-context.ts";
import { matchesAlchemyPhysicalName } from "./Metadata.ts";
import { assertHostDisk, assertSingleReplica } from "./MountVolume.ts";
import { observePrivateHost } from "./PrivateNetwork.ts";
import { listInOwnedProjects, lookupProjectById } from "./Project.ts";
import { RPC_TOKEN_ENV } from "./rpc-token.ts";
import { Service, type ServiceLookup } from "./Service.ts";
import { serviceCheckSuites, syncCheckSuites } from "./ServiceChecks.ts";
import {
  deleteOwnedServiceDomain,
  ensureServiceDomain,
  findServiceDomainByHostname,
  findServiceDomainById,
  listServiceDomains,
  syncServiceDomainTargetPort,
  type ServiceDomainRecord,
} from "./ServiceDomain.ts";
import {
  isAutoUpdatedImage,
  mayBeAutoUpdatedImage,
  normalizeObservedImageUpdates,
  serviceImageUpdates,
  syncServiceImageUpdates,
  validateImageUpdates,
  type ObservedImageUpdates,
} from "./ServiceImageUpdates.ts";
import { serviceIpv6Egress, syncServiceIpv6Egress } from "./ServiceIpv6Egress.ts";
import {
  limitsPatch,
  serviceLimits,
  syncServiceLimits,
  validateServiceLimits,
  type ServiceLimits,
} from "./ServiceLimits.ts";
import {
  assertReplicaCount,
  readServicePlacement,
  readServiceReplicas,
  serviceRegionPlacement,
  summarizePlacement,
  syncServicePlacement,
} from "./ServiceRegion.ts";
import { retryDeleteOnShortRateLimit, withEnvironmentConfigLock } from "./transient.ts";
import { queuedUploadOf, uploadDeployTarball, uploadMessage } from "./Up.ts";
import { listServiceVolumes } from "./Volume.ts";

export {
  ServiceRegistryCredentialsInvalid,
  ServiceRegistryCredentialsNotCleared,
} from "./internal/serviceRegistryCredentials.ts";
export { ServiceWaitForChecksNotApplied } from "./ServiceChecks.ts";
export {
  ServiceImageUpdatesInvalid,
  ServiceImageUpdatesNotApplied,
} from "./ServiceImageUpdates.ts";
export { ServiceIpv6EgressNotApplied } from "./ServiceIpv6Egress.ts";
export { ServiceLimitsInvalid, ServiceLimitsNotApplied } from "./ServiceLimits.ts";
export {
  ServiceRegionNotApplied,
  ServiceReplicasInvalid,
  ServiceReplicasNeedRegion,
  ServiceReplicasNotApplied,
} from "./ServiceRegion.ts";
export { ServiceEdgeDomainPending, ServiceEdgeRulesInvalid } from "./internal/serviceEdge.ts";
export { ServiceWebsiteInvalid, ServiceWebsiteNotApplied } from "./internal/serviceWebsite.ts";

// Under restart `NEVER` Railway keeps a crashed deployment `SUCCESS`; only its
// instance reads `CRASHED`.
const deploymentFields = <E>(deployment: Query<RailwayDeployment, E>) => ({
  id: deployment.id,
  status: deployment.status,
  instances: deployment.instances.pipe(Query.map((row) => ({ status: row.status }))),
});

const instanceFields = <E>(instance: Query<RailwayServiceInstance, E>) => ({
  deletedAt: instance.deletedAt,
  source: instance.source.pipe(Query.map((source) => ({ image: source.image, repo: source.repo }))),
  region: instance.region,
  sleepApplication: instance.sleepApplication,
  latestDeployment: instance.latestDeployment.pipe(
    Query.map((deployment) => ({ ...deploymentFields(deployment), meta: deployment.meta })),
  ),
  activeDeployments: instance.activeDeployments.pipe(Query.map(deploymentFields)),
  buildCommand: instance.buildCommand,
  builder: instance.builder,
  cronSchedule: instance.cronSchedule,
  dockerfilePath: instance.dockerfilePath,
  drainingSeconds: instance.drainingSeconds,
  healthcheckPath: instance.healthcheckPath,
  healthcheckTimeout: instance.healthcheckTimeout,
  numReplicas: instance.numReplicas,
  overlapSeconds: instance.overlapSeconds,
  preDeployCommand: instance.preDeployCommand,
  preDeployTimeoutSeconds: instance.preDeployTimeoutSeconds,
  restartPolicyMaxRetries: instance.restartPolicyMaxRetries,
  restartPolicyType: instance.restartPolicyType,
  rootDirectory: instance.rootDirectory,
  startCommand: instance.startCommand,
  watchPatterns: instance.watchPatterns,
  tracingEnabled: instance.tracingEnabled,
  autoInstrumentationEnabled: instance.autoInstrumentationEnabled,
});
type ServiceInstanceResponse = UnwrapPlan<ReturnType<typeof instanceFields>>;

/** Mutable builder for a {@link ServiceInstanceUpdateInput} delta. */
type InstanceSettingsDelta = Types.Mutable<ServiceInstanceUpdateInput>;

export {
  ServiceContextPathInvalid,
  ServiceContextPathUnsupported,
  ServiceContextSymlinkUnsupported,
  ServiceContextTooLarge,
  ServiceDockerfileOutsideContext,
  ServiceDockerfilePathInvalid,
  ServiceImageOrMainRequired,
  ServiceSourceInvalid,
} from "./local-context.ts";

export class ServiceNotCreated extends Data.TaggedError("Railway.ServiceNotCreated")<{
  resourceName: string;
  projectId: string;
}> {
  override get message(): string {
    return `Railway did not return a service named "${this.resourceName}" in project ${this.projectId} after creating it.`;
  }
}

export class ServiceProjectRequired extends Data.TaggedError("Railway.ServiceProjectRequired")<{
  message: string;
}> {}

/**
 * A Service deploy ended without running: Railway reported it `FAILED`,
 * `CRASHED`, `REMOVED` or `SKIPPED`. Railway skips a deployment when Wait for CI
 * sees a GitHub Actions workflow fail or not finish within two hours.
 */
export class ServiceDeployFailed extends Data.TaggedError("Railway.ServiceDeployFailed")<{
  serviceId: string;
  status: string;
  deploymentId: string | undefined;
  logs: string;
}> {
  override get message() {
    return this.logs.length > 0
      ? `Service deploy ${this.status}: ${this.logs}`
      : `Service deploy ${this.status}`;
  }
}

/**
 * A Service deployment is waiting for approval (`NEEDS_APPROVAL`). Approve it in
 * the Railway dashboard; Alchemy never approves it.
 */
export class ServiceDeployAwaitingApproval extends Data.TaggedError(
  "Railway.ServiceDeployAwaitingApproval",
)<{
  /** The Railway service the deployment belongs to. */
  serviceId: string;
  /** The deployment that awaits approval. */
  deploymentId: string | undefined;
}> {
  override get message() {
    return `Railway deployment ${this.deploymentId ?? "(unknown)"} of service ${this.serviceId} awaits approval.`;
  }
}

/**
 * `preDeploy.timeoutSeconds` is not a whole number from 1 to 3600. Nothing was
 * changed on Railway.
 */
export class ServicePreDeployTimeoutInvalid extends Data.TaggedError(
  "Railway.ServicePreDeployTimeoutInvalid",
)<{
  /** The value given. */
  timeoutSeconds: number;
}> {
  override get message() {
    return `preDeploy.timeoutSeconds must be a whole number from 1 to 3600, got ${this.timeoutSeconds}.`;
  }
}

/**
 * Railway has not created an instance of the service in the target
 * environment yet.
 */
export class ServicePending extends Data.TaggedError("Railway.ServicePending")<{
  /** The Railway service whose instance is missing. */
  serviceId: string;
  /** The last observed state (for example `"creating"`). */
  status: string;
}> {
  override get message(): string {
    return `Railway has no instance of service ${this.serviceId} in this environment yet (${this.status})`;
  }
}

/**
 * A Service deploy did not settle in time. The deployment keeps running on
 * Railway.
 */
export class ServiceDeployPending extends Data.TaggedError("Railway.ServiceDeployPending")<{
  /** The Railway service the deployment belongs to. */
  serviceId: string;
  /** The last status Railway reported (e.g. `BUILDING`, `DEPLOYING`). */
  status: string;
  /** The deployment the wait was on, when Railway had reported one. */
  deploymentId: string | undefined;
}> {
  override get message() {
    return this.deploymentId !== undefined
      ? `deployment ${this.deploymentId} still ${this.status}`
      : `deployment still ${this.status}`;
  }
}

const isGoneInstance = (instance: ServiceInstanceResponse | undefined) =>
  instance === undefined || instance.deletedAt != null;

const readInstance = Query.fn((environmentId: string, serviceId: string) =>
  instanceFields(Railway.serviceInstance({ environmentId, serviceId })),
);

const getInstance = (environmentId: string, serviceId: string) =>
  readInstance(environmentId, serviceId).pipe(
    Effect.map((instance) => (isGoneInstance(instance) ? undefined : instance)),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const findByName = (projectId: string, name: string) =>
  listLiveProjectServices(projectId).pipe(
    Effect.map((services) => services.find((service) => service.name === name)),
  );

const readServiceWithProject = Query.fn((id: string) => {
  const service = Railway.service({ id });
  return { ...serviceFields(service), projectId: service.projectId };
});

const findById = (serviceId: string) =>
  readServiceWithProject(serviceId).pipe(
    Effect.map((service) => (isGoneService(service) ? undefined : service)),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const undef = <T>(value: T | null | undefined): T | undefined =>
  value == null ? undefined : value;

const sameWatchPatterns = (
  observed: readonly string[] | null | undefined,
  desired: readonly string[] | undefined,
) => desired === undefined || deepEqual([...(observed ?? [])], [...desired]);

const samePreDeployCommand = (observed: unknown, desired: string | null | undefined) =>
  desired === undefined ||
  (desired === null
    ? observed == null || (Array.isArray(observed) && observed.length === 0)
    : observed === desired ||
      (Array.isArray(observed) && observed.length === 1 && observed[0] === desired));

const sameStartCommand = (observed: unknown, desired: string | null | undefined) =>
  desired === undefined ||
  (desired === null ? observed == null || observed === "" : observed === desired);

const assignIfChanged = <K extends keyof InstanceSettingsDelta>(
  input: InstanceSettingsDelta,
  key: K,
  desired: InstanceSettingsDelta[K] | undefined,
  observed: unknown,
): boolean => {
  if (desired === undefined) return false;
  if (desired === null ? observed == null : deepEqual(undef(observed as never), desired)) {
    return false;
  }
  input[key] = desired;
  return true;
};

const instanceSettingsDelta = (input: {
  instance: ServiceInstanceResponse | undefined;
  sourceImage: string | undefined;
  sourceRepo: string | undefined;
  imageUpdates?: ObservedImageUpdates;
  registryCredentials?:
    | { readonly username: string; readonly password: Redacted.Redacted<string> }
    | undefined;
  props: {
    replicas?: number;
    rootDirectory?: string;
    buildCommand?: string;
    preDeploy?: { command: string | null; timeoutSeconds?: number | null };
    startCommand?: string | null;
    healthcheckPath?: string | null;
    healthcheck?: string | null;
    healthcheckTimeout?: number | null;
    cronSchedule?: string | null;
    restartPolicyType?: RestartPolicyType;
    restartPolicyMaxRetries?: number;
    drainingSeconds?: number;
    overlapSeconds?: number;
    sleepApplication?: boolean;
    dockerfilePath?: string | null;
    builder?: Builder;
    watchPatterns?: string[];
    tracing?: TracingProp;
  };
}): ServiceInstanceUpdateInput | undefined => {
  const instance = input.instance;
  const delta: InstanceSettingsDelta = {};
  let changed = false;

  if (input.sourceRepo !== undefined) {
    if (undef(instance?.source?.repo) !== input.sourceRepo) {
      delta.source = { repo: input.sourceRepo };
      changed = true;
    }
  } else if (
    input.sourceImage !== undefined &&
    !sameImage(instance?.source?.image, input.sourceImage) &&
    !isAutoUpdatedImage(instance?.source?.image, input.sourceImage, input.imageUpdates)
  ) {
    delta.source = { image: input.sourceImage };
    changed = true;
  }

  if (input.registryCredentials !== undefined) {
    delta.registryCredentials = input.registryCredentials;
    changed = true;
  }

  // Placement is `deploy.multiRegionConfig`, not ServiceInstance.region.
  // Writing `region` here leaves the workspace default in place.
  changed =
    assignIfChanged(delta, "rootDirectory", input.props.rootDirectory, instance?.rootDirectory) ||
    changed;
  changed =
    assignIfChanged(delta, "buildCommand", input.props.buildCommand, instance?.buildCommand) ||
    changed;
  const preDeployCommand =
    input.props.preDeploy === undefined ? undefined : input.props.preDeploy.command;
  if (
    preDeployCommand !== undefined &&
    !samePreDeployCommand(instance?.preDeployCommand, preDeployCommand)
  ) {
    // Railway's GraphQL field is `[String]`. `null` is a no-op; `[]` clears.
    delta.preDeployCommand = preDeployCommand === null ? [] : [preDeployCommand];
    changed = true;
  }
  const preDeployTimeout = input.props.preDeploy?.timeoutSeconds;
  if (
    preDeployTimeout !== undefined &&
    undef(instance?.preDeployTimeoutSeconds) !== undef(preDeployTimeout)
  ) {
    delta.preDeployTimeoutSeconds = preDeployTimeout;
    changed = true;
  }
  const startCommand = input.props.startCommand;
  if (startCommand !== undefined && !sameStartCommand(instance?.startCommand, startCommand)) {
    // Railway treats a `null` start command as no change; `""` clears it.
    delta.startCommand = startCommand === null ? "" : startCommand;
    changed = true;
  }
  const healthcheckPath =
    input.props.healthcheckPath !== undefined
      ? input.props.healthcheckPath
      : input.props.healthcheck;
  if (healthcheckPath === null) {
    // Railway ignores a null healthcheckPath; an empty one clears it.
    if (undef(instance?.healthcheckPath) !== undefined && instance?.healthcheckPath !== "") {
      delta.healthcheckPath = "";
      changed = true;
    }
  } else {
    changed =
      assignIfChanged(delta, "healthcheckPath", healthcheckPath, instance?.healthcheckPath) ||
      changed;
  }
  changed =
    assignIfChanged(
      delta,
      "healthcheckTimeout",
      input.props.healthcheckTimeout,
      instance?.healthcheckTimeout,
    ) || changed;
  changed =
    assignIfChanged(delta, "cronSchedule", input.props.cronSchedule, instance?.cronSchedule) ||
    changed;
  changed =
    assignIfChanged(
      delta,
      "restartPolicyType",
      input.props.restartPolicyType,
      instance?.restartPolicyType,
    ) || changed;
  changed =
    assignIfChanged(
      delta,
      "restartPolicyMaxRetries",
      input.props.restartPolicyMaxRetries,
      instance?.restartPolicyMaxRetries,
    ) || changed;
  changed =
    assignIfChanged(
      delta,
      "drainingSeconds",
      input.props.drainingSeconds,
      instance?.drainingSeconds,
    ) || changed;
  changed =
    assignIfChanged(
      delta,
      "overlapSeconds",
      input.props.overlapSeconds,
      instance?.overlapSeconds,
    ) || changed;
  changed =
    assignIfChanged(
      delta,
      "sleepApplication",
      input.props.sleepApplication,
      instance?.sleepApplication,
    ) || changed;
  changed =
    assignIfChanged(
      delta,
      "dockerfilePath",
      input.props.dockerfilePath,
      instance?.dockerfilePath,
    ) || changed;
  changed = assignIfChanged(delta, "builder", input.props.builder, instance?.builder) || changed;
  const tracing = tracingSwitches(input.props.tracing);
  if (tracing !== undefined) {
    changed =
      assignIfChanged(
        delta,
        "tracingEnabled",
        tracing.tracingEnabled,
        instance?.tracingEnabled ?? false,
      ) || changed;
    changed =
      assignIfChanged(
        delta,
        "autoInstrumentationEnabled",
        tracing.autoInstrumentationEnabled,
        instance?.autoInstrumentationEnabled ?? false,
      ) || changed;
  }

  const watchPatterns = input.props.watchPatterns;
  if (watchPatterns !== undefined && !sameWatchPatterns(instance?.watchPatterns, watchPatterns)) {
    delta.watchPatterns = watchPatterns;
    changed = true;
  }

  // `serviceInstanceUpdate` defaults `numReplicas` to 1 when omitted.
  // Pass the desired or observed count so a scale is not reset.
  const numReplicas = input.props.replicas ?? instance?.numReplicas;
  if (changed && numReplicas != null) {
    delta.numReplicas = numReplicas;
  }

  return changed ? delta : undefined;
};

const listDeploymentTriggers = (projectId: string, environmentId: string, serviceId: string) =>
  collect(
    Railway.deploymentTriggers({ projectId, environmentId, serviceId, first: 50 }).pipe(
      Query.map((trigger) => ({
        id: trigger.id,
        branch: trigger.branch,
        repository: trigger.repository,
        provider: trigger.provider,
      })),
    ),
  );

const deploymentTriggerCreate = Query.fn((input: DeploymentTriggerCreateInput) => ({
  id: Railway.deploymentTriggerCreate({ input }).id,
}));

const deploymentTriggerUpdate = Query.fn(
  (args: { id: string; input: DeploymentTriggerUpdateInput }) => ({
    id: Railway.deploymentTriggerUpdate(args).id,
  }),
);

const deploymentTriggerDelete = retryDeleteOnShortRateLimit(
  Query.fn((id: string) => Railway.deploymentTriggerDelete({ id })),
);

class DeploymentTriggerPending extends Data.TaggedError("Railway.DeploymentTriggerPending")<{
  serviceId: string;
}> {}

/** Waits a bounded interval for a service's first deployment trigger to list. */
const awaitDeploymentTrigger = (projectId: string, environmentId: string, serviceId: string) =>
  listDeploymentTriggers(projectId, environmentId, serviceId).pipe(
    Effect.flatMap(([trigger]) =>
      trigger === undefined
        ? Effect.fail(new DeploymentTriggerPending({ serviceId }))
        : Effect.succeed(trigger),
    ),
    Effect.retry({
      while: (e) => e._tag === "Railway.DeploymentTriggerPending",
      times: 6,
      schedule: Schedule.spaced("5 seconds"),
    }),
  );

const syncBranch = Effect.fn(function* (input: {
  projectId: string;
  environmentId: string;
  serviceId: string;
  repo: string;
  branch: string | undefined;
}) {
  if (input.branch === undefined) return false;
  const triggers = yield* listDeploymentTriggers(
    input.projectId,
    input.environmentId,
    input.serviceId,
  );
  const current =
    triggers[0] ??
    (yield* deploymentTriggerCreate({
      branch: input.branch,
      environmentId: input.environmentId,
      projectId: input.projectId,
      provider: "github",
      repository: input.repo,
      serviceId: input.serviceId,
    }).pipe(
      Effect.as(undefined),
      // `serviceCreate` with a branch creates the service's trigger itself,
      // but Railway lists it only after a while and rejects a second one.
      // Update Railway's trigger once it lists; if none does, the rejection
      // was about something else.
      Effect.catchTag("RailwayValidationError", (error) =>
        awaitDeploymentTrigger(input.projectId, input.environmentId, input.serviceId).pipe(
          Effect.catchTag("Railway.DeploymentTriggerPending", () => Effect.fail(error)),
        ),
      ),
    ));
  if (current === undefined) return true;
  const branchChanged = current.branch !== input.branch;
  const repoChanged = current.repository !== input.repo;
  if (!branchChanged && !repoChanged) return false;
  yield* deploymentTriggerUpdate({
    id: current.id,
    input: {
      ...(branchChanged ? { branch: input.branch } : {}),
      ...(repoChanged ? { repository: input.repo } : {}),
    },
  });
  return true;
});

const clearDeploymentTriggers = Effect.fn(function* (input: {
  projectId: string;
  environmentId: string;
  serviceId: string;
}) {
  const triggers = yield* listDeploymentTriggers(
    input.projectId,
    input.environmentId,
    input.serviceId,
  );
  const github = triggers.filter((trigger) => trigger.provider === "github");
  yield* Effect.forEach(github, (trigger) => deploymentTriggerDelete(trigger.id));
  return github.length > 0;
});

const autoDeployStatus = Query.fn(
  (args: { environmentId: string; projectId: string; serviceId: string }) => ({
    enabled: Railway.serviceInstanceAutoDeployStatus(args).enabled,
  }),
);

const autoDeployUpdate = Query.fn((input: ServiceInstanceAutoDeployUpdateInput) => ({
  enabled: Railway.serviceInstanceAutoDeployUpdate({ input }).enabled,
}));

const syncAutoUpdates = Effect.fn(function* (input: {
  projectId: string;
  environmentId: string;
  serviceId: string;
  enabled: boolean | undefined;
}) {
  if (input.enabled === undefined) return false;
  const status = yield* autoDeployStatus({
    environmentId: input.environmentId,
    projectId: input.projectId,
    serviceId: input.serviceId,
  });
  if (status.enabled === input.enabled) return false;
  yield* autoDeployUpdate({
    enabled: input.enabled,
    environmentId: input.environmentId,
    projectId: input.projectId,
    serviceId: input.serviceId,
  });
  return true;
});

/** Polls every 2 seconds, `times` more times, for the service's instance in the environment. */
const awaitInstance = (environmentId: string, serviceId: string, times: number) =>
  getInstance(environmentId, serviceId).pipe(
    // Railway has answered "Not Authorized" for an instance it was still
    // creating, one read after "not found"; a lasting refusal still surfaces
    // from the read after the last retry.
    Effect.catchTag("RailwayForbidden", () =>
      Effect.logWarning(
        `Railway: service ${serviceId} in environment ${environmentId} answered Not Authorized while its instance is created; reading it again`,
      ).pipe(Effect.as(undefined)),
    ),
    Effect.flatMap((instance) => {
      if (instance === undefined) {
        return Effect.fail(new ServicePending({ serviceId, status: "creating" }));
      }
      return Effect.succeed(instance);
    }),
    Effect.retry({
      while: (e) => e._tag === "Railway.ServicePending",
      times,
      schedule: Schedule.spaced("2 seconds"),
    }),
  );

// serviceCreate creates the instance in environmentId asynchronously;
// wait a bounded interval for it to appear.
const waitForInstance = (environmentId: string, serviceId: string) =>
  awaitInstance(environmentId, serviceId, 10).pipe(
    Effect.catchTag("Railway.ServicePending", () => getInstance(environmentId, serviceId)),
  );

type DeployRef = {
  id: string;
  status: string | undefined;
  instances: ReadonlyArray<{ status: string }>;
};

const asDeployRef = (
  row:
    | { id: string; status?: string | null; instances?: ReadonlyArray<{ status: string }> }
    | undefined,
): DeployRef | undefined =>
  row === undefined
    ? undefined
    : { id: row.id, status: row.status ?? undefined, instances: row.instances ?? [] };

const matchUploadedDeployment = (
  instance: ServiceInstanceResponse | undefined,
  deploymentId: string,
): DeployRef | undefined => {
  const latest = instance?.latestDeployment;
  if (latest?.id === deploymentId) return asDeployRef(latest);
  return asDeployRef(
    (instance?.activeDeployments ?? []).find((deployment) => deployment.id === deploymentId),
  );
};

type UploadedDeploymentInput = {
  deploymentId: string;
  serviceId: string;
  environmentId: string;
};

const findUploadedDeployment = (input: UploadedDeploymentInput) =>
  Query.items(
    Railway.deployments({
      first: 10,
      input: { serviceId: input.serviceId, environmentId: input.environmentId },
    }).pipe(Query.map(deploymentFields)),
  ).pipe(
    Stream.take(10),
    Stream.filter((row) => row.id === input.deploymentId),
    Stream.take(1),
    Stream.runCollect,
    Effect.map((chunk) => Array.from(chunk)[0]),
  );

const readRecentDeploymentStatuses = (environmentId: string, serviceId: string) =>
  Query.items(
    Railway.deployments({
      first: 5,
      input: { serviceId, environmentId },
    }).pipe(Query.map((row) => ({ id: row.id, status: row.status }))),
  ).pipe(
    Stream.take(5),
    Stream.runCollect,
    Effect.map((chunk) => Array.from(chunk)),
    Effect.catchTag("RailwayNotFound", () =>
      Effect.succeed([] as ReadonlyArray<{ id: string; status: string | null | undefined }>),
    ),
  );

const isTerminalDeploymentStatus = (status: string | null | undefined) =>
  status != null && (deployReady(status) || deployFailed(status) || deployAwaitingApproval(status));

// A region move on a service with a mounted volume fails if any deployment of
// the service is still deploying or removing (old containers stay REMOVING for
// ~20-25s after a mount deploy hits SUCCESS). Wait for recent deployments to
// settle before committing the region change.
const waitForDeploymentsSettled = (environmentId: string, serviceId: string) =>
  readRecentDeploymentStatuses(environmentId, serviceId).pipe(
    Effect.repeat({
      schedule: Schedule.spaced("2 seconds"),
      until: (rows) => rows.every((row) => isTerminalDeploymentStatus(row.status)),
      times: 30,
    }),
    Effect.flatMap((rows) => {
      const active = rows.find((row) => !isTerminalDeploymentStatus(row.status));
      return active === undefined
        ? Effect.void
        : Effect.fail(
            new ServiceDeployPending({
              serviceId,
              status: active.status ?? "pending",
              deploymentId: active.id,
            }),
          );
    }),
  );

const DEPLOY_MIN_BUDGET_SECONDS = 600;

const DEPLOY_BUILD_SECONDS = 240;

const DEFAULT_HEALTHCHECK_TIMEOUT_SECONDS = 300;

type DeployBudgetTarget = {
  readonly healthcheckPath?: string | null;
  readonly healthcheckTimeout?: number | null;
};

const deployBudgetSeconds = (instance: DeployBudgetTarget | undefined) =>
  Math.max(
    DEPLOY_MIN_BUDGET_SECONDS,
    DEPLOY_BUILD_SECONDS +
      (instance?.healthcheckPath
        ? (instance.healthcheckTimeout ?? DEFAULT_HEALTHCHECK_TIMEOUT_SECONDS)
        : 0),
  );

type DeploymentWaitInput = {
  deploymentId: string;
  serviceId: string;
  environmentId: string;
  /**
   * False for an upload: a newer deployment of the service's source would not
   * carry the uploaded code.
   */
  follow: boolean;
};

const waitForDeploymentById = (
  input: DeploymentWaitInput & { observed: DeployBudgetTarget | undefined },
) => pollDeployment(input, deployBudgetSeconds(input.observed));

// Poll the instance: distilled's `deployment(id)` query 404s or times out for
// `/up` ids.
const observeDeployment = (input: DeploymentWaitInput) =>
  Effect.gen(function* () {
    const instance = yield* getInstance(input.environmentId, input.serviceId);
    const watched = yield* watchDeployment({
      resource: "Railway.Service",
      environmentId: input.environmentId,
      serviceId: input.serviceId,
      deploymentId: input.deploymentId,
      latest: instance?.latestDeployment,
      follow: input.follow,
      own: matchUploadedDeployment(instance, input.deploymentId),
    });
    return { instance, watched };
  });

// One observation of the deployment: ready, failed, awaiting approval, or
// pending with `pendingStatus` when Railway reports no status.
const checkDeployment = (input: DeploymentWaitInput, pendingStatus: string) =>
  Effect.gen(function* () {
    const { instance, watched } = yield* observeDeployment(input);
    const status = watched.status;
    if (status !== undefined && deployFailed(status)) {
      const logs = yield* fetchDeployLogs(watched.id);
      return yield* new ServiceDeployFailed({
        serviceId: input.serviceId,
        status,
        deploymentId: watched.id,
        logs,
      });
    }
    if (deployAwaitingApproval(status)) {
      return yield* new ServiceDeployAwaitingApproval({
        serviceId: input.serviceId,
        deploymentId: watched.id,
      });
    }
    if (instance !== undefined && deployReady(status)) {
      return { instance, deploymentId: watched.id ?? input.deploymentId };
    }
    return yield* new ServiceDeployPending({
      serviceId: input.serviceId,
      status: status ?? pendingStatus,
      deploymentId: watched.id ?? input.deploymentId,
    });
  });

const deploymentPollSchedule = Schedule.min([
  Schedule.exponential("2 seconds", 1.5),
  Schedule.spaced("6 seconds"),
]);

const pollDeployment = (input: DeploymentWaitInput, budgetSeconds: number) =>
  checkDeployment(input, "pending").pipe(
    Effect.retry({
      while: (e) => e._tag === "Railway.ServiceDeployPending",
      times: Math.ceil(budgetSeconds / 5) + 4,
      schedule: deploymentPollSchedule,
    }),
    // Surface the budget as a pending deploy so the final check below still
    // reports a ready instance, or a failed deploy with its logs.
    Effect.timeoutOrElse({
      duration: Duration.seconds(budgetSeconds),
      orElse: () =>
        Effect.fail(
          new ServiceDeployPending({
            serviceId: input.serviceId,
            status: "pending",
            deploymentId: input.deploymentId,
          }),
        ),
    }),
    Effect.catchTag("Railway.ServiceDeployPending", (pending) =>
      checkDeployment(input, pending.status).pipe(
        Effect.timeoutOrElse({ duration: "10 seconds", orElse: () => Effect.fail(pending) }),
      ),
    ),
  );

// Under restart `NEVER`, a crashed container deploy stays `SUCCESS` while its
// instance reads `CRASHED`, and a VM deploy can flip from `SUCCESS` to `CRASHED`.
const CRASH_WINDOW_READS = 3;
const CRASH_WINDOW_SPACING = "5 seconds";

const hasCrashedDeployment = (deployment: DeployRef | undefined): deployment is DeployRef =>
  deployment !== undefined &&
  (deployment.status === "CRASHED" ||
    deployment.status === "FAILED" ||
    deployment.instances.some((row) => row.status === "CRASHED"));

const failIfInstanceCrashed = (input: {
  instance: ServiceInstanceResponse | undefined;
  deploymentId: string | undefined;
  serviceId: string;
  environmentId: string;
  restartPolicyType: RestartPolicyType | undefined;
}) =>
  Effect.gen(function* () {
    const deploymentId = input.deploymentId;
    const policy = input.instance?.restartPolicyType ?? input.restartPolicyType;
    if (
      deploymentId === undefined ||
      policy !== "NEVER" ||
      (input.instance?.cronSchedule ?? undefined) !== undefined ||
      isStaticWebsiteMeta(input.instance?.latestDeployment?.meta)
    ) {
      return;
    }
    const readDeployment = Effect.gen(function* () {
      const instance = yield* getInstance(input.environmentId, input.serviceId);
      const matched = matchUploadedDeployment(instance, deploymentId);
      if (matched !== undefined) return matched;
      // A list that times out would read as no crash, so it fails instead.
      const uploaded = yield* findUploadedDeployment({
        deploymentId,
        serviceId: input.serviceId,
        environmentId: input.environmentId,
      }).pipe(
        Effect.timeoutOrElse({
          duration: "8 seconds",
          orElse: () =>
            Effect.fail(
              new DeploymentListTimedOut({
                serviceId: input.serviceId,
                environmentId: input.environmentId,
              }),
            ),
        }),
        Effect.catchTag("RailwayNotFound", () => Effect.undefined),
      );
      return asDeployRef(uploaded);
    });
    const crashed = yield* readDeployment.pipe(
      Effect.repeat({
        schedule: Schedule.spaced(CRASH_WINDOW_SPACING),
        until: hasCrashedDeployment,
        times: CRASH_WINDOW_READS,
      }),
    );
    if (!hasCrashedDeployment(crashed)) return;
    const status =
      crashed.status === "CRASHED" || crashed.status === "FAILED" ? crashed.status : "CRASHED";
    const logs = yield* fetchDeployLogs(deploymentId);
    return yield* new ServiceDeployFailed({
      serviceId: input.serviceId,
      status,
      deploymentId,
      logs: [
        `instance of deployment ${deploymentId} crashed (restart policy NEVER)`,
        ...(logs.length > 0 ? [logs] : []),
      ].join("\n"),
    });
  });

const serviceDisconnect = Query.fn((id: string) => ({ id: Railway.serviceDisconnect({ id }).id }));

const serviceInstanceUpdate = Query.fn(
  (args: { environmentId: string; serviceId: string; input: ServiceInstanceUpdateInput }) =>
    Railway.serviceInstanceUpdate(args),
);

const serviceInstanceDeployLatestCommit = Query.fn((environmentId: string, serviceId: string) =>
  Railway.serviceInstanceDeploy({ environmentId, serviceId, latestCommit: true }),
);

const ensureInstance = (input: {
  environmentId: string;
  serviceId: string;
  source?: { image: string } | { repo: string };
}) =>
  Effect.gen(function* () {
    const existing = yield* getInstance(input.environmentId, input.serviceId);
    if (existing !== undefined) return existing;
    yield* addServiceInstance(input);
    // A new environment materializes every added instance at once, which can
    // take minutes; without the instance, later calls fail far from the cause.
    return yield* awaitInstance(input.environmentId, input.serviceId, 40).pipe(
      Effect.catchTag("Railway.ServicePending", (pending) =>
        getInstance(input.environmentId, input.serviceId).pipe(
          Effect.flatMap((instance) =>
            instance !== undefined ? Effect.succeed(instance) : Effect.fail(pending),
          ),
        ),
      ),
    );
  });

const decodeServiceConfigAttrs = Effect.fn(function* (input: {
  config: unknown;
  serviceId: string;
  hasRepo: boolean;
}) {
  if (input.config === undefined) {
    return {
      hasRegistryCredentials: false,
      attrs: {
        limits: undefined,
        ipv6Egress: undefined,
        imageUpdates: undefined,
        waitForChecks: undefined,
        website: undefined,
      },
    };
  }
  const limits = yield* serviceLimits(input.config, input.serviceId).pipe(
    Effect.catchTag("SchemaError", () => Effect.succeed(undefined)),
  );
  const hasRegistryCredentials = yield* hasStoredRegistryCredentials(
    input.config,
    input.serviceId,
  ).pipe(Effect.catchTag("SchemaError", () => Effect.succeed(false)));
  const rawIpv6Egress = yield* serviceIpv6Egress(input.config, input.serviceId).pipe(
    Effect.catchTag("SchemaError", () => Effect.succeedNone),
  );
  const ipv6Egress = Option.getOrUndefined(rawIpv6Egress);
  const rawImageUpdates = yield* serviceImageUpdates(input.config, input.serviceId).pipe(
    Effect.catchTag("SchemaError", () => Effect.succeed(undefined)),
  );
  const imageUpdates = normalizeObservedImageUpdates(rawImageUpdates);
  const waitForChecks = input.hasRepo
    ? yield* serviceCheckSuites(input.config, input.serviceId).pipe(
        Effect.catchTag("SchemaError", () => Effect.succeed(undefined)),
      )
    : undefined;
  const website = yield* serviceWebsite(input.config, input.serviceId).pipe(
    Effect.catchTag("SchemaError", () => Effect.succeed(undefined)),
  );
  return {
    hasRegistryCredentials,
    attrs: { limits, ipv6Egress, imageUpdates, waitForChecks, website },
  };
});

const toAttrs = (input: {
  service: CloudService;
  instance: ServiceInstanceResponse | undefined;
  domain: ServiceDomainRecord | undefined;
  projectId: string;
  environmentId: string;
  image?: string;
  port: number | undefined;
  codeHash: string;
  rpcToken: string;
  region: string | undefined;
  replicas?: number | undefined;
  limits?: ServiceLimits | undefined;
  registryCredentialsDigest?: Redacted.Redacted<string> | undefined;
  ipv6Egress: boolean | undefined;
  imageUpdates?: ObservedImageUpdates | undefined;
  waitForChecks?: boolean | undefined;
  website?: ObservedServiceWebsite | undefined;
  boundEnvKeys?: string[];
  privateHost?: string;
}): Service["Attributes"] => ({
  serviceId: input.service.id,
  name: input.service.name,
  projectId: input.projectId,
  environmentId: input.environmentId,
  image: input.image ?? input.instance?.source?.image ?? undefined,
  repo: input.instance?.source?.repo ?? undefined,
  healthcheckPath: input.instance?.healthcheckPath || undefined,
  healthcheckTimeout: input.instance?.healthcheckTimeout ?? undefined,
  replicas: input.replicas ?? input.instance?.numReplicas ?? undefined,
  limits: input.limits,
  registryCredentialsDigest: input.registryCredentialsDigest,
  buildCommand: input.instance?.buildCommand ?? undefined,
  startCommand: input.instance?.startCommand || undefined,
  cronSchedule: input.instance?.cronSchedule ?? undefined,
  rootDirectory: input.instance?.rootDirectory ?? undefined,
  region: input.region,
  ipv6Egress: input.ipv6Egress,
  imageUpdates: input.imageUpdates,
  waitForChecks: input.waitForChecks,
  website: input.website,
  port: input.port,
  url: input.domain?.url,
  domain: input.domain?.domain,
  dnsName: input.privateHost ?? `${input.service.name}.railway.internal`,
  rpcToken: Redacted.make(input.rpcToken),
  domainId: input.domain?.id,
  deploymentId: input.instance?.latestDeployment?.id,
  ...(input.boundEnvKeys !== undefined ? { boundEnvKeys: input.boundEnvKeys } : {}),
  code: { hash: input.codeHash },
});

export const ServiceProvider = () =>
  Provider.effect(
    Service,
    Effect.gen(function* () {
      const stack = yield* Stack;
      const { dotAlchemy } = yield* AlchemyContext;
      const virtualEntryPlugin = yield* Bundle.virtualEntryPlugin;
      const hosted = createRailwayHostedSupport({
        stackName: stack.name,
        stage: stack.stage,
        virtualEntryPlugin,
        dotAlchemy,
      });

      const read = ({
        id,
        fqn,
        olds,
        output,
        previous,
      }: Parameters<NonNullable<Provider.ProviderService<Service>["read"]>>[0]) =>
        Effect.gen(function* () {
          const projectId =
            output?.projectId ?? (olds !== undefined ? projectIdOf(olds.project) : undefined);
          const environmentId =
            output?.environmentId ??
            (olds !== undefined
              ? (environmentIdOf(olds.environment) ?? environmentIdOf(olds.project))
              : undefined);
          const name = yield* resolveName(id, olds?.name, output?.name);
          const found =
            output?.serviceId !== undefined && output.serviceId.length > 0
              ? yield* getById(output.serviceId)
              : projectId !== undefined
                ? yield* findByName(projectId, name)
                : undefined;
          if (found === undefined) return undefined;
          const resolvedProjectId = projectId ?? "";
          const resolvedEnvId = environmentId ?? "";
          const instance =
            resolvedEnvId.length > 0 ? yield* getInstance(resolvedEnvId, found.id) : undefined;
          if (resolvedEnvId.length > 0 && instance === undefined) return undefined;
          // A recorded domain id is the ownership boundary. Refresh an owned
          // domain, or look up the hostname explicitly named in
          // `publicDomain: { adopt }`, without claiming arbitrary domains.
          const adoptDomain =
            typeof olds?.publicDomain === "object" &&
            olds.publicDomain !== null &&
            typeof olds.publicDomain.adopt === "string"
              ? olds.publicDomain.adopt
              : undefined;
          let domain: ServiceDomainRecord | undefined;
          if (resolvedProjectId.length > 0 && resolvedEnvId.length > 0) {
            if (output?.domainId !== undefined) {
              domain = yield* findServiceDomainById({
                projectId: resolvedProjectId,
                environmentId: resolvedEnvId,
                serviceId: found.id,
                domainId: output.domainId,
              });
            } else if (adoptDomain !== undefined) {
              domain = yield* findServiceDomainByHostname({
                projectId: resolvedProjectId,
                environmentId: resolvedEnvId,
                serviceId: found.id,
                domain: adoptDomain,
              });
            }
          }
          const placement =
            resolvedEnvId.length > 0
              ? yield* readServicePlacement({
                  environmentId: resolvedEnvId,
                  projectId: resolvedProjectId,
                  serviceId: found.id,
                  legacy: instance?.region,
                  fallbackReplicas: instance?.numReplicas,
                })
              : undefined;
          const configDecoded = yield* decodeServiceConfigAttrs({
            config: placement?.config,
            serviceId: found.id,
            hasRepo: instance?.source?.repo != null,
          });
          const preservedImage =
            output?.image !== undefined &&
            isAutoUpdatedImage(
              instance?.source?.image,
              output.image,
              configDecoded.attrs.imageUpdates,
            )
              ? output.image
              : undefined;
          const privateHost =
            resolvedEnvId.length > 0
              ? yield* observePrivateHost(resolvedEnvId, found.id, found.name, placement?.config, {
                  known: placement !== undefined,
                  projectId: resolvedProjectId,
                })
              : undefined;
          const attrs = keepRecordedDeployment(
            toAttrs({
              service: found,
              privateHost,
              instance,
              domain,
              projectId: resolvedProjectId,
              environmentId: resolvedEnvId,
              image: preservedImage,
              port: output?.port ?? olds?.port,
              codeHash: output?.code.hash ?? "",
              rpcToken: plainEnvValue(output?.rpcToken) ?? "",
              region: placement?.region,
              replicas: placement?.replicas,
              ...configDecoded.attrs,
              registryCredentialsDigest: configDecoded.hasRegistryCredentials
                ? output?.registryCredentialsDigest
                : undefined,
              boundEnvKeys: output?.boundEnvKeys,
            }),
            output,
            instance?.latestDeployment?.status,
            (instance?.activeDeployments ?? []).length > 0,
          );
          if (output?.serviceId !== undefined && output.serviceId.length > 0) {
            // Keep only the recorded domainId so `publicDomain: false` and teardown can still find
            // it while leaving `domain` and `url` undefined to report out-of-band domain deletion.
            if (domain === undefined && output.domainId !== undefined) {
              return {
                ...attrs,
                domainId: output.domainId,
              };
            }
            return attrs;
          }
          const judged = yield* ownership.judgeFound(
            {
              kind: "service",
              environmentId: attrs.environmentId,
              name: attrs.name,
              id: attrs.serviceId,
              creator: { fqn },
            },
            attrs,
          );
          if (judged !== undefined && Unowned.is(judged)) return judged;
          if (previous?.serviceId === found.id && previous.environmentId === resolvedEnvId) {
            return undefined;
          }
          if (judged !== undefined) return judged;
          return olds?.name === undefined && matchesAlchemyPhysicalName(found.name)
            ? attrs
            : Unowned(attrs);
        });

      return Service.Provider.of({
        stables: ["serviceId", "projectId", "environmentId"],
        nuke: { dependsOn: ["Railway.Project", "Railway.Environment", "Railway.Group"] },

        diff: Effect.fn(function* ({ news: desired, output }) {
          // Runtime exports contain Effects that remain unevaluated during
          // planning. The bundle hash covers their code; they must not prevent
          // code-only changes from reaching the hash comparison below.
          const news = stripEffects(desired);
          if (news === undefined || output === undefined) return undefined;
          const preDeploy = "preDeploy" in news ? news.preDeploy : undefined;
          if (preDeploy !== undefined && !Effect.isEffect(preDeploy) && isResolved(preDeploy)) {
            const preDeployTimeout = preDeploy.timeoutSeconds;
            if (
              typeof preDeployTimeout === "number" &&
              !(
                Number.isInteger(preDeployTimeout) &&
                preDeployTimeout >= 1 &&
                preDeployTimeout <= 3600
              )
            ) {
              return yield* new ServicePreDeployTimeoutInvalid({
                timeoutSeconds: preDeployTimeout,
              });
            }
          }
          // An unresolved environment or project id belongs to a resource this deploy
          // creates or replaces, so this is a move.
          if (placementChanged(news, output)) {
            const project = "project" in news ? news.project : undefined;
            const nextProject = projectIdOf(project);
            const sameOrPendingProject =
              nextProject === output.projectId ||
              (nextProject === undefined && !Output.isResourceExpr(project));
            const name = "name" in news ? news.name : undefined;
            const sameOrPendingName =
              name !== undefined && (!isResolved(name) || name === output.name);
            return sameOrPendingProject && sameOrPendingName
              ? { action: "replace" as const, deleteFirst: true }
              : { action: "replace" as const };
          }
          const limits = "limits" in news ? news.limits : undefined;
          if (limits !== undefined && !Effect.isEffect(limits) && isResolved(limits)) {
            yield* validateServiceLimits(limits);
          }
          const website = "website" in news ? news.website : undefined;
          if (website !== undefined && !Effect.isEffect(website) && isResolved(website)) {
            const rawImage = "image" in news ? news.image : undefined;
            const rawMain = "main" in news ? news.main : undefined;
            const rawContext = "context" in news ? news.context : undefined;
            const rawRepo = "repo" in news ? news.repo : undefined;
            const imageSource =
              typeof rawImage === "string" &&
              rawImage.length > 0 &&
              (rawMain === undefined || rawMain === "") &&
              (rawContext === undefined || rawContext === "") &&
              (rawRepo === undefined || rawRepo === "");
            yield* validateServiceWebsite(website, { imageSource });
          }
          if (output.rpcToken !== undefined && !Redacted.isRedacted(output.rpcToken)) {
            return { action: "update" as const };
          }
          if (!isResolved(news)) return undefined;
          const source = yield* resolveRailwayServiceSource(news);
          if (source.mode === "main") {
            const hash = yield* hosted.hash({
              main: source.main,
              handler: news.handler,
              port: news.port,
              image: news.image,
              env: news.env,
              isExternal: news.isExternal,
              build: news.build,
              extraFiles: news.extraFiles,
            });
            if (hash !== output.code.hash) {
              return { action: "update" as const };
            }
          } else if (source.mode === "context") {
            const hash = yield* hashRailwayLocalContext(source);
            if (hash !== output.code.hash) {
              return { action: "update" as const };
            }
          }
          if (news.limits !== undefined) {
            if (limitsPatch(news.limits, output.limits) !== undefined) {
              return { action: "update" as const };
            }
          }
          if (news.website !== undefined) {
            if (websitePatch(news.website, output.website) !== undefined) {
              return { action: "update" as const };
            }
          }
          if (output.serviceId.length > 0) {
            if (
              news.registryCredentials === null &&
              output.registryCredentialsDigest !== undefined
            ) {
              return { action: "update" as const };
            }
            if (news.registryCredentials != null) {
              const nextDigest = yield* registryCredentialsDigest(
                output.serviceId,
                news.registryCredentials,
              );
              if (!sameRegistryCredentialsDigest(nextDigest, output.registryCredentialsDigest)) {
                return { action: "update" as const };
              }
            }
          }
          return undefined;
        }),

        read,

        observe: Effect.fn(function* ({ id, fqn, news, instanceId, previous }) {
          if (
            !isResolved(news.project) ||
            (news.environment !== undefined && !isResolved(news.environment)) ||
            (news.name !== undefined && !isResolved(news.name))
          ) {
            return Unresolved;
          }
          return yield* read({
            id,
            fqn,
            olds: {
              ...news,
              port: news.port !== undefined && isResolved(news.port) ? news.port : undefined,
            },
            output: undefined,
            instanceId,
            previous,
          });
        }),

        lookup: Effect.fn(
          function* (props: ServiceLookup) {
            const byId = "serviceId" in props ? yield* findById(props.serviceId) : undefined;
            if (
              props.projectId !== undefined &&
              byId !== undefined &&
              byId.projectId !== props.projectId
            ) {
              return undefined;
            }
            const projectId = "serviceId" in props ? byId?.projectId : props.projectId;
            const found =
              "serviceId" in props ? byId : yield* findByName(props.projectId, props.name);
            if (found === undefined || projectId === undefined) return undefined;
            const environmentId =
              props.environmentId ?? (yield* lookupProjectById(projectId))?.environmentId;
            if (environmentId === undefined || environmentId.length === 0) return undefined;
            const instance = yield* getInstance(environmentId, found.id);
            if (instance === undefined) return undefined;
            const { config } = yield* readEnvironmentConfig({ id: environmentId, projectId });
            const placement = summarizePlacement(
              serviceRegionPlacement(config, found.id),
              instance.region,
              instance.numReplicas,
            );
            const configDecoded = yield* decodeServiceConfigAttrs({
              config,
              serviceId: found.id,
              hasRepo: instance.source?.repo != null,
            });
            const listedDomains = yield* listServiceDomains(projectId, environmentId, found.id);
            const first = listedDomains[0];
            const domain: ServiceDomainRecord | undefined =
              first === undefined
                ? undefined
                : {
                    id: first.id,
                    domain: first.domain,
                    serviceId: first.serviceId,
                    environmentId: first.environmentId,
                    projectId: first.projectId ?? undefined,
                    targetPort: first.targetPort ?? undefined,
                    syncStatus: first.syncStatus,
                    url: `https://${first.domain}`,
                  };
            const privateHost = yield* observePrivateHost(
              environmentId,
              found.id,
              found.name,
              config,
              { known: true, projectId },
            );
            return toAttrs({
              service: found,
              privateHost,
              instance,
              domain,
              projectId,
              environmentId,
              port: domain?.targetPort,
              codeHash: "",
              rpcToken: "",
              region: placement.region,
              replicas: placement.replicas,
              ...configDecoded.attrs,
              registryCredentialsDigest: undefined,
            });
          },
          // Railway answers an id it doesn't know with Not Authorized, so that is a miss too.
          Effect.catchTag("RailwayForbidden", () => Effect.undefined),
        ),

        list: () =>
          listInOwnedProjects("service", ({ project, environmentIds, owns }) =>
            Effect.gen(function* () {
              const liveServices = yield* listLiveProjectServices(project.projectId);
              const services = new Map(
                liveServices
                  .filter((service) => owns("service", service))
                  .map((service) => [service.id, service]),
              );
              if (services.size === 0) return [];
              const perEnvironment = yield* serviceInstancesIn(
                project.projectId,
                environmentIds,
                (instance) => ({ ...instanceFields(instance), serviceId: instance.serviceId }),
              );
              const liveInstanceEnvs = new Set<string>();
              const items = environmentIds.map((environmentId, index) =>
                perEnvironment[index]!.flatMap((instance) => {
                  if (isGoneInstance(instance)) return [];
                  liveInstanceEnvs.add(`${instance.serviceId}:${environmentId}`);
                  const service = services.get(instance.serviceId);
                  if (service === undefined || !owns("service", service, environmentId)) return [];
                  return [
                    toAttrs({
                      service,
                      instance,
                      domain: undefined,
                      projectId: project.projectId,
                      environmentId,
                      port: undefined,
                      codeHash: "",
                      rpcToken: "",
                      region: undefined,
                      ipv6Egress: undefined,
                    }),
                  ];
                }),
              );
              const listed = items.flat();
              const orphans = Array.from(services.values()).flatMap((service) =>
                environmentIds
                  .filter(
                    (envId) =>
                      !liveInstanceEnvs.has(`${service.id}:${envId}`) &&
                      owns("service", service, envId),
                  )
                  .map((ownedEnvId) =>
                    toAttrs({
                      service,
                      instance: undefined,
                      domain: undefined,
                      projectId: project.projectId,
                      environmentId: ownedEnvId,
                      port: undefined,
                      codeHash: "",
                      rpcToken: "",
                      region: undefined,
                      ipv6Egress: undefined,
                    }),
                  ),
              );
              return [...listed, ...orphans];
            }),
          ),

        // Circular Service↔Function RPC binds `dnsName` / `port` / `rpcToken`.
        // Those are knowable from the physical name and props; the cloud
        // service is created in reconcile (and re-synced in converge).
        precreate: Effect.fn(function* ({ id, news, bindings }) {
          const name = yield* resolveName(
            id,
            typeof news.name === "string" ? news.name : undefined,
          );
          const port = typeof news.port === "number" ? news.port : DEFAULT_PORT;
          const bound = collectBindingState(bindings ?? []);
          const dnsPrefix =
            bound.privateEndpoint !== undefined ? (bound.privateEndpoint ?? name) : name;
          return {
            serviceId: "",
            name,
            projectId: "",
            environmentId: "",
            image: undefined,
            repo: undefined,
            healthcheckPath: undefined,
            healthcheckTimeout: undefined,
            replicas: undefined,
            limits: undefined,
            registryCredentialsDigest: undefined,
            buildCommand: undefined,
            startCommand: undefined,
            cronSchedule: undefined,
            rootDirectory: undefined,
            region: undefined,
            ipv6Egress: undefined,
            imageUpdates: undefined,
            waitForChecks: undefined,
            website: undefined,
            port,
            url: undefined,
            domain: undefined,
            dnsName: `${dnsPrefix}.railway.internal`,
            rpcToken: Redacted.make(plainEnvValue(news.rpcToken) ?? ""),
            domainId: undefined,
            deploymentId: undefined,
            code: { hash: "" },
          } satisfies Service["Attributes"];
        }),

        reconcile: Effect.fn(function* ({ id, fqn, news, olds, output, bindings, session }) {
          const props = news;
          const projectId = projectIdOf(props.project) ?? output?.projectId;
          if (projectId === undefined) {
            return yield* new ServiceProjectRequired({
              message: "Service requires a resolved Railway.Project",
            });
          }
          const environmentId =
            environmentIdOf(props.environment) ??
            environmentIdOf(props.project) ??
            output?.environmentId;
          if (environmentId === undefined) {
            return yield* new ServiceProjectRequired({
              message:
                "Service requires a Railway environment (pass environment or a Project with environmentId)",
            });
          }
          const preDeployTimeout = props.preDeploy?.timeoutSeconds;
          if (
            typeof preDeployTimeout === "number" &&
            !(
              Number.isInteger(preDeployTimeout) &&
              preDeployTimeout >= 1 &&
              preDeployTimeout <= 3600
            )
          ) {
            return yield* new ServicePreDeployTimeoutInvalid({ timeoutSeconds: preDeployTimeout });
          }
          const name = yield* resolveName(id, props.name, output?.name);
          yield* validateServiceLimits(props.limits);
          yield* validateRegistryCredentials(props.registryCredentials);
          const source = yield* resolveRailwayServiceSource(props);
          yield* validateServiceWebsite(props.website, {
            imageSource: source.mode === "image",
          });
          if (props.registryCredentials != null && source.mode !== "image") {
            return yield* new ServiceSourceInvalid({
              message:
                "Railway.Service `registryCredentials` applies only to a service that runs an `image` (without `main`, `context` or `repo`).",
            });
          }
          // Image update policy belongs to `source.image`. `main`, `context`
          // and `repo` services have no image source to update, so fail
          // before any cloud call instead of writing a policy Railway ignores.
          let desiredImageUpdates:
            | Effect.Success<ReturnType<typeof validateImageUpdates>>
            | undefined;
          if (props.imageUpdates !== undefined) {
            if (source.mode !== "image") {
              return yield* new ServiceSourceInvalid({
                message:
                  "Railway.Service `imageUpdates` applies only to a service that runs a public image (`image` without `main`, `context` or `repo`).",
              });
            }
            desiredImageUpdates = yield* validateImageUpdates(props.imageUpdates);
          }
          // "Wait for CI" gates GitHub deploys. `image`, `main` and `context`
          // services have none, so fail before any cloud call instead of
          // ignoring the prop.
          if (props.waitForChecks !== undefined && source.mode !== "repo") {
            return yield* new ServiceSourceInvalid({
              message:
                "Railway.Service `waitForChecks` applies only to a `repo` service (Wait for CI gates GitHub deploys).",
            });
          }
          const hostedMain = source.mode === "main" ? source.main : undefined;
          const localContext: RailwayLocalContextSource | undefined =
            source.mode === "context" ? source : undefined;
          const bound = collectBindingState(bindings ?? []);
          yield* assertHostDisk({ name, mounts: bound.mounts });
          yield* assertReplicaCount({ name, replicas: props.replicas });
          if (bound.mounts.length > 0 && props.replicas !== undefined) {
            yield* assertSingleReplica({
              name,
              serviceId: output?.serviceId,
              replicas: props.replicas,
              regions: props.region !== undefined ? [props.region] : [],
            });
          }
          const port = hostedMain !== undefined ? (props.port ?? DEFAULT_PORT) : props.port;
          const rpcToken =
            hostedMain !== undefined
              ? (plainEnvValue(props.rpcToken) ?? plainEnvValue(output?.rpcToken) ?? "")
              : "";
          const env = {
            ...bound.env,
            ...(hostedMain !== undefined ? hosted.alchemyEnv : {}),
            ...(port !== undefined ? { PORT: String(port) } : {}),
            ...toEnvVariables(props.env),
            // Only a hosted program has a token. Setting an empty one would
            // add a variable, and a redeploy, to a service that ignores it.
            ...(rpcToken.length > 0 ? { [RPC_TOKEN_ENV]: Redacted.make(rpcToken) } : {}),
          };

          let sourceImage: string | undefined;
          let sourceRepo: string | undefined;
          let localPrepared:
            | Effect.Success<ReturnType<typeof prepareRailwayLocalContext>>
            | undefined;
          let codeHash = output?.code.hash ?? "";
          let hashed:
            | {
                bundled: { files: ReadonlyArray<{ path: string; content: string | Uint8Array }> };
                dockerfile: string;
                codeHash: string;
                packageJson: string | undefined;
              }
            | undefined;
          if (source.mode === "main") {
            yield* (session?.note ?? ((_message: string) => Effect.void))(
              `Bundling ${id} program...`,
            );
            hashed = yield* hosted.computeCodeHash({
              main: source.main,
              handler: props.handler,
              port,
              image: props.image,
              env: props.env,
              isExternal: props.isExternal,
              build: props.build,
              extraFiles: props.extraFiles,
            });
            codeHash = hashed.codeHash;
          } else if (source.mode === "context") {
            localPrepared = yield* prepareRailwayLocalContext(source);
            codeHash = localPrepared.codeHash;
          } else if (source.mode === "image") {
            sourceImage = source.image;
          } else {
            sourceRepo = source.repo;
          }

          const owned = {
            kind: "service",
            environmentId,
            name,
            creator: { fqn, userGiven: props.name !== undefined },
          } as const;
          const reconcile = { output, olds };
          const initialSource =
            sourceImage !== undefined && props.registryCredentials == null
              ? { image: sourceImage }
              : undefined;
          const attachRepoAfterSettings = sourceRepo !== undefined;
          const resolveExisting = Effect.fnUntraced(function* (candidate: CloudService) {
            let attachSibling = false;
            if (props.name !== undefined && matchesAlchemyPhysicalName(candidate.name)) {
              const existingInstance = yield* getInstance(environmentId, candidate.id);
              attachSibling = existingInstance === undefined;
            }
            return yield* resolveRacedCreate(candidate, {
              target: owned,
              generated:
                (props.name === undefined && matchesAlchemyPhysicalName(candidate.name)) ||
                attachSibling,
              projectId,
              resourceType: "Railway.Service",
              logicalId: id,
              reconcile,
            });
          });
          const { current, existed, previousName, createdAsWebsite } =
            yield* ownership.withCreateClaim(
              { ...owned, id: output?.serviceId },
              reconcile,
              findByName(projectId, name).pipe(Effect.map((found) => found !== undefined)),
            )(
              Effect.gen(function* () {
                let found: CloudService | undefined =
                  output?.serviceId !== undefined && output.serviceId.length > 0
                    ? yield* getById(output.serviceId)
                    : undefined;
                if (found === undefined) {
                  if (!output?.serviceId) {
                    const byName = yield* findByName(projectId, name);
                    if (byName !== undefined) {
                      found = yield* resolveExisting(byName);
                    }
                  }
                }

                const alreadyExisted = found !== undefined;
                let createdAsWebsite = false;
                if (found === undefined) {
                  const createWebsiteKind = props.website != null;
                  const attemptCreate = serviceCreate({
                    projectId,
                    environmentId,
                    name,
                    ...(initialSource !== undefined ? { source: initialSource } : {}),
                    ...(createWebsiteKind ? { kind: "WEBSITE" as const } : {}),
                  }).pipe(
                    Effect.tap(() =>
                      Effect.sync(() => {
                        if (createWebsiteKind) createdAsWebsite = true;
                      }),
                    ),
                    // A create racing another of the same name fails with RailwayNameTaken, and the
                    // other service may be listed only later.
                    Effect.catchTag("RailwayNameTaken", (error) =>
                      findByName(projectId, name).pipe(
                        Effect.repeat({
                          schedule: Schedule.spaced("2 seconds"),
                          until: (existing) => existing !== undefined,
                          times: 5,
                        }),
                        Effect.flatMap(
                          Effect.fnUntraced(function* (existing) {
                            if (existing === undefined) return yield* error;
                            return yield* resolveExisting(existing);
                          }),
                        ),
                      ),
                    ),
                  );
                  found = yield* attemptCreate.pipe(
                    // Concurrent same-name creates can fail with RailwayRequestProcessingError, and a
                    // dropped connection raises RailwayNoResponse (or a statusless
                    // GraphQLTransportError); read back before retrying once.
                    Effect.catchIf(
                      (error) =>
                        error._tag === "RailwayRequestProcessingError" || isNoResponse(error),
                      Effect.fnUntraced(function* () {
                        const existing = yield* findByName(projectId, name).pipe(
                          Effect.repeat({
                            schedule: Schedule.spaced("1 second"),
                            until: (row) => row !== undefined,
                            times: 3,
                          }),
                        );
                        if (existing === undefined) return yield* attemptCreate;
                        const resolved = yield* resolveExisting(existing);
                        if (createWebsiteKind) createdAsWebsite = true;
                        return resolved;
                      }),
                    ),
                  );
                }
                if (found === undefined || isGoneService(found)) {
                  return yield* new ServiceNotCreated({ resourceName: name, projectId });
                }
                const previousName = found.name;
                if (found.name !== name) {
                  yield* ownership.beforeRename(
                    { ...owned, name: found.name, id: found.id },
                    reconcile,
                  );
                  found = yield* serviceUpdate(found.id, name);
                }
                return { current: found, existed: alreadyExisted, previousName, createdAsWebsite };
              }),
            );

          yield* ownership.afterCreate({ ...owned, id: output?.serviceId }, current.id, reconcile);

          // The service instance must exist in this environment before a
          // domain can be generated (`railway domain` / Terraform both
          // operate on a live service instance). A fresh `serviceCreate`
          // instance lands asynchronously; an existing service may have
          // no instance in this environment yet.
          let instance = existed
            ? yield* ensureInstance({
                environmentId,
                serviceId: current.id,
                source: initialSource,
              })
            : ((yield* waitForInstance(environmentId, current.id)) ??
              (yield* ensureInstance({
                environmentId,
                serviceId: current.id,
                source: initialSource,
              })));
          const repoPending = attachRepoAfterSettings && instance?.source?.repo == null;

          const publicDomain = props.publicDomain !== false;
          const adoptDomain =
            typeof props.publicDomain === "object" && props.publicDomain !== null
              ? props.publicDomain.adopt
              : undefined;
          const previousAdoptDomain =
            typeof olds?.publicDomain === "object" && olds.publicDomain !== null
              ? olds.publicDomain.adopt
              : undefined;
          const desiredEdgeRules = props.edgeRules;
          const clearingEdgeRules =
            desiredEdgeRules === null ||
            (Array.isArray(desiredEdgeRules) && desiredEdgeRules.length === 0);
          // Railway auto-provisions a ServiceDomain on `serviceCreate({ kind: "WEBSITE" })`.
          // Reuse it when `publicDomain` is enabled (avoiding a duplicate domain), or delete
          // it when this new service declares `publicDomain: false`.
          const autoWebsiteDomain = createdAsWebsite
            ? (yield* listServiceDomains(projectId, environmentId, current.id).pipe(
                Effect.repeat({
                  schedule: Schedule.spaced("1 second"),
                  until: (rows) => rows.length > 0,
                  times: 3,
                }),
              ))[0]
            : undefined;
          let domain: ServiceDomainRecord | undefined;
          if (publicDomain) {
            // Railway's generated-domain API refuses a service that already
            // has PORT (or other env) set — it returns "please try again"
            // forever. Create the hostname on a bare service, then sync env.
            yield* (session?.note ?? ((_message: string) => Effect.void))(
              `Creating service domain for ${id}...`,
            );
            domain = yield* ensureServiceDomain({
              projectId,
              environmentId,
              serviceId: current.id,
              domainId:
                output?.domainId ??
                (adoptDomain === undefined ? (autoWebsiteDomain?.id ?? null) : null),
              adoptDomain,
              previousAdoptDomain,
              subdomain: props.subdomain,
            });
            if (
              typeof adoptDomain === "string" &&
              previousAdoptDomain === undefined &&
              olds?.publicDomain !== false &&
              output?.domainId !== undefined &&
              domain.id !== output.domainId
            ) {
              yield* deleteOwnedServiceDomain({
                projectId,
                environmentId,
                serviceId: current.id,
                domainId: output.domainId,
                domain: output.domain,
              });
            }
          } else {
            if (clearingEdgeRules) {
              // Clear edge rules while the public domain is still active so Railway
              // accepts the edgeConfig write before domain teardown.
              yield* syncServiceEdge({
                environmentId,
                serviceId: current.id,
                edgeRules: desiredEdgeRules,
              });
            }
            if (autoWebsiteDomain !== undefined && autoWebsiteDomain.id !== output?.domainId) {
              yield* deleteOwnedServiceDomain({
                projectId,
                environmentId,
                serviceId: current.id,
                domainId: autoWebsiteDomain.id,
                domain: autoWebsiteDomain.domain,
              });
            }
            // Only the recorded generated domain belongs to this resource.
            // Adoption does not populate domainId/domain, so a foreign
            // domain stays.
            yield* deleteOwnedServiceDomain({
              projectId,
              environmentId,
              serviceId: current.id,
              domainId: output?.domainId,
              domain: output?.domain,
            });
          }

          if (
            bound.mounts.length > 0 ||
            (existed && props.replicas !== undefined && props.replicas > 1)
          ) {
            const attached = yield* listServiceVolumes(environmentId, projectId, current.id);
            yield* assertHostDisk({
              name,
              mounts: [
                ...bound.mounts,
                ...attached
                  .filter((row) => !bound.mounts.some((mount) => mount.volumeId === row.volumeId))
                  .map((row) => ({ volumeId: row.volumeId, path: row.mountPath })),
              ],
            });
            // Railway cannot use replicas with volumes, and a volume attached outside this
            // Service is not a bound mount, so ask Railway.
            if (
              props.replicas !== undefined &&
              props.replicas > 1 &&
              bound.mounts.length === 0 &&
              attached.length > 0
            ) {
              yield* assertSingleReplica({
                name,
                serviceId: current.id,
                replicas: props.replicas,
                regions: props.region !== undefined ? [props.region] : [],
              });
            }
          }
          let needsDeploy = false;
          // An uploaded program (a local context or a hosted `main`) is what
          // runs: disconnect any image or repo source the service had, or
          // Railway keeps deploying that instead of the upload.
          const uploadSource = hostedMain !== undefined || localContext !== undefined;
          let localSourceChanged =
            uploadSource && (instance?.source?.repo != null || instance?.source?.image != null);
          const disconnectImageForWebsite =
            !uploadSource &&
            props.website != null &&
            sourceRepo !== undefined &&
            instance?.source?.image != null;

          if (localSourceChanged || disconnectImageForWebsite) {
            yield* serviceDisconnect(current.id);
            needsDeploy = true;
            instance = (yield* getInstance(environmentId, current.id)) ?? instance;
          }

          const leavingContext = olds?.context !== undefined && olds.context.length > 0;
          const leavingMain =
            olds?.main !== undefined && olds.main.length > 0 && hostedMain === undefined;
          const clearsDockerfilePath =
            leavingContext &&
            (source.mode === "image" ||
              (source.mode === "repo" && props.dockerfilePath === undefined));
          const clearingContextDockerfile =
            localPrepared !== undefined &&
            localPrepared.dockerfilePath === undefined &&
            props.dockerfilePath === undefined &&
            instance?.dockerfilePath != null &&
            instance.dockerfilePath.length > 0;
          const dockerfilePath =
            localPrepared?.dockerfilePath ??
            (clearsDockerfilePath || clearingContextDockerfile ? null : props.dockerfilePath);
          // Railway's switch before this reconcile changes it: an omitted `tracing` keeps it,
          // and exporter settings written while it was on are ours to remove.
          const observedTracing = instance?.tracingEnabled ?? undefined;
          const oldSource =
            olds !== undefined
              ? yield* resolveRailwayServiceSource(olds).pipe(Effect.option)
              : Option.none();
          const oldSourceImage =
            Option.isSome(oldSource) && oldSource.value.mode === "image"
              ? oldSource.value.image
              : undefined;
          let knownConfig: { readonly config: EnvironmentConfig | undefined } | undefined;
          let effectiveImageUpdates: ObservedImageUpdates | undefined;
          if (
            sourceImage !== undefined &&
            oldSourceImage !== undefined &&
            sameImage(oldSourceImage, sourceImage) &&
            !sameImage(instance?.source?.image, sourceImage) &&
            mayBeAutoUpdatedImage(instance?.source?.image, sourceImage)
          ) {
            const { config } = yield* readEnvironmentConfig({ id: environmentId, projectId });
            knownConfig = { config };
            const observedPolicy = yield* serviceImageUpdates(config, current.id);
            effectiveImageUpdates =
              desiredImageUpdates !== undefined
                ? { ...observedPolicy, ...desiredImageUpdates }
                : observedPolicy;
          }
          const clearRegistryCredentials = props.registryCredentials === null;
          const credentialsPlan = yield* registryCredentialsToSend(
            current.id,
            props.registryCredentials,
            output?.registryCredentialsDigest,
          );
          // Effect-native images must answer HTTP before Railway
          // stamps SUCCESS — otherwise waitForDeploymentById returns
          // while `/up` is still building and public GET hangs.
          // Default `/health`, not `/`: user fetch handlers often 404
          // `/` (BucketApi) and Railway treats that as FAILED.
          const declaredHealthcheckPath =
            props.healthcheckPath !== undefined ? props.healthcheckPath : props.healthcheck;
          const effectiveHealthcheckPath =
            declaredHealthcheckPath === null
              ? null
              : (declaredHealthcheckPath ??
                (hostedMain !== undefined ? "/health" : leavingMain ? null : undefined));
          const effectiveHealthcheckTimeout =
            props.healthcheckTimeout ??
            (hostedMain !== undefined && declaredHealthcheckPath !== null
              ? 300
              : leavingMain
                ? null
                : undefined);
          const instanceDelta = instanceSettingsDelta({
            instance,
            sourceImage,
            sourceRepo: repoPending ? undefined : sourceRepo,
            imageUpdates: effectiveImageUpdates,
            registryCredentials: credentialsPlan.send,
            props: {
              ...props,
              dockerfilePath,
              healthcheckPath: effectiveHealthcheckPath,
              healthcheckTimeout: effectiveHealthcheckTimeout,
              cronSchedule:
                props.cronSchedule ?? (olds?.cronSchedule !== undefined ? null : undefined),
            },
          });
          if (instanceDelta !== undefined) {
            yield* withEnvironmentConfigLock(
              environmentId,
              serviceInstanceUpdate({
                environmentId,
                serviceId: current.id,
                input: instanceDelta,
              }),
            );
            needsDeploy = true;
          }

          // A region change on a service with a mounted volume fails if an earlier deploy
          // (such as a volume mount deploy or an older container still REMOVING) is still
          // active; let recent deployments reach terminal status first.
          if (
            existed &&
            props.region !== undefined &&
            output?.region !== undefined &&
            props.region !== output.region
          ) {
            yield* waitForDeploymentsSettled(environmentId, current.id);
            instance = (yield* getInstance(environmentId, current.id)) ?? instance;
          }

          // Pin `deploy.multiRegionConfig` before the build, then again after,
          // in case the deploy wrote the workspace default back.
          const serviceId = current.id;
          const placeRegion = (currentKnownConfig?: {
            readonly config: EnvironmentConfig | undefined;
          }) =>
            syncServicePlacement({
              environmentId,
              projectId,
              serviceId,
              region: props.region,
              replicas: props.replicas,
              legacy: instance?.region,
              fallbackReplicas: instance?.numReplicas,
              knownConfig: currentKnownConfig,
            });
          const prePlaced =
            props.region !== undefined || props.replicas !== undefined
              ? yield* placeRegion()
              : undefined;
          if (prePlaced !== undefined) {
            knownConfig = { config: prePlaced.config };
          }
          if (props.limits !== undefined) {
            const limitsSync = yield* syncServiceLimits({
              environmentId,
              projectId,
              serviceId,
              limits: props.limits,
              knownConfig,
            });
            knownConfig = limitsSync.knownConfig;
            if (limitsSync.changed) needsDeploy = true;
          }
          const placeIpv6Egress = (
            currentKnownConfig?: {
              readonly config: EnvironmentConfig | undefined;
            },
            skipDeploys?: boolean,
          ) =>
            syncServiceIpv6Egress({
              environmentId,
              projectId,
              serviceId,
              enabled: props.ipv6Egress,
              knownConfig: currentKnownConfig,
              skipDeploys,
            });
          if (props.ipv6Egress !== undefined) {
            const preIpv6 = yield* placeIpv6Egress(knownConfig);
            knownConfig = preIpv6.knownConfig;
            if (preIpv6.changed) needsDeploy = true;
          }

          let websiteChanged = false;
          if (!createdAsWebsite && props.website != null) {
            const upgraded = yield* ensureServiceKindWebsite({
              environmentId,
              serviceId,
            });
            if (upgraded) {
              websiteChanged = true;
              knownConfig = undefined;
            }
          }
          if (props.website !== undefined) {
            const websiteSync = yield* syncServiceWebsite({
              environmentId,
              projectId,
              serviceId,
              website: props.website,
              knownConfig,
            });
            knownConfig = websiteSync.knownConfig;
            if (websiteSync.changed) websiteChanged = true;
          }
          if (websiteChanged) needsDeploy = true;

          if (clearRegistryCredentials) {
            const cleared = yield* clearServiceRegistryCredentials({
              environmentId,
              projectId,
              serviceId,
              knownConfig,
            });
            knownConfig = cleared.knownConfig;
          }

          if (uploadSource) {
            const triggersChanged = yield* clearDeploymentTriggers({
              projectId,
              environmentId,
              serviceId: current.id,
            });
            if (triggersChanged) {
              needsDeploy = true;
              localSourceChanged = true;
              knownConfig = undefined;
            }
          }

          const tracingVars = managedTracingEnv({
            next: props.tracing,
            previous: olds?.tracing,
            observed: observedTracing,
          });
          const envChanged = yield* syncEnv({
            projectId,
            environmentId,
            serviceId: current.id,
            desired: {
              ...tracingVars.desired,
              ...env,
            },
            previous: {
              ...((plainEnvValue(output?.rpcToken) ?? "").length > 0
                ? { [RPC_TOKEN_ENV]: "" }
                : {}),
              ...(olds?.port !== undefined || olds?.main !== undefined ? { PORT: "" } : {}),
              ...(olds?.main !== undefined ? hosted.alchemyEnv : {}),
              ...Object.fromEntries((output?.boundEnvKeys ?? []).map((name) => [name, ""])),
              ...tracingVars.previous,
              ...toEnvRecord(olds?.env),
            },
          });
          if (envChanged) {
            needsDeploy = true;
            knownConfig = undefined;
          }

          if (domain !== undefined && port !== undefined) {
            const previousPort = domain.targetPort;
            domain = yield* syncServiceDomainTargetPort(domain, port);
            if (domain.targetPort !== previousPort) {
              knownConfig = undefined;
            }
          }

          if (publicDomain || !clearingEdgeRules) {
            const edgeChanged = yield* syncServiceEdge({
              environmentId,
              serviceId: current.id,
              edgeRules: desiredEdgeRules,
            });
            if (edgeChanged) {
              knownConfig = undefined;
            }
          }

          if (bound.mounts.length > 0) {
            const placed = yield* readServiceReplicas({
              environmentId,
              projectId,
              serviceId: current.id,
              fallback: instance?.numReplicas,
              config: knownConfig?.config ?? prePlaced?.config,
            });
            yield* assertSingleReplica({
              name,
              serviceId: current.id,
              ...placed,
            });
          }

          let mountAdopt = false;
          if (bound.mounts.length > 0) {
            mountAdopt = yield* ownership.resolveAdopt(fqn);
          }
          const mountsChanged = yield* syncMounts({
            environmentId,
            projectId,
            serviceId: current.id,
            mounts: bound.mounts,
            resourceType: "Railway.Service",
            adopt: mountAdopt,
          });
          if (mountsChanged) knownConfig = undefined;

          let deployHead = instanceDelta?.source?.repo !== undefined;
          if (sourceRepo !== undefined) {
            const branchChanged = yield* syncBranch({
              projectId,
              environmentId,
              serviceId: current.id,
              repo: sourceRepo,
              branch: props.branch,
            });
            if (branchChanged) {
              needsDeploy = true;
              deployHead = true;
              knownConfig = undefined;
            }
            if (repoPending) {
              const priorDeploymentId = instance?.latestDeployment?.id;
              const attachReplicas = props.replicas ?? instance?.numReplicas;
              yield* withEnvironmentConfigLock(
                environmentId,
                serviceInstanceUpdate({
                  environmentId,
                  serviceId: current.id,
                  input: {
                    source: { repo: sourceRepo },
                    ...(attachReplicas != null ? { numReplicas: attachReplicas } : {}),
                  },
                }),
              );
              knownConfig = undefined;
              instance = (yield* getInstance(environmentId, current.id)) ?? instance;
              const attachStartedDeploy =
                instance?.latestDeployment != null &&
                instance.latestDeployment.id !== priorDeploymentId;
              needsDeploy = !attachStartedDeploy;
              deployHead = !attachStartedDeploy;
            }
            if (props.waitForChecks !== undefined) {
              const checksSync = yield* syncCheckSuites({
                environmentId,
                projectId,
                serviceId: current.id,
                waitForChecks: props.waitForChecks,
                knownConfig,
              });
              knownConfig = checksSync.knownConfig;
            }
          }

          if (
            yield* syncAutoUpdates({
              projectId,
              environmentId,
              serviceId: current.id,
              enabled: props.autoUpdates,
            })
          ) {
            knownConfig = undefined;
          }

          if (desiredImageUpdates !== undefined) {
            const imageUpdatesSync = yield* syncServiceImageUpdates({
              projectId,
              environmentId,
              serviceId: current.id,
              desired: desiredImageUpdates,
              knownConfig,
            });
            knownConfig = imageUpdatesSync.knownConfig;
          }

          const latest = instance?.latestDeployment;
          const latestOk = deployReady(latest?.status);
          const message = uploadMessage(id, codeHash);
          const needsUpload =
            uploadSource &&
            (codeHash !== output?.code.hash || !latestOk || localSourceChanged || websiteChanged);
          const queuedUpload =
            needsUpload && !localSourceChanged && !needsDeploy
              ? queuedUploadOf(latest, message)
              : undefined;
          const shouldUpload = needsUpload && queuedUpload === undefined;
          const note = session?.note ?? ((_message: string) => Effect.void);
          let watchedDeploymentId: string | undefined;
          const deployBudgetTarget = (): DeployBudgetTarget => ({
            healthcheckPath:
              effectiveHealthcheckPath !== undefined
                ? effectiveHealthcheckPath
                : instance?.healthcheckPath,
            healthcheckTimeout:
              effectiveHealthcheckTimeout !== undefined
                ? effectiveHealthcheckTimeout
                : instance?.healthcheckTimeout,
          });

          if (queuedUpload !== undefined) {
            yield* note(`Waiting for queued Railway build ${queuedUpload}`);
            const queued = yield* waitForDeploymentById({
              deploymentId: queuedUpload,
              serviceId: current.id,
              environmentId,
              follow: false,
              observed: deployBudgetTarget(),
            });
            instance = queued.instance;
            watchedDeploymentId = queued.deploymentId;
          }

          if (shouldUpload) {
            yield* note(`Preparing ${id} build context...`);
            const tarball =
              localPrepared !== undefined
                ? yield* localPrepared.pack(current.id)
                : hostedMain !== undefined && hashed !== undefined
                  ? yield* hosted
                      .writeContext({
                        id,
                        props: {
                          main: hostedMain,
                          handler: props.handler,
                          port,
                          image: props.image,
                          env: props.env,
                          isExternal: props.isExternal,
                          build: props.build,
                          extraFiles: props.extraFiles,
                        },
                        hashed,
                      })
                      .pipe(Effect.flatMap(tarGzipDirectory))
                  : yield* new ServiceSourceInvalid({
                      message: "Railway.Service upload source was not prepared",
                    });
            yield* note(`Uploading ${id} build context to Railway...`);
            const uploaded = yield* uploadDeployTarball({
              projectId,
              environmentId,
              serviceId: current.id,
              tarball,
              message,
            });
            yield* note(`Queued Railway build ${uploaded.deploymentId}`);
            const built = yield* waitForDeploymentById({
              deploymentId: uploaded.deploymentId,
              serviceId: current.id,
              environmentId,
              follow: false,
              observed: deployBudgetTarget(),
            });
            instance = built.instance;
            watchedDeploymentId = built.deploymentId;
          } else if (
            (!uploadSource && (needsDeploy || instance?.latestDeployment == null)) ||
            (uploadSource && needsDeploy)
          ) {
            if (sourceRepo !== undefined) {
              // Without `commitSha` the deploy rebuilds the current commit; `latestCommit`
              // pulls the branch head.
              if (deployHead || instance?.latestDeployment == null) {
                yield* serviceInstanceDeployLatestCommit(environmentId, current.id);
              } else {
                yield* serviceInstanceDeploy(environmentId, current.id);
              }
              instance = (yield* getInstance(environmentId, current.id)) ?? instance;
            } else {
              // Right after the deploy call, `latestDeployment` can still be the previous one.
              const deploymentId = yield* serviceInstanceDeploy(environmentId, current.id);
              const deployed = yield* waitForDeploymentById({
                deploymentId,
                serviceId: current.id,
                environmentId,
                follow: true,
                observed: deployBudgetTarget(),
              });
              instance = deployed.instance;
              watchedDeploymentId = deployed.deploymentId;
            }
          } else if (!uploadSource && sourceRepo === undefined && latest != null && !latestOk) {
            const deploymentId =
              existed && deployFailed(latest.status)
                ? yield* serviceInstanceDeploy(environmentId, current.id)
                : latest.id;
            const deployed = yield* waitForDeploymentById({
              deploymentId,
              serviceId: current.id,
              environmentId,
              follow: true,
              observed: deployBudgetTarget(),
            });
            instance = deployed.instance;
            watchedDeploymentId = deployed.deploymentId;
          }

          if (watchedDeploymentId !== undefined || needsDeploy) {
            knownConfig = undefined;
          }

          const placement = yield* placeRegion(knownConfig);
          const postIpv6 =
            props.ipv6Egress !== undefined
              ? yield* placeIpv6Egress({ config: placement.config }, false)
              : undefined;
          const finalConfig = postIpv6?.knownConfig?.config ?? placement.config;

          const settled = yield* getInstance(environmentId, current.id);
          const latestId = settled?.latestDeployment?.id;
          const catchingUp =
            sourceRepo === undefined &&
            latestId !== undefined &&
            latestId !== instance?.latestDeployment?.id;
          if (catchingUp) {
            const caughtUp = yield* waitForDeploymentById({
              deploymentId: latestId,
              serviceId: current.id,
              environmentId,
              follow: true,
              observed: settled,
            });
            instance = caughtUp.instance;
            watchedDeploymentId = caughtUp.deploymentId;
          } else if (settled !== undefined) {
            instance = settled;
          }

          yield* failIfInstanceCrashed({
            instance,
            deploymentId: watchedDeploymentId,
            serviceId: current.id,
            environmentId,
            restartPolicyType: props.restartPolicyType,
          });

          const configDecoded = yield* decodeServiceConfigAttrs({
            config: finalConfig,
            serviceId: current.id,
            hasRepo: instance?.source?.repo != null,
          });
          const privateHost =
            bound.privateEndpoint !== undefined
              ? `${bound.privateEndpoint ?? current.name}.railway.internal`
              : yield* observePrivateHost(
                  environmentId,
                  current.id,
                  current.name,
                  catchingUp ? undefined : finalConfig,
                  { known: !catchingUp, projectId },
                );

          const attrs = toAttrs({
            service: current,
            privateHost,
            instance,
            domain,
            projectId,
            environmentId,
            port,
            codeHash,
            rpcToken,
            region: placement.region,
            replicas: placement.replicas,
            ...configDecoded.attrs,
            registryCredentialsDigest:
              clearRegistryCredentials ||
              (props.registryCredentials === undefined && !configDecoded.hasRegistryCredentials)
                ? undefined
                : credentialsPlan.digest,
            boundEnvKeys: Object.keys(bound.env),
          });
          yield* ownership.releasePreviousNames(owned, [
            previousName,
            output !== undefined && output.serviceId.length > 0 ? output.name : undefined,
          ]);
          return attrs;
        }),

        delete: Effect.fn(function* ({ fqn, output, force }) {
          const serviceId = output.serviceId;
          if (serviceId.length === 0) return;
          const owned = {
            kind: "service",
            environmentId: output.environmentId,
            name: output.name,
            id: serviceId,
            creator: { fqn },
          } as const;
          yield* ownership.beforeDelete(owned, {
            force,
            isGone: serviceInstanceGone(output.environmentId, serviceId),
          });
          yield* deleteServiceInEnvironment({
            serviceId,
            environmentId: output.environmentId,
            projectId: output.projectId,
            resourceType: "Service",
            resourceName: output.name,
          });
          yield* ownership.afterDelete(owned, { force });
        }),
      });
    }),
  );

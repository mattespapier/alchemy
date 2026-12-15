import { Query } from "@distilled.cloud/core/query";
import {
  Railway,
  type VariableCollectionUpsertInput,
  type VariableUpsertInput,
} from "@distilled.cloud/railway";
import { unwrapRedacted } from "alchemy/Util/data";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import { environmentPatchCommit } from "../GraphQL.ts";
import { createRailwayName } from "../Metadata.ts";
import type { MountSpec } from "../MountVolume.ts";
import { retryDeleteOnShortRateLimit, withEnvironmentConfigLock } from "../transient.ts";
import { attachVolumeToService } from "../Volume.ts";

/**
 * Add an existing service's instance to an environment through the environment
 * config. Railway does not fan an existing service out to other environments.
 */
export const addServiceInstance = (input: {
  environmentId: string;
  serviceId: string;
  source?: { image: string } | { repo: string };
}) =>
  withEnvironmentConfigLock(
    input.environmentId,
    environmentPatchCommit({
      environmentId: input.environmentId,
      commitMessage: "Add service instance",
      // `isCreated`, as Railway's CLI marks it: a source alone does not bring back an
      // instance deleted from this environment.
      patch: {
        services: {
          [input.serviceId]: {
            ...(input.source !== undefined ? { source: input.source } : {}),
            isCreated: true,
          },
        },
      },
      // The resource deploys the instance itself; a deploy here would race it.
      skipDeploys: true,
    }),
  );

export const resolveName = (id: string, name: string | undefined, existing?: string) =>
  Effect.gen(function* () {
    if (name !== undefined) return name;
    if (existing !== undefined) return existing;
    return yield* createRailwayName(id);
  });

// Docker Hub names one image several ways (`nginx`, `library/nginx:latest`,
// `docker.io/library/nginx`).
const canonicalImage = (image: string) => {
  const name = image.replace(/^(docker\.io|index\.docker\.io|registry-1\.docker\.io)\//, "");
  const repository = name.includes("/") ? name : `library/${name}`;
  const last = repository.slice(repository.lastIndexOf("/") + 1);
  return last.includes(":") || last.includes("@") ? repository : `${repository}:latest`;
};

export const sameImage = (observed: string | null | undefined, desired: string) =>
  observed != null && observed.length > 0 && canonicalImage(observed) === canonicalImage(desired);

export const deployReady = (status: string | undefined) =>
  status === "SUCCESS" || status === "SLEEPING";

export const deployFailed = (status: string | undefined) =>
  status === "FAILED" || status === "CRASHED" || status === "REMOVED" || status === "SKIPPED";

export const deployAwaitingApproval = (status: string | undefined) => status === "NEEDS_APPROVAL";

export const asVariableMap = (variables: unknown): Record<string, string> => {
  // distilled marks the variables map sensitive, so it arrives as Redacted.
  const value = Redacted.isRedacted(variables) ? Redacted.value(variables) : variables;
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return {};
  }
  const out: Record<string, string> = {};
  for (const [key, item] of Object.entries(value)) {
    if (typeof item === "string") {
      out[key] = item;
    }
  }
  return out;
};

const readVariables = Query.fn(
  (args: { projectId: string; environmentId: string; serviceId: string; unrendered: boolean }) =>
    Railway.variables(args),
);

export const listVariableMap = (projectId: string, environmentId: string, serviceId: string) =>
  readVariables({ projectId, environmentId, serviceId, unrendered: true }).pipe(
    Effect.map(asVariableMap),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed({} as Record<string, string>)),
  );

const variableUpsert = Query.fn((input: VariableUpsertInput) => Railway.variableUpsert({ input }));

const variableCollectionUpsert = Query.fn((input: VariableCollectionUpsertInput) =>
  Railway.variableCollectionUpsert({ input }),
);

const variableDelete = retryDeleteOnShortRateLimit(
  Query.fn((input: { projectId: string; environmentId: string; serviceId: string; name: string }) =>
    Railway.variableDelete({ input }),
  ),
);

export const syncEnv = Effect.fn(function* (input: {
  projectId: string;
  environmentId: string;
  serviceId: string;
  desired: Record<string, string | Redacted.Redacted<string>>;
  previous: Record<string, string>;
}) {
  const removed = Object.keys(input.previous).filter((name) => !(name in input.desired));
  if (Object.keys(input.desired).length === 0 && removed.length === 0) return false;
  const observed = yield* listVariableMap(input.projectId, input.environmentId, input.serviceId);
  let changed = false;
  for (const name of removed) {
    if (!(name in observed)) continue;
    yield* variableDelete({
      projectId: input.projectId,
      environmentId: input.environmentId,
      serviceId: input.serviceId,
      name,
    }).pipe(Effect.catchTag("RailwayNotFound", () => Effect.void));
    changed = true;
  }
  const changedEntries = Object.entries(input.desired).flatMap(([name, value]) =>
    observed[name] === unwrapRedacted(value) ? [] : ([[name, value]] as const),
  );
  if (changedEntries.length === 1) {
    const [[name, value]] = changedEntries;
    yield* variableUpsert({
      projectId: input.projectId,
      environmentId: input.environmentId,
      serviceId: input.serviceId,
      name,
      value: Redacted.isRedacted(value) ? value : Redacted.make(value),
      skipDeploys: true,
    });
    changed = true;
  } else if (changedEntries.length > 1) {
    yield* variableCollectionUpsert({
      projectId: input.projectId,
      environmentId: input.environmentId,
      serviceId: input.serviceId,
      replace: false,
      skipDeploys: true,
      variables: Redacted.make(
        Object.fromEntries(changedEntries.map(([name, value]) => [name, unwrapRedacted(value)])),
      ),
    });
    changed = true;
  }
  return changed;
});

const readMountTarget = Query.fn((environmentId: string, serviceId: string) => {
  const instance = Railway.serviceInstance({ environmentId, serviceId });
  return {
    latestDeploymentId: instance.latestDeployment.pipe(Query.map((deployment) => deployment.id)),
    source: instance.source.pipe(
      Query.map((source) => ({ image: source.image, repo: source.repo })),
    ),
  };
});

const mountTarget = (environmentId: string, serviceId: string) =>
  readMountTarget(environmentId, serviceId).pipe(
    Effect.map((row) => ({
      latestDeploymentId: row.latestDeploymentId ?? undefined,
      hasSource: row.source?.image != null || row.source?.repo != null,
    })),
    Effect.catchTag("RailwayNotFound", () =>
      Effect.succeed({ latestDeploymentId: undefined, hasSource: false }),
    ),
  );

/** Railway did not start the deployment an attach starts within the wait. */
export class MountDeploymentPending extends Data.TaggedError("Railway.MountDeploymentPending")<{
  serviceId: string;
  volumeId: string;
}> {
  override get message(): string {
    return `Railway did not start the deployment that attaches volume ${this.volumeId} to service ${this.serviceId} within 24 seconds. Deploy again.`;
  }
}

/**
 * Attach each mount to the service. When the service already has a source or a
 * prior deployment, Railway answers an attach with a deployment of its own a
 * few seconds later, which would replace an upload sent first, so wait up to
 * 24 seconds for that deployment. Fresh sourceless services have nothing for
 * Railway to deploy yet, so skip the wait and let the upcoming upload or source
 * attach deploy with the volume mounted directly.
 */
export const syncMounts = Effect.fn(function* (input: {
  environmentId: string;
  projectId: string;
  serviceId: string;
  mounts: MountSpec[];
  resourceType: "Railway.Service" | "Railway.Function";
  adopt: boolean;
}) {
  let attachedAny = false;
  for (const mount of input.mounts) {
    const before = yield* mountTarget(input.environmentId, input.serviceId);
    const attached = yield* attachVolumeToService({
      environmentId: input.environmentId,
      projectId: input.projectId,
      serviceId: input.serviceId,
      volumeId: mount.volumeId,
      mountPath: mount.path,
      resourceType: input.resourceType,
      adopt: input.adopt,
    });
    if (!attached) continue;
    attachedAny = true;
    if (before.latestDeploymentId === undefined && !before.hasSource) continue;
    const latest = yield* mountTarget(input.environmentId, input.serviceId).pipe(
      Effect.map((target) => target.latestDeploymentId),
      Effect.repeat({
        schedule: Schedule.spaced("3 seconds"),
        until: (latest) => latest !== undefined && latest !== before.latestDeploymentId,
        times: 8,
      }),
    );
    if (latest === undefined || latest === before.latestDeploymentId) {
      return yield* new MountDeploymentPending({
        serviceId: input.serviceId,
        volumeId: mount.volumeId,
      });
    }
  }
  return attachedAny;
});

export type TracingProp = boolean | { readonly autoInstrumentation?: boolean } | undefined;

export const tracingSwitches = (tracing: TracingProp) =>
  tracing === undefined
    ? undefined
    : {
        tracingEnabled: tracing !== false,
        autoInstrumentationEnabled:
          typeof tracing === "object" && tracing.autoInstrumentation === true,
      };

/**
 * Railway's OTLP receiver accepts traces only, so turn off metrics and logs
 * export.
 */
const tracingEnv = (tracing: TracingProp): Record<string, string> =>
  tracing === undefined || tracing === false
    ? {}
    : { OTEL_METRICS_EXPORTER: "none", OTEL_LOGS_EXPORTER: "none" };

/**
 * Desired and previous tracing env entries for `syncEnv`. When the new Alchemy
 * declaration omits `tracing` and the previous declaration either omitted it or
 * disabled it (`false`), returns empty maps so out-of-band
 * `OTEL_METRICS_EXPORTER` / `OTEL_LOGS_EXPORTER` settings are never overwritten
 * or removed.
 */
export const managedTracingEnv = (input: {
  readonly next: TracingProp;
  readonly previous: TracingProp;
  readonly observed: boolean | undefined;
}): {
  readonly desired: Record<string, string>;
  readonly previous: Record<string, string>;
} =>
  input.next === undefined && (input.previous === undefined || input.previous === false)
    ? { desired: {}, previous: {} }
    : {
        desired: tracingEnv(input.next ?? input.observed),
        previous: tracingEnv(input.previous ?? input.observed),
      };

import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import {
  decodeServiceConfigSlice,
  syncEnvironmentConfigSlice,
  type KnownEnvironmentConfig,
  type ServiceConfigTarget,
} from "./internal/environmentPatch.ts";

/**
 * Resource limits of each replica of a service: Railway's *Resource
 * Limits* setting (`deploy.limitOverride.containers`).
 */
export interface ServiceLimits {
  /** Maximum vCPU allocation per replica. Fractional values are supported. */
  readonly cpu?: number;
  /** Maximum memory allocation per replica, in bytes. */
  readonly memoryBytes?: number;
}

/**
 * Desired per-replica resource limits on `Railway.Service` or
 * `Railway.Function`, or `null` to clear both CPU and memory limits.
 */
export type ServiceLimitsInput = {
  /** Maximum vCPU allocation per replica, or `null` to clear the CPU limit. */
  readonly cpu?: number | null;
  /** Maximum memory allocation per replica in bytes, or `null` to clear the memory limit. */
  readonly memoryBytes?: number | null;
} | null;

/**
 * `limits` contained an invalid `cpu` or `memoryBytes` value.
 */
export class ServiceLimitsInvalid extends Data.TaggedError("Railway.ServiceLimitsInvalid")<{
  readonly reason: string;
}> {
  override get message() {
    return `Invalid Railway service resource limits: ${this.reason}`;
  }
}

/** Railway did not apply the requested resource limits before the settle window ended. */
export class ServiceLimitsNotApplied extends Data.TaggedError("Railway.ServiceLimitsNotApplied")<{
  readonly serviceId: string;
  readonly environmentId: string;
  readonly limits: ServiceLimitsInput;
  readonly observed: ServiceLimits | undefined;
}> {
  override get message() {
    return `Railway service ${this.serviceId} limits are ${JSON.stringify(this.observed ?? {})} after requesting ${JSON.stringify(this.limits)}`;
  }
}

/** The slice of one service's config that holds `deploy.limitOverride.containers`. */
const ServiceLimitsSlice = Schema.Struct({
  deploy: Schema.Struct({
    limitOverride: Schema.Struct({
      containers: Schema.Struct({
        cpu: Schema.Number.pipe(Schema.NullOr, Schema.optional),
        memoryBytes: Schema.Number.pipe(Schema.NullOr, Schema.optional),
      }).pipe(Schema.NullOr, Schema.optional),
    }).pipe(Schema.NullOr, Schema.optional),
  }).pipe(Schema.NullOr, Schema.optional),
});

const isPositiveLimit = (value: number | null | undefined): value is number =>
  typeof value === "number" && Number.isFinite(value) && value > 0;

const isPositiveBytes = (value: number | null | undefined): value is number =>
  typeof value === "number" && Number.isFinite(value) && value >= 1;

const extractLimits = (
  decoded: typeof ServiceLimitsSlice.Type | undefined,
): ServiceLimits | undefined => {
  const containers = decoded?.deploy?.limitOverride?.containers;
  if (containers == null) return undefined;
  const memoryBytes = isPositiveBytes(containers.memoryBytes)
    ? Math.round(containers.memoryBytes)
    : undefined;
  const limits: ServiceLimits = {
    ...(isPositiveLimit(containers.cpu) ? { cpu: containers.cpu } : {}),
    ...(memoryBytes !== undefined ? { memoryBytes } : {}),
  };
  return Object.keys(limits).length > 0 ? limits : undefined;
};

/**
 * `deploy.limitOverride.containers` for `serviceId` inside an environment
 * config, or `undefined` when neither limit has a positive allocation. Fails
 * with a `SchemaError` when the service's config slice does not match the
 * expected shape.
 */
export const serviceLimits = (config: unknown, serviceId: string) =>
  decodeServiceConfigSlice(config, serviceId, ServiceLimitsSlice).pipe(
    Effect.map((decoded): ServiceLimits | undefined => extractLimits(decoded)),
  );

/**
 * Validate `limits` before creating or modifying cloud resources.
 */
export const validateServiceLimits = (
  limits: ServiceLimitsInput | undefined,
): Effect.Effect<ServiceLimitsInput | undefined, ServiceLimitsInvalid> => {
  if (limits === undefined || limits === null) {
    return Effect.succeed(limits);
  }
  const { cpu, memoryBytes } = limits;
  if (cpu !== undefined && cpu !== null && (!Number.isFinite(cpu) || cpu <= 0)) {
    return Effect.fail(
      new ServiceLimitsInvalid({
        reason: `cpu must be a positive number, got ${cpu}`,
      }),
    );
  }
  if (
    memoryBytes !== undefined &&
    memoryBytes !== null &&
    (!Number.isFinite(memoryBytes) || !Number.isInteger(memoryBytes) || memoryBytes < 1)
  ) {
    return Effect.fail(
      new ServiceLimitsInvalid({
        reason: `memoryBytes must be a positive integer, got ${memoryBytes}`,
      }),
    );
  }
  return Effect.succeed(limits);
};

/** Patch payload written to `deploy.limitOverride` in Railway environment config. */
export interface LimitsOverridePatch {
  /** Per-container CPU and memory byte overrides, or `null` to clear all container limits. */
  readonly containers: {
    /** Container vCPU limit, or `null` to clear. */
    readonly cpu?: number | null;
    /** Container memory limit in bytes, or `null` to clear. */
    readonly memoryBytes?: number | null;
  } | null;
}

/**
 * `limitOverride` patch for the fields of `desired` that differ from `observed`,
 * or `undefined` when they all match.
 *
 * Railway ignores `{ limitOverride: null }` and `{ limitOverride: {} }`, so
 * clearing all limits writes `{ containers: null }`, and clearing one field
 * writes `{ containers: { cpu: null } }` or `{ containers: { memoryBytes: null } }`.
 */
export const limitsPatch = (
  desired: ServiceLimitsInput,
  observed: ServiceLimits | undefined,
): LimitsOverridePatch | undefined => {
  const observedCpu = isPositiveLimit(observed?.cpu) ? observed.cpu : undefined;
  const observedMemoryBytes = isPositiveBytes(observed?.memoryBytes)
    ? Math.round(observed.memoryBytes)
    : undefined;
  if (desired === null) {
    return observedCpu !== undefined || observedMemoryBytes !== undefined
      ? { containers: null }
      : undefined;
  }
  const cpuPatch =
    desired.cpu === undefined
      ? undefined
      : desired.cpu === null
        ? observedCpu !== undefined
          ? { cpu: null }
          : undefined
        : observedCpu !== desired.cpu
          ? { cpu: desired.cpu }
          : undefined;
  const desiredMemoryBytes =
    typeof desired.memoryBytes === "number" ? Math.round(desired.memoryBytes) : undefined;
  const memoryPatch =
    desired.memoryBytes === undefined
      ? undefined
      : desired.memoryBytes === null
        ? observedMemoryBytes !== undefined
          ? { memoryBytes: null }
          : undefined
        : observedMemoryBytes !== desiredMemoryBytes
          ? { memoryBytes: desiredMemoryBytes }
          : undefined;

  const containers = {
    ...cpuPatch,
    ...memoryPatch,
  };
  return Object.keys(containers).length > 0 ? { containers } : undefined;
};

/**
 * Converge `deploy.limitOverride.containers` on `limits`. Commits with
 * `skipDeploys: true` so the reconcile owns a single tracked deployment, and
 * waits up to 45 seconds for the environment config to report the change.
 */
export const syncServiceLimits = Effect.fn(function* (
  input: ServiceConfigTarget & {
    readonly limits: ServiceLimitsInput | undefined;
    readonly knownConfig?: KnownEnvironmentConfig;
  },
) {
  const desired = yield* validateServiceLimits(input.limits);
  if (desired === undefined) {
    return { changed: false, knownConfig: input.knownConfig };
  }
  return yield* syncEnvironmentConfigSlice({
    target: input,
    knownConfig: input.knownConfig,
    decode: serviceLimits,
    onNotFound: () => undefined as ServiceLimits | undefined,
    buildPatch: (observed) => {
      const patch = limitsPatch(desired, observed);
      if (patch === undefined) return undefined;
      return {
        commitMessage:
          desired === null
            ? "Clear Railway service resource limits"
            : "Set Railway service resource limits",
        patch: { services: { [input.serviceId]: { deploy: { limitOverride: patch } } } },
        skipDeploys: true,
      };
    },
    onTimeout: (observed) =>
      new ServiceLimitsNotApplied({
        serviceId: input.serviceId,
        environmentId: input.environmentId,
        limits: desired,
        observed,
      }),
  });
});

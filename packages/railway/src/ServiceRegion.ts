import { Query } from "@distilled.cloud/core/query";
import { type EnvironmentConfig, Railway } from "@distilled.cloud/railway";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { environmentPatchCommit } from "./GraphQL.ts";
import {
  CONFIG_SLICE_SETTLE_SCHEDULE,
  decodeServiceConfigSlice,
  EnvironmentServicesEnvelope,
  readEnvironmentConfigSlice,
  waitForEnvironmentConfigSlice,
  type KnownEnvironmentConfig,
  type ServiceConfigTarget,
} from "./internal/environmentPatch.ts";
import { withEnvironmentConfigLock } from "./transient.ts";

/**
 * `deploy.multiRegionConfig` on one service. `null` removes a region.
 * Railway ignores `ServiceInstance.region`; this map is the placement.
 */
export type RegionPlacement = Record<string, { readonly numReplicas?: number | null } | null>;

/** Decoded environment config paired with one service's region placement. */
interface PlacedConfig {
  /** Raw decoded environment config, or `undefined` when unavailable. */
  readonly config: EnvironmentConfig | undefined;
  /** Decoded `deploy.multiRegionConfig` placement map for the service. */
  readonly placement: RegionPlacement;
}

/** Railway did not apply the requested `region` before the settle window ended. */
export class ServiceRegionNotApplied extends Data.TaggedError("Railway.ServiceRegionNotApplied")<{
  serviceId: string;
  environmentId: string;
  region: string;
  observed: string | undefined;
}> {
  override get message() {
    const where = this.observed ?? "no region";
    return `Railway service ${this.serviceId} is in ${where} after requesting ${this.region}`;
  }
}

/** `replicas` that is not a whole number of at least 1. */
export class ServiceReplicasInvalid extends Data.TaggedError("Railway.ServiceReplicasInvalid")<{
  resourceName: string;
  replicas: number;
}> {
  override get message() {
    return `Railway service "${this.resourceName}" asks for ${this.replicas} replicas; replicas is a whole number of at least 1.`;
  }
}

/**
 * `replicas` was set without `region` and the service has no single region
 * to run them in: replicas span several regions, or none is known yet.
 */
export class ServiceReplicasNeedRegion extends Data.TaggedError(
  "Railway.ServiceReplicasNeedRegion",
)<{
  serviceId: string;
  regions: readonly string[];
}> {
  override get message() {
    if (this.regions.length > 0) {
      return `Railway service ${this.serviceId} runs in ${this.regions.join(", ")}; set region to say where its replicas run`;
    }
    return `Railway service ${this.serviceId} has no region reported by Railway; set region to say where its replicas run`;
  }
}

/** Railway did not apply the requested `replicas` count before the settle window ended. */
export class ServiceReplicasNotApplied extends Data.TaggedError(
  "Railway.ServiceReplicasNotApplied",
)<{
  serviceId: string;
  environmentId: string;
  replicas: number;
  observed: number | undefined;
}> {
  override get message() {
    const where = this.observed ?? "no";
    return `Railway service ${this.serviceId} has ${where} replicas after requesting ${this.replicas}`;
  }
}

/** A replica count Railway will place: a whole number of at least 1. */
const Replicas = Schema.Int.check(Schema.isGreaterThanOrEqualTo(1));

/** Fail with {@link ServiceReplicasInvalid} when `replicas` is not a positive integer. */
export const assertReplicaCount = (input: {
  name: string;
  replicas: number | undefined;
}): Effect.Effect<void, ServiceReplicasInvalid> =>
  input.replicas === undefined || Schema.is(Replicas)(input.replicas)
    ? Effect.void
    : Effect.fail(
        new ServiceReplicasInvalid({ resourceName: input.name, replicas: input.replicas }),
      );

/** Replicas Railway is actually placing. Empty objects and nulls are absent. */
export const activeReplicaRegions = (
  placement: RegionPlacement,
): Array<{ region: string; replicas: number }> => {
  const active: Array<{ region: string; replicas: number }> = [];
  for (const [region, value] of Object.entries(placement)) {
    const replicas = value?.numReplicas;
    if (typeof replicas === "number" && replicas >= 1) {
      active.push({ region, replicas });
    }
  }
  return active;
};

/**
 * The service's region when exactly one region has replicas. Several
 * regions means there is no single region. An empty map falls back to
 * the legacy `ServiceInstance.region` field.
 */
export const observedRegion = (
  placement: RegionPlacement,
  legacy: string | null | undefined,
): string | undefined => {
  const active = activeReplicaRegions(placement);
  const only = active[0];
  if (active.length === 1 && only !== undefined) return only.region;
  if (active.length > 1) return undefined;
  return legacy != null && legacy.length > 0 ? legacy : undefined;
};

/** Replicas Railway is placing across every region. `None` when none. */
export const observedReplicas = (placement: RegionPlacement): Option.Option<number> => {
  const active = activeReplicaRegions(placement);
  return active.length === 0
    ? Option.none()
    : Option.some(active.reduce((sum, row) => sum + row.replicas, 0));
};

/**
 * Patch that leaves `desired` as the only region with replicas, running
 * `replicas` of them when set. `undefined` when that is already true.
 * Without `replicas`, an existing count on `desired` is kept; otherwise the
 * current replicas move with the service.
 */
export const regionPlacementPatch = (
  desired: string,
  placement: RegionPlacement,
  fallbackReplicas?: number,
  replicas?: number,
): Record<string, { numReplicas: number } | null> | undefined => {
  const active = activeReplicaRegions(placement);
  const only = active[0];
  if (
    active.length === 1 &&
    only !== undefined &&
    only.region === desired &&
    (replicas === undefined || only.replicas === replicas)
  ) {
    return undefined;
  }

  const current = active.find((row) => row.region === desired)?.replicas;
  const moved = active.reduce((sum, row) => sum + row.replicas, 0);
  const fallback =
    typeof fallbackReplicas === "number" && fallbackReplicas >= 1 ? fallbackReplicas : 1;
  const numReplicas = replicas ?? current ?? (moved > 0 ? moved : fallback);
  const patch: Record<string, { numReplicas: number } | null> = {
    [desired]: { numReplicas },
  };
  for (const region of Object.keys(placement)) {
    if (region !== desired) patch[region] = null;
  }
  return patch;
};

/**
 * The region and replica count a placement shows: `observedRegion`, and the
 * replicas summed over regions, else `fallbackReplicas`.
 */
export const summarizePlacement = (
  placement: RegionPlacement,
  legacy: string | null | undefined,
  fallbackReplicas: number | null | undefined,
) => ({
  region: observedRegion(placement, legacy),
  replicas: Option.getOrElse(observedReplicas(placement), () => fallbackReplicas ?? undefined),
});

/** The slice of one service's config that holds `deploy.multiRegionConfig`. */
const ServicePlacementSlice = Schema.Struct({
  deploy: Schema.Struct({
    multiRegionConfig: Schema.Record(
      Schema.String,
      Schema.Struct({
        numReplicas: Schema.Number.pipe(Schema.NullOr, Schema.optional),
      }).pipe(Schema.NullOr),
    ).pipe(Schema.NullOr, Schema.optional),
  }).pipe(Schema.NullOr, Schema.optional),
});

const decodeServicesEnvelopeOption = Schema.decodeUnknownOption(EnvironmentServicesEnvelope);
const decodeServicePlacementOption = Schema.decodeUnknownOption(ServicePlacementSlice);

const decodePlacementConfig = (config: unknown, serviceId: string) =>
  decodeServiceConfigSlice(config, serviceId, ServicePlacementSlice).pipe(
    Effect.map((decoded): RegionPlacement => decoded?.deploy?.multiRegionConfig ?? {}),
  );

/**
 * `deploy.multiRegionConfig` for `serviceId` inside an environment config.
 * Empty when Railway has none or the config does not carry a placement map.
 */
export const serviceRegionPlacement = (config: unknown, serviceId: string): RegionPlacement => {
  const entry = Option.getOrElse(decodeServicesEnvelopeOption(config), () => undefined)?.services?.[
    serviceId
  ];
  if (entry == null) return {};
  return (
    Option.getOrElse(decodeServicePlacementOption(entry), () => undefined)?.deploy
      ?.multiRegionConfig ?? {}
  );
};

/** Decision for how `syncServicePlacement` handles a placement request. */
export type PlacementTarget = Data.TaggedEnum<{
  /** Write the placement to this region. */
  Region: { readonly region: string };
  /** No single region to scale: replicas span `regions`, or there are none. */
  Unknown: { readonly regions: ReadonlyArray<string> };
}>;

/** Constructors and matcher for {@link PlacementTarget}. */
export const PlacementTarget = Data.taggedEnum<PlacementTarget>();

/**
 * Region a placement write goes to: `region` when set, else the single
 * region the service is in. Replicas spread over several regions (or absent)
 * are `Unknown`.
 */
export const placementTarget = (input: {
  region: string | undefined;
  placement: RegionPlacement;
  legacy?: string | null;
}): PlacementTarget => {
  const region = input.region ?? observedRegion(input.placement, input.legacy);
  if (region !== undefined) return PlacementTarget.Region({ region });
  const regions = activeReplicaRegions(input.placement).map((row) => row.region);
  return PlacementTarget.Unknown({ regions });
};

const emptyPlacement = (): RegionPlacement => ({});

const readPlacementSlice = (input: ServiceConfigTarget) =>
  readEnvironmentConfigSlice(input, decodePlacementConfig, emptyPlacement);

/** The environment config and the service's placement in it; no config when it is gone. */
const readPlacedConfig = (input: ServiceConfigTarget) =>
  readPlacementSlice(input).pipe(
    Effect.map(({ observed, config }): PlacedConfig => ({ config, placement: observed })),
  );

/**
 * Replicas the environment config places for a service, summed over regions.
 * Falls back to `ServiceInstance.numReplicas`.
 */
export const readServiceReplicas = Effect.fn(function* (
  input: ServiceConfigTarget & {
    fallback?: number | null;
    config?: EnvironmentConfig | undefined;
  },
) {
  if (
    input.config === undefined &&
    (input.environmentId.length === 0 || input.serviceId.length === 0)
  ) {
    return { replicas: input.fallback ?? 1, regions: [] };
  }
  const placement =
    input.config !== undefined
      ? yield* decodePlacementConfig(input.config, input.serviceId)
      : (yield* readPlacedConfig(input)).placement;
  const active = activeReplicaRegions(placement);
  const placed = active.reduce((sum, row) => sum + row.replicas, 0);
  return {
    replicas: placed > 0 ? placed : (input.fallback ?? 1),
    regions: active.map((row) => row.region),
  };
});

/** Region, replica count, and environment config reported without writing. */
export const readServicePlacement = Effect.fn(function* (
  input: ServiceConfigTarget & {
    legacy?: string | null;
    fallbackReplicas?: number | null;
    config?: EnvironmentConfig | undefined;
  },
) {
  const placed: PlacedConfig =
    input.environmentId.length === 0 || input.serviceId.length === 0
      ? { config: undefined, placement: {} }
      : input.config !== undefined
        ? {
            config: input.config,
            placement: yield* decodePlacementConfig(input.config, input.serviceId),
          }
        : yield* readPlacedConfig(input);
  return {
    ...summarizePlacement(placed.placement, input.legacy, input.fallbackReplicas),
    config: placed.config,
  };
});

/** Region reported by the environment config, without writing. */
export const readServiceRegion = (input: ServiceConfigTarget & { legacy?: string | null }) =>
  readServicePlacement(input).pipe(Effect.map((placed) => placed.region));

const MAX_PLACEMENT_RECOMMITS = 2;

const parseCommitPatchId = (workflowId: string): string | undefined => {
  const parts = workflowId.split("/");
  return parts.length === 3 && parts[0] === "commitChanges" && parts[2].length > 0
    ? parts[2]
    : undefined;
};

const readRecentPatches = Query.fn((environmentId: string) =>
  Railway.environmentPatches({ environmentId, first: 10 }).pipe(
    Query.map((patch) => ({ id: patch.id, status: patch.status })),
  ),
);

const isCommittedPatchFinished = (environmentId: string, patchId: string | undefined) =>
  readRecentPatches(environmentId).pipe(
    Effect.map((patches) => {
      if (patches.some((patch) => patch.status === "APPLYING")) return false;
      if (patchId !== undefined) {
        const match = patches.find((patch) => patch.id === patchId);
        if (match !== undefined) {
          return match.status === "COMMITTED" || match.status === "FAILED";
        }
        return patches.length >= 10;
      }
      return patches.length > 0;
    }),
  );

// Returns the config it observed, so the caller needs no second read.
const waitUntilPlaced = Effect.fn(function* (
  input: ServiceConfigTarget & {
    region: string;
    replicas: number | undefined;
    legacy?: string | null;
    fallbackReplicas?: number | null;
    patchId: string | undefined;
    canRecommit: boolean;
  },
) {
  const livePlacement = (placement: RegionPlacement) => ({
    region: observedRegion(placement, undefined),
    placedReplicas: observedReplicas(placement),
  });
  const inRegion = (observed: ReturnType<typeof livePlacement>) => observed.region === input.region;
  const isPlaced = (observed: ReturnType<typeof livePlacement>) =>
    inRegion(observed) &&
    (input.replicas === undefined || Option.contains(observed.placedReplicas, input.replicas));
  let polls = 0;
  let checkPatches = input.canRecommit;
  const pollPlacement = Effect.gen(function* () {
    const poll = polls;
    polls += 1;
    const { observed: placement, config } = yield* readPlacementSlice(input);
    let kind: "placed" | "overwritten" | "pending" = "pending";
    if (isPlaced(livePlacement(placement))) {
      kind = "placed";
    } else if (
      // Railway's async create/update config write can overwrite multiRegionConfig after our patch commits.
      checkPatches &&
      poll >= 1 &&
      (yield* isCommittedPatchFinished(input.environmentId, input.patchId).pipe(
        Effect.catchTag("RailwayForbidden", () => {
          checkPatches = false;
          return Effect.succeed(false);
        }),
      ))
    ) {
      kind = "overwritten";
    }
    return { observed: { kind, placement }, config };
  });
  const settled = yield* waitForEnvironmentConfigSlice({
    read: pollPlacement,
    isSettled: (state) => state.kind !== "pending",
    onTimeout: (state) => {
      const observed = livePlacement(state.placement);
      return !inRegion(observed) || input.replicas === undefined
        ? new ServiceRegionNotApplied({
            serviceId: input.serviceId,
            environmentId: input.environmentId,
            region: input.region,
            observed: observed.region,
          })
        : new ServiceReplicasNotApplied({
            serviceId: input.serviceId,
            environmentId: input.environmentId,
            replicas: input.replicas,
            observed: Option.getOrUndefined(observed.placedReplicas),
          });
    },
  });
  return settled.observed.kind === "overwritten"
    ? undefined
    : {
        ...summarizePlacement(settled.observed.placement, input.legacy, input.fallbackReplicas),
        config: settled.config,
      };
});

/**
 * Make `region` the only replica placement, with `replicas` replicas when set.
 * Placement goes through `environmentPatchCommit`
 * (`services[id].deploy.multiRegionConfig`), the same patch Railway's CLI
 * applies for `railway scale`. `serviceInstanceUpdate.region` answers `true`
 * and changes nothing.
 */
export const syncServicePlacement = Effect.fn(function* (
  input: ServiceConfigTarget & {
    region: string | undefined;
    replicas?: number | undefined;
    legacy?: string | null;
    fallbackReplicas?: number | null;
    knownConfig?: KnownEnvironmentConfig;
  },
) {
  yield* assertReplicaCount({ name: input.serviceId, replicas: input.replicas });
  const summarize = (placed: PlacedConfig) => ({
    ...summarizePlacement(placed.placement, input.legacy, input.fallbackReplicas),
    config: placed.config,
  });
  const known =
    input.knownConfig !== undefined && input.knownConfig.config !== undefined
      ? input.knownConfig.config
      : undefined;
  if (input.region === undefined && input.replicas === undefined) {
    return { ...(yield* readServicePlacement({ ...input, config: known })), patched: false };
  }
  const replicas = input.replicas;
  const needsRegionSettle = (placement: RegionPlacement) =>
    input.region === undefined &&
    observedRegion(placement, input.legacy) === undefined &&
    activeReplicaRegions(placement).length === 0;
  const initial: PlacedConfig | undefined =
    known !== undefined
      ? {
          config: known,
          placement: yield* decodePlacementConfig(known, input.serviceId),
        }
      : input.region === undefined
        ? yield* readPlacedConfig(input)
        : undefined;
  let settleBeforeLock = false;
  if (initial !== undefined) {
    settleBeforeLock = needsRegionSettle(initial.placement);
    if (!settleBeforeLock) {
      const target = placementTarget({
        region: input.region,
        placement: initial.placement,
        legacy: input.legacy,
      });
      if (
        target._tag === "Region" &&
        regionPlacementPatch(
          target.region,
          initial.placement,
          input.fallbackReplicas ?? undefined,
          replicas,
        ) === undefined
      ) {
        return { ...summarize(initial), patched: false };
      }
    }
  }
  // Wait for Railway to stamp a default region outside the environment config lock so
  // concurrent patches in the same environment are not blocked during a read-only poll.
  if (settleBeforeLock) {
    yield* Effect.sleep("3 seconds");
    yield* readPlacedConfig(input).pipe(
      Effect.repeat({
        until: (next) => !needsRegionSettle(next.placement),
        schedule: CONFIG_SLICE_SETTLE_SCHEDULE,
        times: 4,
      }),
    );
  }
  const commitPlacement = (legacy: string | null | undefined) =>
    withEnvironmentConfigLock(
      input.environmentId,
      Effect.gen(function* () {
        const placed = yield* readPlacedConfig(input);
        const target = placementTarget({
          region: input.region,
          placement: placed.placement,
          legacy,
        });
        return yield* PlacementTarget.$match(target, {
          Unknown: ({ regions }) =>
            Effect.fail(
              new ServiceReplicasNeedRegion({
                serviceId: input.serviceId,
                regions,
              }),
            ),
          Region: ({ region }) => {
            const patch = regionPlacementPatch(
              region,
              placed.placement,
              input.fallbackReplicas ?? undefined,
              replicas,
            );
            if (patch === undefined) {
              return Effect.succeed({ changed: false as const, observed: summarize(placed) });
            }
            return environmentPatchCommit({
              environmentId: input.environmentId,
              commitMessage:
                replicas === undefined
                  ? `Pin Railway service region to ${region}`
                  : input.region === undefined
                    ? `Scale Railway service to ${replicas} replicas`
                    : `Place ${replicas} Railway service replicas in ${region}`,
              patch: {
                services: {
                  [input.serviceId]: {
                    deploy: { multiRegionConfig: patch },
                  },
                },
              },
            }).pipe(
              Effect.map((workflowId) => ({
                changed: true as const,
                region,
                patchId: parseCommitPatchId(workflowId),
              })),
            );
          },
        });
      }),
    );

  let patched = false;
  let fallbackRegion = input.legacy;
  for (let attempt = 0; ; attempt += 1) {
    const outcome = yield* commitPlacement(fallbackRegion);
    if (!outcome.changed) return { ...outcome.observed, patched };
    patched = true;
    fallbackRegion = outcome.region;
    const settled = yield* waitUntilPlaced({
      ...input,
      region: outcome.region,
      replicas,
      patchId: outcome.patchId,
      canRecommit: attempt < MAX_PLACEMENT_RECOMMITS,
    });
    if (settled !== undefined) {
      return { ...settled, patched: true };
    }
  }
});

/** Make `region` the service's only replica placement and return the resulting region. */
export const syncServiceRegion = (input: {
  environmentId: string;
  projectId: string;
  serviceId: string;
  region: string | undefined;
  legacy?: string | null;
  fallbackReplicas?: number | null;
}) => syncServicePlacement(input).pipe(Effect.map((placed) => placed.region));

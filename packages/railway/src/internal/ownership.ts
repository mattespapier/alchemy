import { Query } from "@distilled.cloud/core/query";
import { Railway } from "@distilled.cloud/railway";
import { OwnedBySomeoneElse } from "alchemy/AdoptPolicy";
import { Stack } from "alchemy/Stack";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import { readConfigEtag, serviceInstanceDeletedAt, wholeConnection } from "../GraphQL.ts";
import { matchesAlchemyEnvironmentName } from "../Metadata.ts";
import {
  OwnershipClaimFailed,
  OwnershipConflict,
  type OwnershipPartials,
  ResourceNotClaimed,
  stagePartialName,
} from "../Ownership.ts";
import { isOutcomeUnknown, retryOnStaleBase, withEnvironmentConfigLock } from "../transient.ts";
import {
  queryIacPartials,
  queryProjectClaimEnvironments,
  RailwayClientState,
  type RawClaimEnvironment,
} from "./clientState.ts";
import {
  ALCHEMY_PARTIAL_PREFIX,
  type BoundClaim,
  idAddress,
  idAddresses,
  resourceFlags,
  serviceAddresses,
  shortHash,
  WHOLE_PROJECT,
} from "./ownershipTypes.ts";

export const ownPartial = Effect.gen(function* () {
  const stack = yield* Stack;
  return stagePartialName(stack.name, stack.stage);
});

/**
 * The first of `addresses` owned by another partial, along with all addresses
 * in `addresses` held by that same partial, skipping `ours` and any `adoptFrom`
 * partial (never whole-project `*`). Unclaimed addresses never conflict.
 */
export const foreignOwner = (
  owners: OwnershipPartials,
  addresses: ReadonlyArray<string>,
  ours?: string,
  adoptFrom?: string,
) => {
  const address = addresses.find((candidate) => {
    if (!Object.hasOwn(owners, candidate) || owners[candidate] === ours) return false;
    const owner = owners[candidate]!;
    return adoptFrom === undefined || owner !== adoptFrom || owner === WHOLE_PROJECT;
  });
  if (address === undefined) return undefined;
  const ownerPartial = owners[address]!;
  const held = [
    ...new Set(
      addresses.filter(
        (candidate) => Object.hasOwn(owners, candidate) && owners[candidate] === ownerPartial,
      ),
    ),
  ];
  return { address, addresses: held, ownerPartial };
};

/**
 * A deleted environment still lists its claims, but Railway refuses to release
 * them ("Environment not found"), so they count as gone. Pass `fresh: true` on
 * write retries so stale-base retries bypass `readIacPartials` singleflight.
 */
const observeOwnership = Effect.fnUntraced(function* (
  environmentId: string,
  options?: { readonly fresh?: boolean },
) {
  const state = yield* Effect.serviceOption(RailwayClientState);
  const environment = yield* (
    options?.fresh !== true && Option.isSome(state)
      ? state.value.readIacPartials(environmentId)
      : queryIacPartials(environmentId)
  ).pipe(Effect.catchTag("RailwayNotFound", () => Effect.undefined));
  if (environment === undefined || environment.deletedAt != null) return undefined;
  return { owners: environment.iacPartials ?? {}, configEtag: environment.configEtag };
});

export const observeOwners = (environmentId: string) =>
  observeOwnership(environmentId).pipe(Effect.map((observed) => observed?.owners));

const PENDING_CREATE_PREFIX = "service.alchemy-pending-";
const PENDING_GROUP_PREFIX = "service.alchemy-pending-group-";
const PENDING_ADDRESS_RE = /^service\.alchemy-pending-(group-)?[0-9a-f]{8}-([0-9a-f]{8})$/;

const pendingKey = (address: string): string | undefined => {
  const match = PENDING_ADDRESS_RE.exec(address);
  return match === null ? undefined : `${match[1] ?? ""}${match[2]!}`;
};

/**
 * A placeholder address the stage claims while one resource creates service
 * `name`. Railway records addresses with no resource, so it marks which
 * resource the claim was made for, with a target-name suffix so `alchemy nuke`
 * can release it regardless of the deploying resource's `fqn`.
 */
export const pendingCreateAddress = (fqn: string, name: string) =>
  `${PENDING_CREATE_PREFIX}${shortHash(fqn)}-${shortHash(name)}`;

/**
 * Marks a database template group as resource `fqn`'s, with a target-group
 * suffix so `alchemy nuke` can release it regardless of the deploying
 * resource's `fqn`.
 */
export const pendingGroupAddress = (fqn: string, groupId: string) =>
  `${PENDING_GROUP_PREFIX}${shortHash(fqn)}-${shortHash(groupId)}`;

/**
 * Selects the addresses in `owners` that {@link releaseIacOwnership} should
 * release. Without `force`, only exact addresses owned by `ours` qualify. With
 * `force`, any `alchemy-*` stage's claim on an exact address or on a pending
 * service or cluster-group mark with a matching target-key suffix qualifies,
 * while non-Alchemy partials are never touched.
 */
export const selectReleasableAddresses = (
  owners: OwnershipPartials,
  addresses: ReadonlyArray<string>,
  options: { readonly ours: string; readonly force?: boolean | undefined },
): ReadonlyArray<string> => {
  const releasable = (owner: string | undefined) =>
    options.force === true
      ? owner?.startsWith(ALCHEMY_PARTIAL_PREFIX) === true
      : owner === options.ours;
  const held = new Set<string>();
  const pendingKeys = new Set<string>();
  for (const address of addresses) {
    if (releasable(Object.hasOwn(owners, address) ? owners[address] : undefined)) {
      held.add(address);
    }
    if (options.force === true) {
      const key = pendingKey(address);
      if (key !== undefined) pendingKeys.add(key);
    }
  }
  if (options.force === true && pendingKeys.size > 0) {
    for (const [address, owner] of Object.entries(owners)) {
      if (!releasable(owner)) continue;
      const key = pendingKey(address);
      if (key !== undefined && pendingKeys.has(key)) {
        held.add(address);
      }
    }
  }
  return [...held];
};

/** All pending-group mark addresses in `owners` whose target-group suffix matches `groupId`. */
export const matchingPendingGroupMarks = (
  owners: OwnershipPartials,
  groupId: string,
): ReadonlyArray<string> => {
  const target = `group-${shortHash(groupId)}`;
  return Object.keys(owners).filter((address) => pendingKey(address) === target);
};

/** How a delete judges the claims on what it deletes. */
interface ClaimCheck {
  /**
   * The delete's `force`. Only `alchemy nuke` sets it, and it builds providers
   * under a placeholder stage, so any Alchemy stage's claim counts as this
   * stage's. Another partial's claim still refuses the delete.
   */
  readonly force?: boolean | undefined;
  /**
   * With `force`, also refuse when no Alchemy partial claims any of the
   * addresses. Turn it off for addresses the resource only touches, such as a
   * group's members.
   *
   * @default true
   */
  readonly requireClaim?: boolean | undefined;
  /**
   * Addresses where at least one `alchemy-*` claim must exist when `force` and
   * `requireClaim` are true. Defaults to `addresses` when omitted.
   */
  readonly requiredAddresses?: ReadonlyArray<string> | undefined;
  /** Partial being adopted via `--adopt`, allowed when not whole-project `*`. */
  readonly adoptFrom?: string | undefined;
  readonly resourceType?: string | undefined;
  readonly owners?: OwnershipPartials | undefined;
}

/**
 * Pure verdict for forced deletion (`alchemy nuke`): checks that no non-Alchemy
 * partial owns any of `addresses`, and when `requireClaim` is set, that at
 * least one `alchemy-*` partial owns an address in `requiredAddresses`.
 */
export const checkAlchemyClaimed = (
  owners: OwnershipPartials,
  addresses: ReadonlyArray<string>,
  requireClaim: boolean,
  requiredAddresses: ReadonlyArray<string> = addresses,
): { readonly address: string; readonly ownerPartial: string | undefined } | undefined => {
  const foreign = addresses.find(
    (address) =>
      Object.hasOwn(owners, address) && !owners[address]!.startsWith(ALCHEMY_PARTIAL_PREFIX),
  );
  if (foreign !== undefined) {
    return { address: foreign, ownerPartial: owners[foreign]! };
  }
  if (requireClaim) {
    const required = requiredAddresses.length > 0 ? requiredAddresses : addresses;
    const hasAlchemyClaim = required.some(
      (address) =>
        Object.hasOwn(owners, address) && owners[address]!.startsWith(ALCHEMY_PARTIAL_PREFIX),
    );
    if (!hasAlchemyClaim) {
      return { address: required[0] ?? addresses[0]!, ownerPartial: undefined };
    }
  }
  return undefined;
};

const assertAlchemyClaimed = Effect.fn(function* (
  environmentId: string,
  addresses: ReadonlyArray<string>,
  requireClaim: boolean,
  options?: {
    readonly resourceType?: string | undefined;
    readonly requiredAddresses?: ReadonlyArray<string> | undefined;
    readonly owners?: OwnershipPartials | undefined;
  },
) {
  if (environmentId.length === 0 || addresses.length === 0) return;
  const owners = options?.owners ?? (yield* observeOwners(environmentId));
  if (owners === undefined) return;
  const failure = checkAlchemyClaimed(owners, addresses, requireClaim, options?.requiredAddresses);
  if (failure !== undefined) {
    return yield* new ResourceNotClaimed({
      environmentId,
      address: failure.address,
      ownerPartial: failure.ownerPartial,
      ...(options?.resourceType !== undefined ? { resourceType: options.resourceType } : {}),
    });
  }
});

/** Fail before writing to a resource another partial owns. */
export const assertNotForeignOwned = Effect.fn(function* (
  environmentId: string,
  addresses: ReadonlyArray<string>,
  check: ClaimCheck = {},
) {
  if (environmentId.length === 0 || addresses.length === 0) return;
  if (check.force === true) {
    return yield* assertAlchemyClaimed(environmentId, addresses, check.requireClaim ?? true, {
      resourceType: check.resourceType,
      requiredAddresses: check.requiredAddresses,
      owners: check.owners,
    });
  }
  const owners = check.owners ?? (yield* observeOwners(environmentId));
  if (owners === undefined) return;
  const currentPartial = yield* ownPartial;
  const owned = foreignOwner(owners, addresses, currentPartial, check.adoptFrom);
  if (owned !== undefined) {
    return yield* new OwnershipConflict({
      environmentId,
      ...owned,
      currentPartial,
      ...(check.resourceType !== undefined ? { resourceType: check.resourceType } : {}),
    });
  }
});

const readServiceName = Query.fn((id: string) => {
  const service = Railway.service({ id });
  return { name: service.name, deletedAt: service.deletedAt };
});

/**
 * Fail with `OwnedBySomeoneElse` before writing onto a service another partial
 * owns, since its next apply reverts what its file does not declare. Adopt opts
 * out, except under `force`.
 */
const assertAttachedNotForeignOwned = Effect.fn(function* (input: {
  environmentId: string;
  addresses: ReadonlyArray<string>;
  requiredAddresses?: ReadonlyArray<string> | undefined;
  physicalName: string;
  resourceType: string;
  adopt: boolean;
  force?: boolean | undefined;
  requireClaim?: boolean | undefined;
  owners?: OwnershipPartials | undefined;
}) {
  if (input.force !== true && input.adopt) return;
  yield* assertNotForeignOwned(input.environmentId, input.addresses, {
    force: input.force,
    requireClaim: input.requireClaim,
    requiredAddresses: input.requiredAddresses,
    resourceType: input.resourceType,
    owners: input.owners,
  }).pipe(
    Effect.catchTag("Railway.OwnershipConflict", (conflict) =>
      Effect.fail(
        new OwnedBySomeoneElse({
          message: conflict.message,
          resourceType: input.resourceType,
          physicalName: input.physicalName,
        }),
      ),
    ),
  );
});

/** Runs before a resource writes onto a service, or deletes what it wrote there. */
export const beforeWriteToService = Effect.fn(function* (
  service: {
    readonly environmentId: string;
    readonly serviceId: string | undefined;
    readonly resourceType: string;
  },
  options: {
    readonly adopt: boolean;
    /** See {@link ClaimCheck.force}. */
    readonly force?: boolean | undefined;
    /** See {@link ClaimCheck.requireClaim}. */
    readonly requireClaim?: boolean | undefined;
  },
) {
  if (
    service.environmentId.length === 0 ||
    service.serviceId === undefined ||
    service.serviceId.length === 0
  ) {
    return;
  }
  if (options.force !== true && options.adopt) return;
  const owners = yield* observeOwners(service.environmentId);
  if (owners === undefined) return;
  const serviceId = service.serviceId;
  const serviceIdAddress = idAddress("service", serviceId);
  const serviceIdAddresses = [serviceIdAddress];
  const isServiceKey = (key: string) =>
    key === serviceIdAddress || key.startsWith("service.") || key.startsWith("database.");
  if (options.force !== true) {
    const ours = yield* ownPartial;
    const hasPotentialForeign = Object.entries(owners).some(
      ([key, owner]) => isServiceKey(key) && owner !== ours,
    );
    if (!hasPotentialForeign) return;
  } else {
    const hasNonAlchemy = Object.entries(owners).some(
      ([key, owner]) => isServiceKey(key) && !owner.startsWith(ALCHEMY_PARTIAL_PREFIX),
    );
    const hasAlchemyIdClaim =
      Object.hasOwn(owners, serviceIdAddress) &&
      owners[serviceIdAddress]!.startsWith(ALCHEMY_PARTIAL_PREFIX);
    if (!hasNonAlchemy && (options.requireClaim === false || hasAlchemyIdClaim)) return;
  }
  const found = yield* readServiceName(serviceId).pipe(
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );
  if (found === undefined || found.deletedAt != null) return;
  yield* assertAttachedNotForeignOwned({
    environmentId: service.environmentId,
    addresses: [...serviceAddresses(found.name), ...serviceIdAddresses],
    requiredAddresses: serviceIdAddresses,
    physicalName: found.name,
    resourceType: service.resourceType,
    adopt: options.adopt,
    owners,
    force: options.force,
    requireClaim: options.requireClaim,
  }).pipe(
    Effect.catchTag("Railway.ResourceNotClaimed", (error) => {
      if (options.force !== true || error.ownerPartial !== undefined) {
        return Effect.fail(error);
      }
      return serviceInstanceDeletedAt(service.environmentId, serviceId).pipe(
        Effect.catchTag("RailwayNotFound", () => Effect.undefined),
        Effect.flatMap((instance) =>
          instance === undefined || instance.deletedAt != null ? Effect.void : Effect.fail(error),
        ),
      );
    }),
  );
});

/** Runs before a resource writes onto a volume, or deletes what it wrote there. */
export const beforeWriteToVolume = Effect.fn(function* (
  volume: {
    readonly environmentId: string | undefined;
    readonly volumeId: string | undefined;
    readonly volumeName: string | undefined;
    readonly resourceType: string;
  },
  options: {
    readonly adopt: boolean;
    /** See {@link ClaimCheck.force}. */
    readonly force?: boolean | undefined;
    /** See {@link ClaimCheck.requireClaim}. */
    readonly requireClaim?: boolean | undefined;
  },
) {
  if (volume.environmentId === undefined || volume.environmentId.length === 0) return;
  const volumeIdAddresses = idAddresses("volume", volume.volumeId);
  const addresses = [
    ...(volume.volumeName !== undefined && volume.volumeName.length > 0
      ? [`volume.${volume.volumeName}`]
      : []),
    ...volumeIdAddresses,
  ];
  yield* assertAttachedNotForeignOwned({
    environmentId: volume.environmentId,
    addresses,
    requiredAddresses: volumeIdAddresses.length > 0 ? volumeIdAddresses : undefined,
    physicalName: volume.volumeName ?? volume.volumeId ?? "",
    resourceType: volume.resourceType,
    adopt: options.adopt,
    force: options.force,
    requireClaim: options.requireClaim,
  });
});

export const readProjectEnvironmentsForClaims = Effect.fnUntraced(function* (
  projectId: string,
  prefetchedEnvironments?: ReadonlyArray<RawClaimEnvironment> | null,
) {
  const fetchAll = Effect.serviceOption(RailwayClientState).pipe(
    Effect.flatMap((state) =>
      Option.isSome(state)
        ? state.value.readProjectClaimEnvironments(projectId)
        : queryProjectClaimEnvironments(projectId),
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([])),
  );
  return prefetchedEnvironments === undefined
    ? yield* fetchAll
    : yield* wholeConnection(prefetchedEnvironments, fetchAll);
});

/** Pure project-wide claim index built from a project's live environments. */
export const buildAlchemyClaims = (
  environments: ReadonlyArray<{
    readonly id: string;
    readonly name: string;
    readonly deletedAt?: string | null | undefined;
    readonly iacPartials: OwnershipPartials | null;
  }>,
) => {
  const claimed = new Map<string, OwnershipPartials>();
  const namedEnvironmentIds: string[] = [];
  for (const environment of environments) {
    if (environment.deletedAt != null) continue;
    if (matchesAlchemyEnvironmentName(environment.name)) namedEnvironmentIds.push(environment.id);
    claimed.set(environment.id, environment.iacPartials ?? {});
  }
  // Whether an Alchemy partial (`alchemy`) or another one holds any of `addresses`.
  const held = (environmentId: string, addresses: ReadonlyArray<string>, alchemy: boolean) => {
    const owners = claimed.get(environmentId) ?? {};
    return addresses.some(
      (address) =>
        Object.hasOwn(owners, address) &&
        owners[address]!.startsWith(ALCHEMY_PARTIAL_PREFIX) === alchemy,
    );
  };
  const inEnvironment = (environmentId: string, addresses: ReadonlyArray<string>) =>
    held(environmentId, addresses, true) && !held(environmentId, addresses, false);
  const boundInEnvironment = (environmentId: string, claim: BoundClaim) =>
    held(environmentId, [claim.id], true) &&
    !held(environmentId, [claim.id, ...claim.addresses], false);
  const environmentIds = [...claimed.keys()];
  const partialsIn = (environmentId: string) => Object.values(claimed.get(environmentId) ?? {});
  const claimedEnvironmentIds = environmentIds.filter((environmentId) =>
    partialsIn(environmentId).some((owner) => owner.startsWith(ALCHEMY_PARTIAL_PREFIX)),
  );
  const nonAlchemyAddressesIn = (environmentId: string): ReadonlyArray<string> =>
    Object.entries(claimed.get(environmentId) ?? {})
      .filter(([, owner]) => !owner.startsWith(ALCHEMY_PARTIAL_PREFIX))
      .map(([address]) => address);
  return {
    environmentIds,
    /** Live environments where at least one `alchemy-*` partial holds a claim. */
    claimedEnvironmentIds,
    /** The live environments with the name Alchemy generates. */
    namedEnvironmentIds,
    nonAlchemyAddressesIn,
    inEnvironment,
    inProject: (addresses: ReadonlyArray<string>) =>
      environmentIds.some((environmentId) => inEnvironment(environmentId, addresses)) &&
      !environmentIds.some((environmentId) => held(environmentId, addresses, false)),
    /**
     * Whether an Alchemy partial claims the object's id address in
     * `environmentId`, and no other partial holds it or any of its name
     * addresses. A name claim alone does not count: it outlives a failed
     * release and passes to the next object of that name.
     */
    boundInEnvironment,
    /** {@link boundInEnvironment} in some environment, and no other partial holds them anywhere. */
    boundInProject: (claim: BoundClaim) =>
      environmentIds.some((environmentId) => boundInEnvironment(environmentId, claim)) &&
      !environmentIds.some((environmentId) =>
        held(environmentId, [claim.id, ...claim.addresses], false),
      ),
  };
};

/**
 * What Alchemy stages' partials claim in each live environment of a project.
 * A claim, not a generated name, marks a resource as Alchemy's, so `alchemy
 * nuke` deletes only what this holds. A resource counts as Alchemy's only
 * when no other partial holds any of its addresses.
 */
export const alchemyClaims = Effect.fn(function* (
  projectId: string,
  prefetchedEnvironments?: ReadonlyArray<RawClaimEnvironment> | null,
) {
  const environments = yield* readProjectEnvironmentsForClaims(projectId, prefetchedEnvironments);
  return buildAlchemyClaims(environments);
});

const getEnvironmentWriteSeq = (environmentId: string) =>
  Effect.serviceOption(RailwayClientState).pipe(
    Effect.flatMap((state) =>
      Option.isSome(state) ? state.value.getEnvWriteSeq(environmentId) : Effect.succeed(undefined),
    ),
  );

// Ownership writes carry `configEtag` so Railway refuses one another write
// overtook. All three run inside `withEnvironmentConfigLock`, which bumps
// `envWriteSeq` via `Effect.ensuring`.
const transferPartial = Query.fn(
  (
    environmentId: string,
    fromPartial: string,
    toPartial: string,
    resources: string[],
    baseConfigEtag: string,
  ) => ({
    affectedResources: Railway.environmentIacPartialTransfer({
      environmentId,
      fromPartial,
      toPartial,
      resources,
      baseConfigEtag,
    }).affectedResources,
  }),
);

const releasePartial = Query.fn(
  (environmentId: string, partial: string, resources: string[], baseConfigEtag: string) => ({
    affectedResources: Railway.environmentIacPartialRelease({
      environmentId,
      partial,
      resources,
      baseConfigEtag,
    }).affectedResources,
  }),
);

// A zero-change ChangeSet, as `railway config apply` sends, records ownership
// without changing config.
const claimPartial = Query.fn(
  (environmentId: string, partial: string, declared: string[], baseConfigEtag: string) => ({
    status: Railway.environmentApplyChangeSet({
      environmentId,
      baseConfigEtag,
      commitMessage: `Alchemy: claim ownership of ${declared.join(", ")} for named partial ${partial}`,
      waitForCompletion: true,
      input: { version: 1, changes: [], diagnostics: [], partial, declared },
    }).status,
  }),
);

const groupByOwner = (owners: OwnershipPartials, addresses: ReadonlyArray<string>) => {
  const groups = new Map<string, string[]>();
  for (const address of addresses) {
    const owner = owners[address]!;
    groups.set(owner, [...(groups.get(owner) ?? []), address]);
  }
  return groups;
};

const refreshConfigEtag = (environmentId: string) =>
  readConfigEtag(environmentId).pipe(
    Effect.map((refreshed) => refreshed.configEtag),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const withObservedOwnershipLock = <E extends { readonly _tag: string }, R>(
  environmentId: string,
  run: (observed: {
    readonly owners: OwnershipPartials;
    readonly configEtag: string;
  }) => Effect.Effect<void, E, R>,
) =>
  withEnvironmentConfigLock(
    environmentId,
    Effect.suspend(() => {
      let attempt = 0;
      return Effect.gen(function* () {
        const observed = yield* observeOwnership(environmentId, { fresh: attempt++ > 0 });
        if (observed !== undefined) yield* run(observed);
      }).pipe(retryOnStaleBase);
    }),
  );

/**
 * Record `addresses` under this stage's partial so `railway config apply`
 * leaves them alone. An address another partial owns fails with
 * {@link OwnershipConflict}, unless that partial is `adoptFrom`. An
 * address under whole-project ownership is never handed over.
 */
export const claimIacOwnership = Effect.fn(function* (input: {
  environmentId: string;
  addresses: ReadonlyArray<string>;
  adoptFrom: string | undefined;
  readonly onClaimed?: ((addresses: ReadonlyArray<string>) => void) | undefined;
  readonly onTransferred?:
    | ((ownerPartial: string, addresses: ReadonlyArray<string>) => void)
    | undefined;
}) {
  const { environmentId, addresses } = input;
  if (environmentId.length === 0 || addresses.length === 0) return;
  const ours = yield* ownPartial;
  const seqBefore = yield* getEnvironmentWriteSeq(environmentId);
  // An unchanged claim needs no write, so it skips the environment's write lock.
  const first = yield* observeOwnership(environmentId);
  if (first === undefined || addresses.every((address) => first.owners[address] === ours)) {
    return;
  }
  yield* withEnvironmentConfigLock(
    environmentId,
    Effect.suspend(() => {
      let attempt = 0;
      let attemptedTransfer:
        | { readonly owner: string; readonly addresses: ReadonlyArray<string> }
        | undefined;
      let attemptedClaim: ReadonlyArray<string> | undefined;
      return Effect.gen(function* () {
        const isFirstAttempt = attempt++ === 0;
        const seqNow = yield* getEnvironmentWriteSeq(environmentId);
        const observed =
          isFirstAttempt && seqBefore !== undefined && seqNow === seqBefore
            ? first
            : yield* observeOwnership(environmentId, { fresh: !isFirstAttempt });
        if (observed === undefined) return;
        const { owners, configEtag } = observed;
        if (attemptedTransfer !== undefined) {
          const landed = attemptedTransfer.addresses.filter((address) => owners[address] === ours);
          if (landed.length > 0) {
            input.onTransferred?.(attemptedTransfer.owner, landed);
          }
          attemptedTransfer = undefined;
        }
        if (attemptedClaim !== undefined) {
          const landed = attemptedClaim.filter((address) => owners[address] === ours);
          if (landed.length > 0) {
            input.onClaimed?.(landed);
          }
          attemptedClaim = undefined;
        }
        if (addresses.every((address) => owners[address] === ours)) return;
        const foreign = addresses.filter(
          (address) => Object.hasOwn(owners, address) && owners[address] !== ours,
        );
        const refused = foreignOwner(owners, addresses, ours, input.adoptFrom);
        if (refused !== undefined) {
          return yield* new OwnershipConflict({
            environmentId,
            ...refused,
            currentPartial: ours,
          });
        }
        const unclaimed = addresses.filter((address) => !Object.hasOwn(owners, address));
        let currentEtag = configEtag;
        if (foreign.length > 0) {
          const owner = input.adoptFrom!;
          attemptedTransfer = { owner, addresses: foreign };
          yield* transferPartial(environmentId, owner, ours, foreign, currentEtag).pipe(
            Effect.tapError((error) =>
              isOutcomeUnknown(error)
                ? Effect.void
                : Effect.sync(() => {
                    attemptedTransfer = undefined;
                  }),
            ),
          );
          attemptedTransfer = undefined;
          input.onTransferred?.(owner, foreign);
          if (unclaimed.length > 0) {
            const refreshed = yield* refreshConfigEtag(environmentId);
            if (refreshed === undefined) return;
            currentEtag = refreshed;
          }
        }
        if (unclaimed.length === 0) return;
        attemptedClaim = unclaimed;
        const { status } = yield* claimPartial(environmentId, ours, unclaimed, currentEtag).pipe(
          Effect.tapError((error) =>
            isOutcomeUnknown(error)
              ? Effect.void
              : Effect.sync(() => {
                  attemptedClaim = undefined;
                }),
          ),
        );
        attemptedClaim = undefined;
        if (status !== "applied") {
          return yield* new OwnershipClaimFailed({
            environmentId,
            currentPartial: ours,
            addresses: unclaimed,
            status,
          });
        }
        input.onClaimed?.(unclaimed);
      }).pipe(
        retryOnStaleBase,
        Effect.onError(() =>
          Effect.sync(() => {
            if (attemptedTransfer !== undefined) {
              input.onTransferred?.(attemptedTransfer.owner, attemptedTransfer.addresses);
              attemptedTransfer = undefined;
            }
            if (attemptedClaim !== undefined) {
              input.onClaimed?.(attemptedClaim);
              attemptedClaim = undefined;
            }
          }),
        ),
      );
    }),
  );
});

/**
 * Transfer addresses this stage just adopted back to `toPartial` when the
 * create/adopt fails, so a failed `--adopt` never strands the previous owner's
 * partial without its addresses.
 */
const transferBackIacOwnership = Effect.fn(function* (
  environmentId: string,
  toPartial: string,
  addresses: ReadonlyArray<string>,
) {
  if (environmentId.length === 0 || toPartial.length === 0 || addresses.length === 0) return;
  const ours = yield* ownPartial;
  if (toPartial === ours || toPartial === WHOLE_PROJECT) return;
  yield* withObservedOwnershipLock(environmentId, (observed) =>
    Effect.gen(function* () {
      const held = selectReleasableAddresses(observed.owners, addresses, { ours });
      if (held.length === 0) return;
      yield* transferPartial(environmentId, ours, toPartial, [...held], observed.configEtag).pipe(
        Effect.catchTag("RailwayForbidden", (error) =>
          Effect.logWarning(
            `Railway: restoring partial ownership to "${toPartial}" needs permission, so ${held.join(", ")} stays claimed by ${ours} in environment ${environmentId}. Run \`railway config partials transfer ${ours} ${toPartial} ${resourceFlags(held)}\`.`,
            error,
          ),
        ),
      );
    }),
  );
});

/**
 * Release this stage's claim on `addresses`, never another partial's. A forced
 * delete, such as `alchemy nuke`'s under its placeholder stage, releases the
 * claim of whichever Alchemy stage held each address, and still never a
 * person's partial. Only an environment `ADMIN` can release, so a refusal is
 * logged with the `railway config partials release` command and the delete
 * still succeeds.
 */
export const releaseIacOwnership = Effect.fn(function* (
  environmentId: string,
  addresses: ReadonlyArray<string>,
  options: { readonly force?: boolean | undefined } = {},
) {
  if (environmentId.length === 0 || addresses.length === 0) return;
  const ours = yield* ownPartial;
  yield* withObservedOwnershipLock(environmentId, (observed) =>
    Effect.gen(function* () {
      const held = selectReleasableAddresses(observed.owners, addresses, {
        ours,
        force: options.force,
      });
      let currentEtag = observed.configEtag;
      const ownerGroups = [...groupByOwner(observed.owners, held)];
      for (let i = 0; i < ownerGroups.length; i++) {
        const [owner, resources] = ownerGroups[i]!;
        const released = yield* releasePartial(environmentId, owner, resources, currentEtag).pipe(
          Effect.as(true),
          Effect.catchTag("RailwayForbidden", (error) =>
            Effect.logWarning(
              `Railway: releasing partial ownership needs environment ADMIN access, so ${resources.join(", ")} stays claimed by ${owner} in environment ${environmentId}. An admin can run \`railway config partials release ${owner} ${resourceFlags(resources)}\`.`,
              error,
            ).pipe(Effect.as(false)),
          ),
        );
        if (released && i + 1 < ownerGroups.length) {
          const refreshed = yield* refreshConfigEtag(environmentId);
          if (refreshed === undefined) return;
          currentEtag = refreshed;
        }
      }
    }),
  );
});

const logReleaseFailure =
  (addresses: ReadonlyArray<string>) =>
  <A, E, R>(release: Effect.Effect<A, E, R>) =>
    release.pipe(
      Effect.asVoid,
      Effect.catch((error) =>
        Effect.logWarning(
          `Railway: could not release partial ownership of ${addresses.join(", ")}`,
          error,
        ),
      ),
    );

/**
 * Undo claims and `--adopt` transfers recorded during a `withCreateClaim`
 * scope when the lookups or create fail. Newly claimed addresses are released,
 * and addresses transferred from `adoptFrom` are transferred back to
 * `adoptFrom`. When an interrupt may still have created the object (`made`),
 * ownership stays in place so the next `read` recovers it.
 */
export const rollbackIacOwnershipOnFailure =
  <E2 = never, R2 = never>(
    environmentId: string,
    snapshot: () => {
      readonly claimed: ReadonlyArray<string>;
      readonly transferred: ReadonlyArray<string>;
      readonly adoptFrom: string | undefined;
    },
    made?: Effect.Effect<boolean, E2, R2>,
  ) =>
  <A, E, R>(self: Effect.Effect<A, E, R>) =>
    self.pipe(
      Effect.onExit((exit) => {
        if (Exit.isSuccess(exit)) return Effect.void;
        const { claimed, transferred, adoptFrom } = snapshot();
        const shouldTransferBack = transferred.length > 0 && adoptFrom !== undefined;
        if (claimed.length === 0 && !shouldTransferBack) return Effect.void;
        const rollback = Effect.gen(function* () {
          if (claimed.length > 0) {
            yield* releaseIacOwnership(environmentId, claimed).pipe(logReleaseFailure(claimed));
          }
          if (shouldTransferBack) {
            yield* transferBackIacOwnership(environmentId, adoptFrom, transferred).pipe(
              logReleaseFailure(transferred),
            );
          }
        });
        return Effect.uninterruptible(
          made === undefined || !Cause.hasInterruptsOnly(exit.cause)
            ? rollback
            : made.pipe(
                Effect.catch((probeError) =>
                  Effect.logWarning(
                    "Railway: keeping pending claim after interrupted create probe failed",
                    probeError,
                  ).pipe(Effect.as(true)),
                ),
                Effect.flatMap((found) => (found ? Effect.void : rollback)),
              ),
        );
      }),
    );

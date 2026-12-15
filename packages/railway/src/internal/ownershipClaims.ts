import { AdoptPolicy, Unowned } from "alchemy/AdoptPolicy";
import { AlchemyContext } from "alchemy/AlchemyContext";
import { Stack } from "alchemy/Stack";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import { OwnershipConflict, type OwnershipPartials, ResourceNotClaimed } from "../Ownership.ts";
import { RailwayClientState, type RawClaimEnvironment } from "./clientState.ts";
import {
  assertNotForeignOwned,
  buildAlchemyClaims,
  checkAlchemyClaimed,
  claimIacOwnership,
  foreignOwner,
  matchingPendingGroupMarks,
  observeOwners,
  ownPartial,
  pendingCreateAddress,
  pendingGroupAddress,
  readProjectEnvironmentsForClaims,
  releaseIacOwnership,
  rollbackIacOwnershipOnFailure,
} from "./ownership.ts";
import {
  assertEnvironmentNotForeignHeld,
  assertProjectNotForeignHeld,
  environmentHoldings,
} from "./ownershipHoldings.ts";
import {
  ALCHEMY_PARTIAL_PREFIX,
  idAddress,
  idAddresses,
  type IdBoundKind,
  type ListScope,
  type OwnedCluster,
  type OwnedKind,
  type OwnedObject,
  type OwnedTarget,
  type ReconcileState,
  refuseClaimedCreate,
  serviceAddresses,
} from "./ownershipTypes.ts";

export * from "./ownershipTypes.ts";
export { beforeWriteToService, beforeWriteToVolume, ownPartial } from "./ownership.ts";
export { alchemyClaimsEveryResource } from "./ownershipHoldings.ts";

/** Claims a batch of owned targets in one environment under this stage's partial. */
export const claimTargets = (
  environmentId: string,
  targets: ReadonlyArray<OwnedTarget>,
  reconcile: ReconcileState,
  fqn?: string,
) => {
  const addresses = [...new Set(targets.flatMap(ownedAddresses))];
  if (addresses.length === 0) return Effect.void;
  return Effect.gen(function* () {
    const adoptFrom = yield* resolveAdoptFrom(environmentId, addresses, reconcile, fqn);
    yield* claimIacOwnership({ environmentId, addresses, adoptFrom });
  });
};

const ForeignPartial: unique symbol = Symbol("Railway.ForeignPartial");

const withForeignPartial = <A extends object>(attrs: A, foreignPartial: string): A =>
  Object.assign({ ...attrs }, { [ForeignPartial]: foreignPartial });

const isIdBound = (kind: OwnedKind): kind is IdBoundKind =>
  kind === "service" || kind === "volume" || kind === "bucket" || kind === "group";

const isKeyedById = (kind: OwnedKind) =>
  kind === "cloudAgent" || kind === "sandbox" || kind === "sandboxCheckpoint";

const nameAddresses = (kind: OwnedKind, object: OwnedObject): ReadonlyArray<string> => {
  if (kind === "service") return object.name.length === 0 ? [] : serviceAddresses(object.name);
  const key = isKeyedById(kind) ? object.id : object.name;
  return key === undefined || key.length === 0 ? [] : [`${kind}.${key}`];
};

const boundAddresses = (target: OwnedTarget): ReadonlyArray<string> =>
  isIdBound(target.kind) ? idAddresses(target.kind, target.id) : [];

const ownedAddresses = (target: OwnedTarget): ReadonlyArray<string> => [
  ...nameAddresses(target.kind, target),
  ...boundAddresses(target),
];

const isUncreated = (reconcile: ReconcileState) =>
  reconcile.output === undefined ||
  (reconcile.olds === undefined &&
    (reconcile.output as { readonly serviceId?: unknown }).serviceId === "");

const pendingAddresses = (target: OwnedTarget, reconcile: ReconcileState): ReadonlyArray<string> =>
  target.kind === "service" && target.creator?.userGiven === true && isUncreated(reconcile)
    ? [pendingCreateAddress(target.creator.fqn, target.name)]
    : [];

export const releasedAddresses = (target: OwnedTarget): ReadonlyArray<string> => [
  ...ownedAddresses(target),
  ...(target.kind === "service" && target.creator !== undefined && target.name.length > 0
    ? [pendingCreateAddress(target.creator.fqn, target.name)]
    : []),
  ...(target.kind === "group" && target.id !== undefined && target.id.length > 0
    ? [pendingGroupAddress(target.creator?.fqn ?? "", target.id)]
    : []),
];

/**
 * Builds release targets for a deleted `Railway.Template` service or volume,
 * keeping both live/tombstoned and state-recorded names so out-of-band
 * deletions and renames still release `service.<name>`, `database.<name>`, or
 * `volume.<name>` alongside the bound id claim.
 */
export const templateReleaseTargets = (input: {
  readonly kind: "service" | "volume";
  readonly environmentId: string;
  readonly id: string;
  readonly observedName?: string | undefined;
  readonly recordedName?: string | undefined;
}): ReadonlyArray<OwnedTarget> => {
  const names = [
    ...new Set(
      [input.observedName, input.recordedName].filter(
        (name): name is string => name !== undefined && name.length > 0,
      ),
    ),
  ];
  if (names.length === 0) {
    return [{ kind: input.kind, environmentId: input.environmentId, name: "", id: input.id }];
  }
  return names.map((name) => ({
    kind: input.kind,
    environmentId: input.environmentId,
    name,
    id: input.id,
  }));
};

export const clusterAddresses = (
  fqn: string,
  members: ReadonlyArray<OwnedTarget>,
  groupIds: ReadonlyArray<string>,
) => [
  ...members.flatMap(ownedAddresses),
  // Template groups (HA, MySQL PITR) share fixed names, so each cluster group is claimed by its id alone.
  ...groupIds.flatMap((groupId) => [
    idAddress("group", groupId),
    pendingGroupAddress(fqn, groupId),
  ]),
];

const observedForeignKey = (environmentId: string, address: string) =>
  `${environmentId}\0${address}`;

export const observedFqnAddress = (fqn: string) => `\0fqn:${fqn}`;

export const recordObservedForeignPartial = Effect.fnUntraced(function* (
  environmentId: string,
  addresses: ReadonlyArray<string>,
  ownerPartial: string | undefined,
) {
  if (addresses.length === 0) return;
  const clientStateOpt = yield* Effect.serviceOption(RailwayClientState);
  const clientState = Option.getOrUndefined(clientStateOpt);
  if (clientState === undefined) return;
  yield* Ref.update(clientState.observedForeignPartials, (current) => {
    const next: Record<string, string> = { ...current };
    for (const address of addresses) {
      const key = observedForeignKey(environmentId, address);
      if (ownerPartial !== undefined) {
        next[key] = ownerPartial;
      } else {
        delete next[key];
      }
    }
    return next;
  });
});

export const resolveAdoptFrom = Effect.fnUntraced(function* (
  environmentId: string,
  addresses: ReadonlyArray<string>,
  reconcile: ReconcileState | undefined,
  fqn?: string,
) {
  if (reconcile === undefined || reconcile.olds !== undefined) {
    return undefined;
  }
  if (reconcile.output !== undefined) {
    const recorded = (reconcile.output as Record<PropertyKey, unknown>)[ForeignPartial];
    if (typeof recorded === "string") return recorded;
  }
  const clientStateOpt = yield* Effect.serviceOption(RailwayClientState);
  const clientState = Option.getOrUndefined(clientStateOpt);
  if (clientState === undefined) return undefined;
  const observed = yield* Ref.get(clientState.observedForeignPartials);
  const outputRecord =
    reconcile.output !== undefined
      ? (reconcile.output as {
          readonly serviceId?: unknown;
          readonly name?: unknown;
        })
      : undefined;
  const candidateAddresses = [
    ...addresses,
    ...(outputRecord !== undefined &&
    typeof outputRecord.serviceId === "string" &&
    outputRecord.serviceId.length > 0 &&
    !("mountPath" in outputRecord) &&
    typeof outputRecord.name === "string" &&
    outputRecord.name.length > 0
      ? [`service.${outputRecord.name}`]
      : []),
    ...(fqn !== undefined ? [observedFqnAddress(fqn)] : []),
  ];
  let ownerPartial: string | undefined;
  for (const address of candidateAddresses) {
    const key = observedForeignKey(environmentId, address);
    if (Object.hasOwn(observed, key)) {
      ownerPartial = observed[key];
      break;
    }
  }
  if (ownerPartial === undefined) return undefined;
  const stackOpt = yield* Effect.serviceOption(Stack);
  const stack = Option.getOrUndefined(stackOpt);
  const adoptPolicyOpt = yield* Effect.serviceOption(AdoptPolicy);
  const adoptPolicy = Option.getOrUndefined(adoptPolicyOpt);
  const alchemyContextOpt = yield* Effect.serviceOption(AlchemyContext);
  const alchemyContext = Option.getOrUndefined(alchemyContextOpt);
  const adoptEnabled =
    (fqn !== undefined ? stack?.resources[fqn]?.Adopt : undefined) ??
    adoptPolicy ??
    alchemyContext?.adopt ??
    false;
  if (!adoptEnabled) return undefined;
  return ownerPartial;
});

const claimTarget = (
  target: OwnedTarget,
  reconcile: ReconcileState,
  options?: {
    readonly onClaimed?: (items: ReadonlyArray<string>) => void;
    readonly onTransferred?: (owner: string, items: ReadonlyArray<string>) => void;
  },
) =>
  Effect.gen(function* () {
    const addresses = [
      ...new Set([...ownedAddresses(target), ...pendingAddresses(target, reconcile)]),
    ];
    const adoptFrom = yield* resolveAdoptFrom(
      target.environmentId,
      addresses,
      reconcile,
      target.creator?.fqn,
    );
    yield* claimIacOwnership({
      environmentId: target.environmentId,
      addresses,
      adoptFrom,
      onClaimed: options?.onClaimed,
      onTransferred: options?.onTransferred,
    }).pipe(
      Effect.catchTag("Railway.OwnershipConflict", (conflict) =>
        Effect.fail(
          isUncreated(reconcile) && conflict.ownerPartial.startsWith(ALCHEMY_PARTIAL_PREFIX)
            ? refuseClaimedCreate(target, conflict.ownerPartial)
            : conflict,
        ),
      ),
    );
  });

export const beforeCreate = (target: OwnedTarget, reconcile: ReconcileState) =>
  claimTarget(target, reconcile);

/**
 * Claims `target` (plus a user-named service's pending-create address) in one
 * ChangeSet and wraps `body` (lookups + create) in one failure-rollback scope.
 * On failure (or an interrupt where `made` returns `false`), newly claimed
 * addresses are released and `--adopt` transfers are handed back to their
 * previous partial.
 */
export const withCreateClaim =
  <MadeE = never, MadeR = never>(
    target: OwnedTarget,
    reconcile: ReconcileState,
    made?: Effect.Effect<boolean, MadeE, MadeR>,
  ) =>
  <A, E, R>(body: Effect.Effect<A, E, R>) =>
    Effect.suspend(() => {
      const claimed = new Set<string>();
      const transferred = new Set<string>();
      let transferredFrom: string | undefined;
      return Effect.gen(function* () {
        yield* claimTarget(target, reconcile, {
          onClaimed: (items) => {
            for (const item of items) claimed.add(item);
          },
          onTransferred: (owner, items) => {
            transferredFrom = owner;
            for (const item of items) transferred.add(item);
          },
        });
        return yield* body;
      }).pipe(
        rollbackIacOwnershipOnFailure(
          target.environmentId,
          () => ({
            claimed: [...claimed],
            transferred: [...transferred],
            adoptFrom: transferredFrom,
          }),
          made,
        ),
      );
    });

/** Computes the new claim and stale previous-id release addresses for `isKeyedById` targets. */
export const keyedByIdAfterCreateAddresses = (
  target: OwnedTarget,
  objectId: string,
): {
  readonly claim: ReadonlyArray<string>;
  readonly release: ReadonlyArray<string>;
} => {
  if (!isKeyedById(target.kind) || objectId.length === 0 || target.id === objectId) {
    return { claim: [], release: [] };
  }
  return {
    claim: nameAddresses(target.kind, { ...target, id: objectId }),
    release:
      target.id !== undefined && target.id.length > 0 ? nameAddresses(target.kind, target) : [],
  };
};

export const afterCreate = (target: OwnedTarget, objectId: string, reconcile: ReconcileState) => {
  if (objectId.length === 0 || target.id === objectId) return Effect.void;
  const { claim, adoptAddresses, release } = isIdBound(target.kind)
    ? (() => {
        const idAddr = idAddress(target.kind, objectId);
        return {
          claim: [idAddr],
          adoptAddresses: [...nameAddresses(target.kind, target), idAddr],
          release: boundAddresses(target),
        };
      })()
    : (() => {
        const next = keyedByIdAfterCreateAddresses(target, objectId);
        return { ...next, adoptAddresses: next.claim };
      })();
  if (claim.length === 0) return Effect.void;
  return Effect.gen(function* () {
    const adoptFrom = yield* resolveAdoptFrom(
      target.environmentId,
      adoptAddresses,
      reconcile,
      target.creator?.fqn,
    );
    yield* claimIacOwnership({
      environmentId: target.environmentId,
      addresses: claim,
      adoptFrom,
    });
    if (release.length > 0) {
      yield* releaseIacOwnership(target.environmentId, release);
    }
  });
};

/** An answer for `read` to return, or `undefined` to judge by name. */
export const judgeFound = <A extends object>(target: OwnedTarget, attrs: A) =>
  Effect.gen(function* () {
    const addresses = ownedAddresses(target);
    if (target.environmentId.length === 0 || addresses.length === 0) return undefined;
    const observedAddresses =
      target.creator !== undefined
        ? [...addresses, observedFqnAddress(target.creator.fqn)]
        : addresses;
    const owners = yield* observeOwners(target.environmentId);
    if (owners === undefined) {
      yield* recordObservedForeignPartial(target.environmentId, observedAddresses, undefined);
      return undefined;
    }
    const ours = yield* ownPartial;
    const foreign = foreignOwner(owners, addresses, ours);
    yield* recordObservedForeignPartial(
      target.environmentId,
      observedAddresses,
      foreign?.ownerPartial,
    );
    if (foreign !== undefined) {
      return Unowned(withForeignPartial(attrs, foreign.ownerPartial));
    }
    const { kind, creator } = target;
    return kind === "service" &&
      creator !== undefined &&
      owners[pendingCreateAddress(creator.fqn, target.name)] === ours &&
      serviceAddresses(target.name).some((address) => owners[address] === ours)
      ? attrs
      : undefined;
  });

/** Whether an object a create ran into is the stack's. */
export const judgeRaced = (
  target: OwnedTarget,
  {
    generated,
    adopt,
    projectId,
    reconcile,
  }: {
    readonly generated: boolean;
    readonly adopt?: boolean | undefined;
    readonly projectId?: string | undefined;
    readonly reconcile?: ReconcileState | undefined;
  },
) =>
  Effect.gen(function* () {
    const addresses = ownedAddresses(target);
    const adoptFrom = yield* resolveAdoptFrom(
      target.environmentId,
      addresses,
      reconcile,
      target.creator?.fqn,
    );
    const owners =
      target.environmentId.length === 0 || addresses.length === 0
        ? undefined
        : yield* observeOwners(target.environmentId);
    const ours = owners === undefined ? undefined : yield* ownPartial;
    if (owners !== undefined && foreignOwner(owners, addresses, ours, adoptFrom) !== undefined) {
      return false;
    }
    if (generated || adoptFrom !== undefined || adopt === true) return true;
    if (projectId === undefined) return false;
    const partial = ours ?? (yield* ownPartial);
    const environments = yield* readProjectEnvironmentsForClaims(projectId);
    return environments.some(
      (environment) =>
        environment.deletedAt == null &&
        environment.id !== target.environmentId &&
        addresses.some((address) => environment.iacPartials?.[address] === partial),
    );
  });

/** How `list()` judges a project's objects. */
export const judgeListed = Effect.fn(function* (
  projectId: string,
  kind: Exclude<OwnedKind, "project">,
  prefetchedEnvironments?: ReadonlyArray<RawClaimEnvironment> | null,
) {
  const empty: ListScope = { environmentIds: [], environments: [], owns: () => false };
  const rawEnvironments = yield* readProjectEnvironmentsForClaims(
    projectId,
    prefetchedEnvironments,
  );
  const claims = buildAlchemyClaims(rawEnvironments);
  const liveEnvironments = rawEnvironments
    .filter((environment) => environment.deletedAt == null)
    .map((environment) => ({
      id: environment.id,
      name: environment.name,
      projectId: environment.projectId || projectId,
      isEphemeral: environment.isEphemeral,
    }));
  if (kind === "environment") {
    if (claims.namedEnvironmentIds.length === 0) return empty;
    // An environment's generated name marks it as Alchemy's, so one holding nothing goes too.
    const holdings = yield* environmentHoldings(projectId, claims.namedEnvironmentIds, claims);
    const clean = new Set(
      claims.namedEnvironmentIds.filter((_, index) => holdings[index] === true),
    );
    if (clean.size === 0) return empty;
    const scope: ListScope = {
      environmentIds: [...clean],
      environments: liveEnvironments.filter((environment) => clean.has(environment.id)),
      owns: (objectKind: OwnedKind, object: OwnedObject) =>
        objectKind === "environment" && object.id !== undefined && clean.has(object.id),
    };
    return scope;
  }
  if (claims.claimedEnvironmentIds.length === 0) return empty;
  const claimedSet = new Set(claims.claimedEnvironmentIds);
  const scope: ListScope = {
    environmentIds: claims.claimedEnvironmentIds,
    environments: liveEnvironments.filter((environment) => claimedSet.has(environment.id)),
    owns: (objectKind: OwnedKind, object: OwnedObject, environmentId?: string) => {
      if (objectKind === "environment") return false;
      const addresses = nameAddresses(objectKind, object);
      if (isIdBound(objectKind)) {
        if (object.id === undefined || object.id.length === 0) return false;
        const claim = { id: idAddress(objectKind, object.id), addresses };
        return environmentId === undefined
          ? claims.boundInProject(claim)
          : claims.boundInEnvironment(environmentId, claim);
      }
      return environmentId === undefined
        ? claims.inProject(addresses)
        : claims.inEnvironment(environmentId, addresses);
    },
  };
  return scope;
});

/**
 * Read-only ownership guard run right before renaming a live object from its
 * observed name (`target.name`) to a new name. Refuses with
 * `Railway.OwnershipConflict` when another partial owns the object's observed
 * name or bound id (unless it is the partial being adopted via `--adopt`), and
 * never claims an unclaimed address.
 */
export const beforeRename = (target: OwnedTarget, reconcile?: ReconcileState) =>
  Effect.gen(function* () {
    const addresses = ownedAddresses(target);
    if (target.environmentId.length === 0 || addresses.length === 0) return;
    const adoptFrom = yield* resolveAdoptFrom(
      target.environmentId,
      addresses,
      reconcile,
      target.creator?.fqn,
    );
    yield* assertNotForeignOwned(target.environmentId, addresses, { adoptFrom });
  });

/**
 * Computes the name (and pending-create) addresses to release for previous
 * names of a renamed resource, excluding `target.name` and never including
 * `<kind>Id.<id>` bound-id addresses.
 */
export const renamedPreviousAddresses = (
  target: OwnedTarget,
  previousNames: ReadonlyArray<string | undefined>,
): ReadonlyArray<string> => [
  ...new Set(
    previousNames.flatMap((name) =>
      name !== undefined && name.length > 0 && name !== target.name
        ? releasedAddresses({ ...target, id: undefined, name })
        : [],
    ),
  ),
];

/**
 * Releases this stage's claims on any previous names of a renamed resource once
 * reconciliation succeeds. Never releases the current name, any bound id
 * address, or claims held by another partial.
 */
export const releasePreviousNames = (
  target: OwnedTarget,
  previousNames: ReadonlyArray<string | undefined>,
) => {
  const addresses = renamedPreviousAddresses(target, previousNames);
  const clearAddresses =
    target.creator !== undefined
      ? [...addresses, observedFqnAddress(target.creator.fqn)]
      : addresses;
  if (clearAddresses.length === 0) return Effect.void;
  const clear = recordObservedForeignPartial(target.environmentId, clearAddresses, undefined);
  return addresses.length > 0
    ? clear.pipe(Effect.andThen(releaseIacOwnership(target.environmentId, addresses)))
    : clear;
};

/**
 * During a forced delete (`nuke`), overlapping providers (e.g. `Railway.Service`
 * and `Railway.Function` or `Railway.Postgres`) can race to delete the same cloud
 * object: the first deletes it and releases the Alchemy claim, leaving the second
 * seeing an unclaimed address. Allow the second delete to proceed only when no
 * foreign partial owns the address and the cloud object is already gone.
 */
export const ignoreUnclaimedWhenGone = <E, R, GoneE = never, GoneR = never>(
  effect: Effect.Effect<void, E, R>,
  options: {
    readonly force: boolean | undefined;
    readonly isGone: Effect.Effect<boolean, GoneE, GoneR> | undefined;
  },
): Effect.Effect<void, E | GoneE, R | GoneR> => {
  const checkGone = options.force === true ? options.isGone : undefined;
  if (checkGone === undefined) return effect;
  return effect.pipe(
    Effect.catchIf(
      (error): error is Extract<E, ResourceNotClaimed> =>
        error instanceof ResourceNotClaimed && error.ownerPartial === undefined,
      (error) =>
        checkGone.pipe(Effect.flatMap((gone) => (gone ? Effect.void : Effect.fail(error)))),
    ),
  );
};

/** `alongside` lists objects deleted with the target, judged together with it. */
export const beforeDelete = Effect.fn(function* <E = never, R = never>(
  target: OwnedTarget,
  {
    force,
    alongside = [],
    requireClaim,
    isGone,
  }: {
    readonly force: boolean | undefined;
    readonly alongside?: ReadonlyArray<OwnedTarget>;
    readonly requireClaim?: boolean;
    readonly isGone?: Effect.Effect<boolean, E, R> | undefined;
  },
) {
  if (target.kind === "project" || target.kind === "environment") {
    const projectId = target.projectId ?? "";
    if (target.kind === "project") {
      yield* assertProjectNotForeignHeld(projectId, { force });
    } else {
      yield* assertEnvironmentNotForeignHeld(projectId, target.environmentId, { force });
    }
    return;
  }
  const addresses = [target, ...alongside].flatMap(ownedAddresses);
  const targetBound = boundAddresses(target);
  const requiredAddresses =
    targetBound.length > 0 ? targetBound : nameAddresses(target.kind, target);
  yield* recordObservedForeignPartial(target.environmentId, addresses, undefined);
  yield* ignoreUnclaimedWhenGone(
    assertNotForeignOwned(target.environmentId, addresses, {
      force,
      requireClaim,
      requiredAddresses,
    }),
    { force, isGone },
  );
});

/** `force` is the delete's, which releases what any Alchemy stage claimed for the target. */
export const afterDelete = (
  target: OwnedTarget,
  options?: {
    readonly alongside?: ReadonlyArray<OwnedTarget>;
    readonly cluster?: {
      readonly fqn: string;
      readonly members: ReadonlyArray<OwnedTarget>;
      readonly groupIds: ReadonlyArray<string>;
    };
    readonly force?: boolean | undefined;
  },
) => {
  const targets = [target, ...(options?.alongside ?? [])];
  const cluster = options?.cluster;
  const addresses = [
    ...new Set([
      ...targets.flatMap(releasedAddresses),
      ...(cluster !== undefined
        ? clusterAddresses(cluster.fqn, cluster.members, cluster.groupIds)
        : []),
    ]),
  ];
  return recordObservedForeignPartial(target.environmentId, addresses, undefined).pipe(
    Effect.andThen(
      releaseIacOwnership(target.environmentId, addresses, {
        force: options?.force,
      }),
    ),
  );
};

/** Runs before a resource writes onto other objects. */
export const beforeWriteToObjects = <E, R>(
  targets: Effect.Effect<ReadonlyArray<OwnedTarget>, E, R>,
  {
    force,
    requireClaim,
  }: { readonly force?: boolean | undefined; readonly requireClaim?: boolean },
) =>
  Effect.gen(function* () {
    const byEnvironment = new Map<string, string[]>();
    for (const target of yield* targets) {
      const addresses = byEnvironment.get(target.environmentId) ?? [];
      addresses.push(...ownedAddresses(target));
      byEnvironment.set(target.environmentId, addresses);
    }
    yield* Effect.forEach(
      byEnvironment,
      ([environmentId, addresses]) =>
        assertNotForeignOwned(environmentId, addresses, { force, requireClaim }),
      { discard: true },
    );
  });

/**
 * Checks that none of `targets` is foreign-owned and applies a ChangeSet under
 * this stage's named partial in a single `observeOwners` read. Railway files
 * every declared address under that partial, so the ones no partial held before
 * are released afterwards.
 */
export const aroundPartialApply = <A, E, R>(
  environmentId: string,
  targets: ReadonlyArray<OwnedTarget>,
  apply: (partial: string) => Effect.Effect<A, E, R>,
) =>
  Effect.gen(function* () {
    const owners = environmentId.length > 0 ? ((yield* observeOwners(environmentId)) ?? {}) : {};
    const partial = yield* ownPartial;
    const checked = targets.flatMap(ownedAddresses);
    const conflict = foreignOwner(owners, checked, partial);
    if (conflict !== undefined) {
      return yield* new OwnershipConflict({
        environmentId,
        ...conflict,
        currentPartial: partial,
      });
    }
    const unclaimed = targets
      .flatMap((target) => nameAddresses(target.kind, target))
      .filter((address) => !Object.hasOwn(owners, address));
    const applied = yield* apply(partial).pipe(
      rollbackIacOwnershipOnFailure(environmentId, () => ({
        claimed: unclaimed,
        transferred: [],
        adoptFrom: undefined,
      })),
    );
    yield* releaseIacOwnership(environmentId, unclaimed);
    return applied;
  });

/** Claims a database's HA members, pooler, member volumes, and HA/PITR groups. */
export const claimCluster = <E, R>(
  target: OwnedCluster,
  {
    members,
    groupIds,
  }: {
    readonly members: Effect.Effect<ReadonlyArray<OwnedTarget>, E, R>;
    readonly groupIds: ReadonlyArray<string>;
  },
  reconcile?: ReconcileState,
) =>
  Effect.gen(function* () {
    const resolvedMembers = yield* members;
    const addresses = clusterAddresses(target.fqn, resolvedMembers, groupIds);
    if (addresses.length === 0) return;
    const adoptFrom = yield* resolveAdoptFrom(
      target.environmentId,
      addresses,
      reconcile,
      target.fqn,
    );
    yield* claimIacOwnership({
      environmentId: target.environmentId,
      addresses,
      adoptFrom,
    });
  });

/** Pure predicate backing {@link ownsStagedGroup}. */
export const isStagedGroupOwned = (
  owners: OwnershipPartials | undefined,
  fqn: string,
  groupId: string,
  options: { readonly ours?: string | undefined; readonly force?: boolean | undefined } = {},
): boolean => {
  if (owners === undefined) return false;
  if (options.force === true) {
    const pendingMarks = matchingPendingGroupMarks(owners, groupId);
    return (
      pendingMarks.length > 0 &&
      checkAlchemyClaimed(
        owners,
        [idAddress("group", groupId), ...pendingMarks],
        true,
        pendingMarks,
      ) === undefined
    );
  }
  return options.ours !== undefined && owners[pendingGroupAddress(fqn, groupId)] === options.ours;
};

/** Which staged groups belong to `target`. */
export const ownsStagedGroup = (
  target: OwnedCluster,
  options?: { readonly force?: boolean | undefined },
) =>
  Effect.gen(function* () {
    if (target.environmentId.length === 0) return () => false;
    const owners = yield* observeOwners(target.environmentId);
    if (owners === undefined) return () => false;
    if (options?.force === true) {
      return (groupId: string) => isStagedGroupOwned(owners, target.fqn, groupId, { force: true });
    }
    const ours = yield* ownPartial;
    return (groupId: string) => isStagedGroupOwned(owners, target.fqn, groupId, { ours });
  });

/** Pure filter backing {@link filterDeletableClusterGroups}. */
export const selectDeletableClusterGroups = (
  owners: OwnershipPartials | undefined,
  fqn: string,
  groupIds: ReadonlyArray<string>,
  options: {
    readonly ours?: string | undefined;
    readonly force?: boolean | undefined;
    readonly groupName?: string | undefined;
  } = {},
): ReadonlyArray<string> => {
  if (owners === undefined || groupIds.length === 0) return [];
  const groupNameAddress =
    options.groupName !== undefined && options.groupName.length > 0
      ? `group.${options.groupName}`
      : undefined;
  return groupIds.filter((groupId) => {
    const idAddr = idAddress("group", groupId);
    const ownMark = pendingGroupAddress(fqn, groupId);
    const pendingMarks = matchingPendingGroupMarks(owners, groupId);
    const checkedAddresses = [
      idAddr,
      ownMark,
      ...pendingMarks,
      ...(groupNameAddress !== undefined ? [groupNameAddress] : []),
    ];
    if (options.force === true) {
      return (
        checkAlchemyClaimed(owners, checkedAddresses, true, [idAddr, ...pendingMarks]) === undefined
      );
    }
    if (foreignOwner(owners, checkedAddresses, options.ours) !== undefined) return false;
    return pendingMarks.length === 0 || Object.hasOwn(owners, ownMark);
  });
};

/** Drops group ids owned by another partial when scanning unoccupied template groups. */
export const filterDeletableClusterGroups = Effect.fn(function* (
  target: OwnedCluster,
  groupIds: ReadonlyArray<string>,
  options?: { readonly force?: boolean | undefined; readonly groupName?: string | undefined },
) {
  if (target.environmentId.length === 0 || groupIds.length === 0) return [];
  const owners = yield* observeOwners(target.environmentId);
  if (owners === undefined) return [];
  const ours = options?.force === true ? undefined : yield* ownPartial;
  return selectDeletableClusterGroups(owners, target.fqn, groupIds, {
    ours,
    force: options?.force,
    groupName: options?.groupName,
  });
});

/** Verifies no cluster member, volume, or group is foreign-owned before deleting it. */
export const beforeDeleteCluster = (
  target: OwnedCluster,
  {
    members,
    groupIds,
  }: {
    readonly members: ReadonlyArray<OwnedTarget>;
    readonly groupIds: ReadonlyArray<string>;
  },
  { force }: { readonly force: boolean | undefined },
) =>
  assertNotForeignOwned(target.environmentId, clusterAddresses(target.fqn, members, groupIds), {
    force,
    requireClaim: false,
  });

/** Releases claims for deleted cluster members, volumes, and groups. */
export const releaseCluster = (
  target: OwnedCluster,
  {
    members,
    groupIds,
  }: {
    readonly members: ReadonlyArray<OwnedTarget>;
    readonly groupIds: ReadonlyArray<string>;
  },
  options?: { readonly force?: boolean | undefined },
) =>
  releaseIacOwnership(target.environmentId, clusterAddresses(target.fqn, members, groupIds), {
    force: options?.force,
  });

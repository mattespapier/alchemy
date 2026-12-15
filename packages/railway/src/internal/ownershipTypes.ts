import { AdoptPolicy, OwnedBySomeoneElse } from "alchemy/AdoptPolicy";
import { AlchemyContext } from "alchemy/AlchemyContext";
import { Stack } from "alchemy/Stack";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

export const ALCHEMY_PARTIAL_PREFIX = "alchemy-";
export const WHOLE_PROJECT = "*";

export const resourceFlags = (addresses: ReadonlyArray<string>) =>
  addresses
    .map(
      (address) =>
        `--resource ${/[\s"'\\$`]/.test(address) ? `'${address.replaceAll("'", "'\\''")}'` : address}`,
    )
    .join(" ");

/** Deterministic 8-hex FNV-1a digest for Railway partial and pending-claim names. */
export const shortHash = (value: string): string => {
  let hash = 0x811c9dc5;
  for (let index = 0; index < value.length; index++) {
    hash ^= value.charCodeAt(index);
    hash = Math.imul(hash, 0x01000193);
  }
  return (hash >>> 0).toString(16).padStart(8, "0");
};

/** The kinds of Railway object an ownership helper is asked about. */
export type OwnedKind =
  | "project"
  | "environment"
  | "service"
  | "volume"
  | "bucket"
  | "group"
  | "sharedVariable"
  | "privateNetwork"
  | "cloudAgent"
  | "sandbox"
  | "sandboxCheckpoint";

/** A Railway object by its name and, once Railway has given it one, its id. */
export interface OwnedObject {
  readonly name: string;
  readonly id?: string | undefined;
}

/** One Railway object, as a provider knows it at the point it asks. */
export interface OwnedTarget extends OwnedObject {
  readonly kind: OwnedKind;
  readonly environmentId: string;
  /** The project that holds the target, which a project or environment delete is judged by. */
  readonly projectId?: string | undefined;
  /** The resource that creates the target and, at its create, whether the user gave the name. */
  readonly creator?: { readonly fqn: string; readonly userGiven?: boolean | undefined } | undefined;
}

/** The engine's view of the reconcile that creates or updates a target. */
export interface ReconcileState {
  readonly output: object | undefined;
  readonly olds: unknown;
}

/** Live environment metadata carried through `listInOwnedProjects` so `Environment.list()` needs no extra query. */
export interface ListedEnvironment {
  readonly id: string;
  readonly name: string;
  readonly projectId: string;
  readonly isEphemeral: boolean;
}

/** How a `list()` judges the objects it finds in one project. */
export interface ListScope {
  /** The environments to search. */
  readonly environmentIds: ReadonlyArray<string>;
  /** Live environments matching {@link environmentIds}. */
  readonly environments: ReadonlyArray<ListedEnvironment>;
  /** Whether `object` is the stack's, in `environmentId` or, without it, in the project. */
  readonly owns: (kind: OwnedKind, object: OwnedObject, environmentId?: string) => boolean;
}

/** A managed database cluster, as the resource that converts or deletes it knows it. */
export interface OwnedCluster {
  readonly environmentId: string;
  readonly fqn: string;
}

/** The kinds of object whose claim is keyed by name and bound by {@link idAddress}. */
export type IdBoundKind = "service" | "volume" | "bucket" | "group";

/** An object's {@link idAddress} and the name addresses filed for it. */
export interface BoundClaim {
  readonly id: string;
  readonly addresses: ReadonlyArray<string>;
}

/**
 * Railway's IaC tool files a template database as `database.<name>` and any
 * other service as `service.<name>`.
 */
export const serviceAddresses = (name: string) => [`service.${name}`, `database.${name}`];

/**
 * The address that binds a stage's claim to one object: `<kind>Id.<id>`. A
 * name address (`service.<name>`) outlives a release that failed, and the next
 * object of that name would inherit it, so `list()` counts an object as
 * Alchemy's only by this one.
 */
export const idAddress = (kind: IdBoundKind, id: string) => `${kind}Id.${id}`;

/** {@link idAddress} of an id that may not be known yet: none until it is. */
export const idAddresses = (kind: IdBoundKind, id: string | undefined) =>
  id === undefined || id.length === 0 ? [] : [idAddress(kind, id)];

export const boundClaim = (
  kind: IdBoundKind,
  object: { readonly id: string; readonly name: string },
): BoundClaim => ({
  id: idAddress(kind, object.id),
  addresses:
    object.name.length === 0
      ? []
      : kind === "service"
        ? serviceAddresses(object.name)
        : [`${kind}.${object.name}`],
});

/** Whether resource `fqn` may take over what it finds: its `adopt()`, then the scope's, then `--adopt`. */
export const resolveAdopt = Effect.fn(function* (fqn: string) {
  const stack = yield* Stack;
  const adoptPolicyOpt = yield* Effect.serviceOption(AdoptPolicy);
  const adoptPolicy = Option.getOrUndefined(adoptPolicyOpt);
  const alchemyContext = yield* AlchemyContext;
  return stack.resources[fqn]?.Adopt ?? adoptPolicy ?? alchemyContext.adopt;
});

export const racedCreateAdvice = (service: boolean) =>
  service
    ? "A service name is shared by every environment of the project, so two " +
      "stages or environments cannot each create their own. Choose another name, " +
      "or leave `name` unset so Alchemy generates one per stage. If that service " +
      "already runs in this environment and should be Alchemy's, deploy again " +
      "with --adopt to take it over."
    : "Choose another name, or adopt it by deploying again with --adopt.";

/** Refuses a create whose name another Alchemy stage claimed first in the environment. */
export const refuseClaimedCreate = (
  target: { readonly kind: string; readonly name: string },
  owner: string,
) =>
  new OwnedBySomeoneElse({
    message:
      `Cannot create Railway ${target.kind} '${target.name}': another Alchemy stage ` +
      `(partial "${owner}") claimed that name in this environment first. ` +
      racedCreateAdvice(target.kind === "service"),
    physicalName: target.name,
  });

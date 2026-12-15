import * as Data from "effect/Data";
import {
  ALCHEMY_PARTIAL_PREFIX,
  resourceFlags,
  shortHash,
  WHOLE_PROJECT,
} from "./internal/ownershipTypes.ts";

const PARTIAL_MAX = 64;

const expandResourceAddress = (address: string): ReadonlyArray<string> => {
  const [kind, name = ""] = address.split(/\.(.*)/s);
  return kind === "service" || kind === "database"
    ? [`service.${name}`, `database.${name}`]
    : [address];
};

const displayKindOf = (address: string) => {
  const [kind = ""] = address.split(/\.(.*)/s);
  return kind.endsWith("Id") ? kind.slice(0, -2) : kind;
};

const serviceResourceFlags = (address: string, addresses?: ReadonlyArray<string>) => {
  const [, name = ""] = address.split(/\.(.*)/s);
  const input = addresses !== undefined && addresses.length > 0 ? addresses : [address];
  const expanded = [...new Set(input.flatMap(expandResourceAddress))];
  return {
    displayKind: displayKindOf(address),
    name,
    flags: resourceFlags(expanded),
  };
};

/**
 * Environment partial ownership map: resource address (`type.name`, such as
 * `service.api`) to the named partial that owns it, or `"*"` for whole-project
 * ownership.
 */
export type OwnershipPartials = Readonly<Record<string, string>>;

/** A live resource in an environment held by another partial. */
export interface EnvironmentHeldResource {
  /** Resource ownership address in `type.name` form (for example `service.api`). */
  readonly address: string;
  /** The named partial holding `address`, or `"*"` for whole-project ownership. */
  readonly ownerPartial: string;
}

/**
 * Deterministic named partial an Alchemy stage claims under:
 * `alchemy-<stack>-<stage>-<hash>`.
 *
 * Railway allows only `[a-zA-Z0-9._-]` in a partial name, up to 64 characters,
 * so other characters become `-` and long names are truncated before the
 * 8-character hash of the exact `[stack, stage]` pair.
 *
 * Do not name hand-authored `.railway/railway.ts` partials `alchemy-*`: Alchemy
 * treats every `alchemy-*` partial as an Alchemy stage, so `alchemy nuke`
 * includes its resources and force-releases its claims.
 *
 * Renaming a stack or stage computes a different partial name, so prior claims
 * appear as owned by another Alchemy stage until transferred or adopted with
 * `--adopt`.
 */
export const stagePartialName = (stack: string, stage: string): string => {
  const suffix = `-${shortHash(JSON.stringify([stack, stage]))}`;
  const name = `alchemy-${stack}-${stage}`.replace(/[^a-zA-Z0-9._-]+/g, "-");
  return `${name.slice(0, PARTIAL_MAX - suffix.length)}${suffix}`;
};

/**
 * Another partial (another Alchemy stage or a `.railway/railway.ts` authoring
 * file) owns this resource's address without an admitted adoption. Deploying a
 * new resource with `adopt(true)` or `--adopt` transfers named partial
 * ownership to this stage's partial; whole-project ownership (`"*"`) cannot be
 * transferred automatically and requires exporting a named partial first.
 */
export class OwnershipConflict extends Data.TaggedError("Railway.OwnershipConflict")<{
  environmentId: string;
  /** The first conflicting address, `type.name` (e.g. `service.api`). */
  address: string;
  /** All conflicting addresses held by `ownerPartial` on this resource. */
  addresses?: ReadonlyArray<string>;
  /** The partial that currently owns `address` (`"*"` for whole-project ownership). */
  ownerPartial: string;
  /** This Alchemy stage's partial. */
  currentPartial: string;
  /**
   * The refused resource when writing onto a service or volume another partial
   * owns (a Variable, TcpProxy, CustomDomain, ServiceDomain, Website.Cdn,
   * PrivateNetworkEndpoint, VolumeBackup, or attached Volume).
   */
  resourceType?: string;
}> {
  override get message(): string {
    const { displayKind, name, flags } = serviceResourceFlags(this.address, this.addresses);
    const whole = this.ownerPartial === WHOLE_PROJECT;
    const alchemy = this.ownerPartial.startsWith(ALCHEMY_PARTIAL_PREFIX);
    const head = whole
      ? `Railway ${displayKind} "${name}" is under whole-project ownership (from a .railway/railway.ts authoring file without a partial export), not owned by this Alchemy stage`
      : alchemy
        ? `Railway ${displayKind} "${name}" is owned by another Alchemy stage (named partial "${this.ownerPartial}"), not by this one`
        : `Railway ${displayKind} "${name}" is owned by named partial "${this.ownerPartial}" (a .railway/railway.ts authoring file), not by this Alchemy stage`;
    const handOver = whole
      ? `Railway cannot transfer whole-project ownership: give the authoring file a partial export (\`export const partial = "<name>"\`) and apply it, then run \`railway config partials transfer <name> ${this.currentPartial} ${flags}\` and deploy again`
      : `run \`railway config partials transfer ${this.ownerPartial} ${this.currentPartial} ${flags}\` and deploy again`;
    const named = alchemy
      ? ""
      : ` Alchemy claims ownership under a named partial, so every authoring file that targets this environment must export a partial.`;
    if (this.resourceType !== undefined) {
      return `${head}, so Alchemy will not set this ${this.resourceType} on it: that partial's next apply deletes or reverts what its file does not declare. To keep the ${displayKind} in that partial, declare what this ${this.resourceType} sets in the file, or keep it with \`preserve()\` or \`variables.ignore\` for a variable, then deploy the ${this.resourceType} with \`adopt(true)\` or \`--adopt\`. To hand the ${displayKind} to this stage, ${handOver}.${named}`;
    }
    return `${head}, so Alchemy will not change or delete it. To hand it to this stage, ${handOver}. To keep it in that partial, remove it from this stack.${named}`;
  }
}

/**
 * Another partial owns live resources in the environment, and Railway deletes
 * every resource of an environment when deleting the environment.
 */
export class EnvironmentInUse extends Data.TaggedError("Railway.EnvironmentInUse")<{
  environmentId: string;
  /** Each live resource another partial holds, by address (`service.api`). */
  held: ReadonlyArray<EnvironmentHeldResource>;
  /** This Alchemy stage's partial. */
  currentPartial: string;
}> {
  override get message(): string {
    const byOwner = new Map<string, string[]>();
    for (const { address, ownerPartial } of this.held) {
      byOwner.set(ownerPartial, [...(byOwner.get(ownerPartial) ?? []), address]);
    }
    const commands = [...byOwner].map(([ownerPartial, addresses]) => {
      const resources = resourceFlags(addresses);
      return ownerPartial === WHOLE_PROJECT
        ? `give the whole-project authoring file a partial export and apply it, then \`railway config partials release <name> ${resources}\``
        : `run \`railway config partials release ${ownerPartial} ${resources}\` (or \`railway config partials transfer ${ownerPartial} ${this.currentPartial} ${resources}\`)`;
    });
    const list = this.held
      .map(({ address, ownerPartial }) => `${address} (partial "${ownerPartial}")`)
      .join(", ");
    return `Railway environment ${this.environmentId} holds ${list}, owned by another partial rather than this Alchemy stage. Deleting the environment would delete them, so Alchemy will not delete it. To let Alchemy delete them with the environment, ${commands.join("; ")}, then destroy again. To keep them, keep the environment: give it \`RemovalPolicy.retain()\` and deploy before you destroy.`;
  }
}

/** Railway did not apply this stage's ownership claim ChangeSet. */
export class OwnershipClaimFailed extends Data.TaggedError("Railway.OwnershipClaimFailed")<{
  environmentId: string;
  currentPartial: string;
  addresses: ReadonlyArray<string>;
  status: string;
}> {
  override get message(): string {
    return `Railway answered "${this.status}" when Alchemy claimed ownership of ${this.addresses.join(", ")} under named partial "${this.currentPartial}".`;
  }
}

/**
 * `alchemy nuke` deletes only resources claimed by an Alchemy stage (any
 * `alchemy-*` partial), and this resource's address is unclaimed or held by a
 * non-Alchemy partial. Do not name hand-authored partials `alchemy-*`.
 */
export class ResourceNotClaimed extends Data.TaggedError("Railway.ResourceNotClaimed")<{
  environmentId: string;
  /** The first address another partial holds, or the first address when none is claimed. */
  address: string;
  /** The partial holding `address`, or `undefined` when no partial claims it. */
  ownerPartial: string | undefined;
  /**
   * The refused resource when writing onto a service or volume (a Variable,
   * TcpProxy, CustomDomain, ServiceDomain, Website.Cdn, PrivateNetworkEndpoint,
   * VolumeBackup, or Volume).
   */
  resourceType?: string;
}> {
  override get message(): string {
    const displayKind = displayKindOf(this.address);
    const holder =
      this.ownerPartial === undefined
        ? "no Alchemy partial claims it"
        : `it is claimed by partial "${this.ownerPartial}", not by an Alchemy stage`;
    const what =
      this.resourceType === undefined
        ? `Railway resource ${this.address}`
        : `the ${this.resourceType} on Railway ${displayKind} ${this.address}`;
    return `alchemy nuke will not delete ${what} in environment ${this.environmentId}: ${holder}.`;
  }
}

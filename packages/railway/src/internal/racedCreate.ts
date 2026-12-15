import { OwnedBySomeoneElse } from "alchemy/AdoptPolicy";
import * as Effect from "effect/Effect";
import {
  judgeRaced,
  type OwnedTarget,
  racedCreateAdvice,
  type ReconcileState,
  resolveAdopt,
} from "./ownershipClaims.ts";

/** Refuses a create that hit an existing object this stage cannot prove its own. */
export const refuseRacedCreate = (
  found: { readonly id: string },
  input: {
    readonly name: string;
    readonly resourceType: string;
    readonly logicalId: string;
    readonly service?: boolean;
  },
) =>
  new OwnedBySomeoneElse({
    message:
      `Cannot create ${input.resourceType} '${input.name}': Railway already holds ` +
      `one under that name (${found.id}) that this Alchemy stage did not create. ` +
      racedCreateAdvice(input.service ?? false),
    resourceType: input.resourceType,
    logicalId: input.logicalId,
    physicalName: input.name,
  });

/**
 * A create that hit an existing object continues when the object is provably
 * ours, as `read` would decide, or when the resource adopts an unowned object.
 * Anything else is refused.
 */
export const resolveRacedCreate = <A extends { readonly id: string }>(
  found: A,
  input: {
    readonly target: OwnedTarget;
    readonly generated: boolean;
    readonly resourceType: string;
    readonly logicalId: string;
    readonly projectId?: string;
    readonly reconcile?: ReconcileState;
  },
) =>
  Effect.gen(function* () {
    const fqn = input.target.creator?.fqn;
    const adopt = fqn !== undefined ? yield* resolveAdopt(fqn) : false;
    const owned = yield* judgeRaced(
      { ...input.target, id: input.target.id ?? found.id },
      {
        generated: input.generated,
        adopt,
        projectId: input.projectId,
        reconcile: input.reconcile,
      },
    );
    if (owned) return found;
    return yield* refuseRacedCreate(found, {
      name: input.target.name,
      resourceType: input.resourceType,
      logicalId: input.logicalId,
      service: input.target.kind === "service",
    });
  });

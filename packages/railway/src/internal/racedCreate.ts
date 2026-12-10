import { AdoptPolicy, OwnedBySomeoneElse } from "alchemy/AdoptPolicy";
import { AlchemyContext } from "alchemy/AlchemyContext";
import type { ProviderError } from "alchemy/Provider";
import { Stack } from "alchemy/Stack";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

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

/** Refuses a create that hit an existing object this stage cannot prove its own. */
export const refuseRacedCreate = (
  found: { readonly id: string },
  input: {
    readonly name: string;
    readonly resourceType: string;
    readonly logicalId: string;
    readonly projectId?: string;
  },
) =>
  new OwnedBySomeoneElse({
    message:
      `Cannot create ${input.resourceType} '${input.name}': Railway already holds ` +
      `one under that name (${found.id}) that this Alchemy stage did not create. ` +
      racedCreateAdvice(input.projectId !== undefined),
    resourceType: input.resourceType,
    logicalId: input.logicalId,
    physicalName: input.name,
  });

/**
 * A create that hit an existing object continues when the name was generated
 * for this stage or when the resource adopts. Anything else is refused.
 */
export const resolveRacedCreate = <A extends { readonly id: string }>(
  found: A,
  input: {
    readonly name: string;
    readonly fqn?: string;
    readonly generated: boolean;
    readonly resourceType: string;
    readonly logicalId: string;
    readonly projectId?: string;
  },
): Effect.Effect<A, ProviderError, AlchemyContext | Stack> =>
  Effect.gen(function* () {
    if (input.generated) return found;
    if (input.fqn !== undefined && (yield* resolveAdopt(input.fqn))) return found;
    return yield* refuseRacedCreate(found, {
      name: input.name,
      resourceType: input.resourceType,
      logicalId: input.logicalId,
      ...(input.projectId !== undefined ? { projectId: input.projectId } : {}),
    });
  });

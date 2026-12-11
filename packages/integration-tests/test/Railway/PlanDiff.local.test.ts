import * as Railway from "@alchemy.run/railway";
import { idOf, idPending, placementChanged } from "@alchemy.run/railway/GraphQL";
import { createRailwayName, optionalRailwayName } from "@alchemy.run/railway/Metadata";
import { describe, expect } from "@alchemy.run/test";
import * as Test from "@alchemy.run/test/Alchemy";
import * as Output from "alchemy/Output";
import { ResourceContext } from "alchemy/ResourceContext";
import * as Stack from "alchemy/Stack";
import { Stage } from "alchemy/Stage";
import { InMemoryService, State } from "alchemy/State";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

const TEST_STACK = "railway-plan-diff";
const TEST_STAGE = "unit";
const INSTANCE_ID = "852f6ec2e19b66589825efe14dca2971";

const freshState = Layer.effect(
  State,
  Effect.sync(() => InMemoryService({})),
);

const { test } = Test.make({
  providers: Railway.providers(),
  state: freshState,
});

describe(
  "Railway plan diff and offline guards",
  { tags: ["unit", "provider:railway", "local"] },
  () => {
    test(
      "idOf, idPending, and placementChanged read resolved stables on Output.ResourceExpr proxies",
      Effect.sync(() => {
        const raw = {
          LogicalId: "Env",
          Type: "Railway.Environment",
          Namespace: undefined,
          FQN: "Env",
        };
        // Widen the minimal runtime stub past ResourceLike's phantom Attributes, Provider, and Binding fields.
        const src = raw as unknown as ConstructorParameters<typeof Output.ResourceExpr>[0];
        const settled = new Output.ResourceExpr(src, {
          projectId: "proj-1",
          environmentId: "env-1",
        });
        const pending = new Output.ResourceExpr(src);

        expect(typeof settled).toBe("function");
        expect(idOf(settled, "projectId")).toBe("proj-1");
        expect(idOf(settled, "environmentId")).toBe("env-1");
        expect(idPending(settled, "projectId")).toBe(false);
        expect(idPending(settled, "environmentId")).toBe(false);
        expect(
          placementChanged(
            { project: settled, environment: settled },
            { projectId: "proj-1", environmentId: "env-1" },
          ),
        ).toBe(false);
        expect(
          placementChanged(
            { project: settled, environment: settled },
            { projectId: "proj-1", environmentId: "env-2" },
          ),
        ).toBe(true);

        expect(idOf(pending, "projectId")).toBeUndefined();
        expect(idOf(pending, "environmentId")).toBeUndefined();
        expect(idPending(pending, "projectId")).toBe(true);
        expect(idPending(pending, "environmentId")).toBe(true);
        expect(
          placementChanged(
            { project: pending, environment: pending },
            { projectId: "proj-1", environmentId: "env-1" },
          ),
        ).toBe(true);
      }),
    );

    test(
      "optionalRailwayName returns undefined outside ResourceContext (such as Nuke.destroy) and generates the physical name inside ResourceContext",
      Effect.gen(function* () {
        const outside = yield* optionalRailwayName("Db-ha");
        expect(outside).toBeUndefined();

        const provideResource = <A, E>(
          eff: Effect.Effect<A, E, ResourceContext | Stack.Stack | Stage>,
        ) =>
          eff.pipe(
            Effect.provideService(Stage, TEST_STAGE),
            Effect.provideService(Stack.Stack, {
              name: TEST_STACK,
              stage: TEST_STAGE,
              resources: {},
              bindings: {},
              actions: {},
            }),
            Effect.provideService(ResourceContext, {
              logicalId: "Db",
              fqn: "Db",
              instanceId: INSTANCE_ID,
              type: "Railway.Postgres",
            }),
          );
        const inside = yield* provideResource(optionalRailwayName("Db-ha"));
        const expected = yield* provideResource(createRailwayName("Db-ha"));
        expect(inside).toBe(expected);
      }),
    );
  },
);

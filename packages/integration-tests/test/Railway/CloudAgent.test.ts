import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import * as Provider from "alchemy/Provider";
import * as Effect from "effect/Effect";
import { MinimumLogLevel } from "effect/References";
import { testName } from "../names.ts";
import { deleteAgent, listLive, waitUntilAgentGone } from "./cloudAgentQueries.ts";
import { makeRailwayPartitionTest } from "./railwayTest.ts";

const { partition: sharedPartition, inPartition } = makeRailwayPartitionTest(
  { providers: Railway.providers() },
  "CloudAgent",
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const entitled = !!process.env.RAILWAY_TEST_CLOUD_AGENT;

// Cloud agents need Priority Boarding; without it the workspace refuses the agent with one typed tag.
inPartition.skipIf(entitled)(
  "a workspace without Priority Boarding refuses a CloudAgent with RailwayForbidden",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const refused = yield* stack
        .deploy(
          Effect.gen(function* () {
            const { environment } = yield* sharedPartition;
            return yield* Railway.CloudAgent("Coder", { environment });
          }),
        )
        .pipe(Effect.flip);
      expect(refused._tag).toEqual("RailwayForbidden");
      yield* stack.destroy();
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:cloudagent",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 120_000,
  },
);

const agentProgram = (props: { name: string; variables?: Record<string, string> }) =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const agent = yield* Railway.CloudAgent("Coder", { environment, ...props });
    return { project, environment, agent };
  });

// Runs only where RAILWAY_TEST_CLOUD_AGENT says the workspace has Priority Boarding.
inPartition.skipIf(!entitled)(
  "create, list, rename and replace on variables, then delete a cloud agent",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const name = testName("coder");
      const created = yield* stack.deploy(agentProgram({ name, variables: { A: "1" } }));

      expect(created.agent.name).toEqual(name);
      expect(created.agent.environmentId).toEqual(created.environment.environmentId);
      expect(created.agent.projectId).toEqual(created.project.projectId);
      expect(created.agent.createdAt).toEqual(expect.any(String));

      const listed = yield* listLive(created.environment.environmentId);
      const fetched = listed.find((agent) => agent.id === created.agent.cloudAgentId);
      expect(fetched?.name).toEqual(name);

      const renamed = yield* stack.deploy(
        agentProgram({ name: `${name}-b`, variables: { A: "1" } }),
      );
      expect(renamed.agent.cloudAgentId).not.toEqual(created.agent.cloudAgentId);
      expect(
        yield* waitUntilAgentGone(created.environment.environmentId, created.agent.cloudAgentId),
      ).toEqual("gone");

      const revalued = yield* stack.deploy(
        agentProgram({ name: `${name}-b`, variables: { A: "2" } }),
      );
      expect(revalued.agent.cloudAgentId).not.toEqual(renamed.agent.cloudAgentId);
      expect(
        yield* waitUntilAgentGone(renamed.environment.environmentId, renamed.agent.cloudAgentId),
      ).toEqual("gone");

      yield* deleteAgent(revalued.agent.cloudAgentId);
      expect(
        yield* waitUntilAgentGone(revalued.environment.environmentId, revalued.agent.cloudAgentId),
      ).toEqual("gone");

      yield* stack.destroy();
      expect(
        yield* waitUntilAgentGone(revalued.environment.environmentId, revalued.agent.cloudAgentId),
      ).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:cloudagent",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 240_000,
  },
);

// Runs only where RAILWAY_TEST_CLOUD_AGENT says the workspace has Priority Boarding.
inPartition.skipIf(!entitled)(
  "create, list, and delete a cloud agent",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const agent = yield* Railway.CloudAgent("Coder", { environment });
          return { project, environment, agent };
        }),
      );

      expect(created.agent.cloudAgentId).toEqual(expect.any(String));
      expect(created.agent.cloudAgentId.length).toBeGreaterThan(0);
      expect(created.agent.environmentId).toEqual(created.environment.environmentId);
      expect(created.agent.projectId).toEqual(created.project.projectId);
      expect(created.agent.name).toEqual(expect.any(String));
      expect(created.agent.name.length).toBeGreaterThan(0);
      expect(created.agent.name.length).toBeLessThanOrEqual(32);
      expect(created.agent.name).toMatch(/^[a-z][a-z0-9-]*$/);
      expect(created.agent.createdAt).toEqual(expect.any(String));
      expect(created.agent.status).toEqual(expect.any(String));
      expect(
        ["CRASHED", "DELETING", "FAILED", "RUNNING", "SLEEPING", "STARTING"].includes(
          created.agent.status,
        ),
      ).toEqual(true);

      const listed = yield* listLive(created.environment.environmentId);
      const fetched = listed.find((agent) => agent.id === created.agent.cloudAgentId);
      expect(fetched).toBeDefined();
      expect(fetched?.name).toEqual(created.agent.name);
      expect(fetched?.environmentId).toEqual(created.environment.environmentId);
      expect(fetched?.projectId).toEqual(created.project.projectId);

      const provider = yield* Provider.findProvider(Railway.CloudAgent);
      const fromProvider = yield* provider.list();
      const found = fromProvider.find((agent) => agent.cloudAgentId === created.agent.cloudAgentId);
      expect(found).toBeDefined();
      expect(found?.name).toEqual(created.agent.name);
      expect(found?.environmentId).toEqual(created.environment.environmentId);

      yield* stack.destroy();

      const agentGone = yield* waitUntilAgentGone(
        created.environment.environmentId,
        created.agent.cloudAgentId,
      );
      expect(agentGone).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:cloudagent",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 120_000,
  },
);

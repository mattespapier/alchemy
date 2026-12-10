import * as Railway from "@alchemy.run/railway";
import { resolveWorkspace } from "@alchemy.run/railway/Environment";
import { createProject } from "@alchemy.run/railway/Project";
import { waitOutEnvironmentCreateRateLimit } from "@alchemy.run/railway/transient";
import { assert, expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwaySdk } from "@distilled.cloud/railway";
import * as Drift from "alchemy/Drift";
import * as Provider from "alchemy/Provider";
import * as Effect from "effect/Effect";
import { MinimumLogLevel } from "effect/References";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import { testName } from "../names.ts";
import { expectFound } from "./lookup.ts";
import { deleteProject, readProjectDeletedAt } from "./projectQueries.ts";
import { makeRailwayTest } from "./railwayTest.ts";
import { suiteProject } from "./suiteProject.ts";

const { test } = makeRailwayTest({ providers: Railway.providers() });

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const readEnvironment = Query.fn((id: string, projectId: string) => {
  const env = RailwaySdk.environment({ id, projectId });
  return {
    id: env.id,
    name: env.name,
    projectId: env.projectId,
    isEphemeral: env.isEphemeral,
    deletedAt: env.deletedAt,
  };
});

const readEnvironmentDeletedAt = Query.fn((id: string, projectId: string) => ({
  deletedAt: RailwaySdk.environment({ id, projectId }).deletedAt,
}));

const projectGone = (projectId: string) =>
  readProjectDeletedAt(projectId).pipe(
    Effect.map((project) => project.deletedAt != null),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
  );

const waitUntilEnvGone = (environmentId: string, projectId: string) =>
  readEnvironmentDeletedAt(environmentId, projectId).pipe(
    Effect.map((env) => (env.deletedAt != null ? ("gone" as const) : ("found" as const))),
    Effect.catchTags({
      RailwayNotFound: () => Effect.succeed("gone" as const),
      // Railway answers Not Authorized when reading an environment whose parent project was deleted.
      RailwayForbidden: (error) =>
        projectGone(projectId).pipe(
          Effect.flatMap((gone) => (gone ? Effect.succeed("gone" as const) : Effect.fail(error))),
        ),
    }),
    Effect.repeat({
      schedule: Schedule.spaced("1 second"),
      until: (status) => status === "gone",
      times: 10,
    }),
  );

test.provider(
  "create, update, list, and delete an extra environment",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const project = yield* suiteProject;
          const environment = yield* Railway.Environment("Staging", { project });
          return { project, environment };
        }),
      );
      yield* expectFound(
        Railway.Environment.lookup({
          projectId: created.environment.projectId,
          environmentId: created.environment.environmentId,
        }),
        created.environment,
      );

      expect(created.project.projectId).toEqual(expect.any(String));
      expect(created.project.environmentId).toEqual(expect.any(String));
      expect(created.environment.environmentId).toEqual(expect.any(String));
      expect(created.environment.environmentId.length).toBeGreaterThan(0);
      expect(created.environment.environmentId).not.toEqual(created.project.environmentId);
      expect(created.environment.projectId).toEqual(created.project.projectId);
      expect(created.environment.name).toEqual(expect.any(String));
      expect(created.environment.name.length).toBeGreaterThan(0);
      expect(created.environment.name.length).toBeLessThanOrEqual(32);
      expect(created.environment.name).toMatch(/^[a-z][a-z0-9-]*$/);
      expect(created.environment.isEphemeral).toEqual(false);
      expect(created.environment.url).toEqual(
        `https://railway.com/project/${created.project.projectId}?environmentId=${created.environment.environmentId}`,
      );

      const fetched = yield* readEnvironment(
        created.environment.environmentId,
        created.project.projectId,
      );
      expect(fetched.id).toEqual(created.environment.environmentId);
      expect(fetched.name).toEqual(created.environment.name);
      expect(fetched.projectId).toEqual(created.project.projectId);
      expect(fetched.deletedAt).toBeNull();

      const production = yield* readEnvironment(
        created.project.environmentId,
        created.project.projectId,
      );
      expect(production.id).toEqual(created.project.environmentId);
      expect(production.deletedAt).toBeNull();

      const provider = yield* Provider.findProvider(Railway.Environment);
      const listed = yield* provider.list();
      const found = listed.find((env) => env.environmentId === created.environment.environmentId);
      assert(found !== undefined);
      expect(found.name).toEqual(created.environment.name);
      expect(found.projectId).toEqual(created.project.projectId);
      expect(
        listed.find((env) => env.environmentId === created.project.environmentId),
      ).toBeUndefined();

      const nextName =
        created.environment.name.slice(0, -1) +
        (created.environment.name.endsWith("z") ? "y" : "z");

      const updated = yield* stack.deploy(
        Effect.gen(function* () {
          const project = yield* suiteProject;
          const environment = yield* Railway.Environment("Staging", { project, name: nextName });
          return { project, environment };
        }),
      );

      expect(updated.project.projectId).toEqual(created.project.projectId);
      expect(updated.environment.environmentId).toEqual(created.environment.environmentId);
      expect(updated.environment.name).toEqual(nextName);
      expect(updated.environment.projectId).toEqual(created.project.projectId);
      expect(updated.environment.environmentId).not.toEqual(updated.project.environmentId);

      const fetchedUpdate = yield* readEnvironment(
        updated.environment.environmentId,
        updated.project.projectId,
      );
      expect(fetchedUpdate.id).toEqual(updated.environment.environmentId);
      expect(fetchedUpdate.name).toEqual(nextName);

      yield* stack.destroy();

      const envGone = yield* waitUntilEnvGone(
        created.environment.environmentId,
        created.environment.projectId,
      );
      expect(envGone).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 240_000,
  },
);

// A name a person might give, not the shape Alchemy generates.
const HAND_PROJECT = testName("hand-env-host");

const handMadeProject = Effect.acquireRelease(
  resolveWorkspace().pipe(
    Effect.flatMap((workspace) => createProject({ name: HAND_PROJECT, workspaceId: workspace.id })),
  ),
  (project) =>
    deleteProject(project.id).pipe(
      Effect.catchTag("RailwayNotFound", () => Effect.void),
      Effect.orDie,
    ),
);

// The environment's generated name is its only mark, so no claim makes list() walk the project.
test.provider(
  "list returns an environment Alchemy created in a project a person named",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const hand = yield* handMadeProject;
      const primary = hand.primaryEnvironmentId ?? hand.baseEnvironmentId;
      assert(primary != null);

      const deployed = yield* stack.deploy(
        Effect.gen(function* () {
          return yield* Railway.Environment("Hosted", {
            project: { projectId: hand.id, environmentId: primary },
          });
        }),
      );
      const provider = yield* Provider.findProvider(Railway.Environment);
      const listed = (yield* provider.list()).map((row) => row.environmentId);
      expect(listed).toContain(deployed.environmentId);
      expect(listed).not.toContain(primary);

      yield* stack.destroy();
      expect(yield* waitUntilEnvGone(deployed.environmentId, deployed.projectId)).toEqual("gone");
    }).pipe(Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "live",
    ],
    // A project and an environment create each pass Railway's one-per-30-seconds create gate.
    timeout: 240_000,
  },
);

test.provider(
  "create and delete a PR preview environment",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const preview = yield* stack.deploy(
        Effect.gen(function* () {
          const project = yield* suiteProject;
          return yield* Railway.Environment("Preview", { project, ephemeral: true });
        }),
      );

      expect(preview.isEphemeral).toEqual(true);

      const fetched = yield* readEnvironment(preview.environmentId, preview.projectId);
      expect(fetched.isEphemeral).toEqual(true);

      yield* stack.destroy();

      expect(yield* waitUntilEnvGone(preview.environmentId, preview.projectId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 240_000,
  },
);

const createEnvironment = Query.fn((projectId: string, name: string) => ({
  id: RailwaySdk.environmentCreate({ input: { projectId, name } }).id,
}));

const deleteEnvironment = Query.fn((id: string) => RailwaySdk.environmentDelete({ id }));

const createTwinEnvironment = (projectId: string, name: string) =>
  Effect.acquireRelease(
    // Other files create environments at the same time, so go through the provider's create gate.
    waitOutEnvironmentCreateRateLimit(createEnvironment(projectId, name)),
    // A swallowed delete error leaks the twin.
    (environment) =>
      deleteEnvironment(environment.id).pipe(
        Effect.retry({
          while: (error) => error._tag === "RailwayRateLimited",
          schedule: Schedule.spaced("10 seconds"),
          times: 6,
        }),
        Effect.catchTag("RailwayNotFound", () => Effect.void),
        Effect.andThen(waitUntilEnvGone(environment.id, projectId)),
        Effect.flatMap((status) =>
          status === "gone" ? Effect.void : Effect.die(`twin ${environment.id} is still listed`),
        ),
        Effect.orDie,
      ),
  );

test.provider(
  "drift reports an environment deleted out of band as missing, not its hand-made twin",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const deployed = yield* stack.deploy(
        Effect.gen(function* () {
          const project = yield* suiteProject;
          return yield* Railway.Environment("Twin", { project });
        }),
      );
      yield* deleteEnvironment(deployed.environmentId);
      const deletedGone = yield* waitUntilEnvGone(deployed.environmentId, deployed.projectId);
      expect(deletedGone).toEqual("gone");

      const twin = yield* createTwinEnvironment(deployed.projectId, deployed.name);
      expect(twin.id).not.toEqual(deployed.environmentId);

      // Falling back to a name lookup would read the twin as the deployed environment.
      const detected = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(detected.resources.Twin).toMatchObject({
        action: "missing",
        resourceType: "Railway.Environment",
      });

      // An unchanged redeploy plans a noop without reading the cloud, so force it through reconcile.
      const redeployed = yield* Effect.result(
        stack.deploy(
          Effect.gen(function* () {
            const project = yield* suiteProject;
            return yield* Railway.Environment("Twin", { project });
          }),
          { force: true },
        ),
      );
      expect(Result.isFailure(redeployed)).toBe(true);
      if (Result.isFailure(redeployed)) {
        expect(redeployed.failure).toMatchObject({
          _tag: "Railway.EnvironmentNameTaken",
          environmentName: deployed.name,
          projectId: deployed.projectId,
          environmentId: twin.id,
        });
      }
      const twinAfter = yield* readEnvironment(twin.id, deployed.projectId);
      expect(twinAfter).toMatchObject({ id: twin.id, name: deployed.name, deletedAt: null });

      yield* stack.destroy();
    }).pipe(Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 300_000,
  },
);

// The host project stays declared in both deploys so its delete never races the move.
const movingEnvironment = (host: "suite" | "owned") =>
  Effect.gen(function* () {
    const owned = yield* Railway.Project("EnvHost");
    const project = host === "suite" ? yield* suiteProject : owned;
    const environment = yield* Railway.Environment("Moving", { project });
    return { owned, environment };
  });

test.provider(
  "an Environment moved to another project is replaced there and removed from the first",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const before = yield* stack.deploy(movingEnvironment("suite"));
      const after = yield* stack.deploy(movingEnvironment("owned"));
      expect(after.environment.projectId).toEqual(after.owned.projectId);
      expect(after.environment.environmentId).not.toEqual(before.environment.environmentId);
      const moved = yield* readEnvironment(
        after.environment.environmentId,
        after.environment.projectId,
      );
      expect(moved).toMatchObject({ id: after.environment.environmentId, deletedAt: null });
      expect(
        yield* waitUntilEnvGone(before.environment.environmentId, before.environment.projectId),
      ).toEqual("gone");

      yield* stack.destroy();
      expect(
        yield* waitUntilEnvGone(after.environment.environmentId, after.environment.projectId),
      ).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 300_000,
  },
);

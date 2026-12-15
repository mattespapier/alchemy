import * as Railway from "@alchemy.run/railway";
import { resolveWorkspace } from "@alchemy.run/railway/Environment";
import { createProject } from "@alchemy.run/railway/Project";
import { waitOutEnvironmentCreateRateLimit } from "@alchemy.run/railway/transient";
import { assert, expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Nuke from "alchemy/Nuke";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import { stageSuffix, testName } from "../../names.ts";
import { listedIds, nukeContext } from "../nukeQueries.ts";
import { makeRailwayTest } from "../railwayTest.ts";

const { test } = makeRailwayTest({ providers: Railway.providers() });

// Each case deploys its own project and scans the whole workspace.
const fast = !!process.env.FAST;

const tags = (...kinds: ReadonlyArray<string>) => [
  "provider:railway",
  ...kinds.map((kind) => `provider:railway:${kind}`),
  "live",
];

const createEnvironment = Query.fn((projectId: string, name: string) => ({
  id: RailwayApi.environmentCreate({ input: { projectId, name } }).id,
}));

const deleteProject = Query.fn((id: string) => RailwayApi.projectDelete({ id }));

// Names a person might give, not the shape Alchemy generates.
const HAND_PROJECT = `hand-scan-${stageSuffix()}`;
const HAND_ENVIRONMENT = `hand-env-${stageSuffix()}`;

// Holding nothing proves nothing for an environment a person named.
test.provider.skipIf(fast)(
  "nuke leaves out an empty environment named by hand, in a project an Alchemy claim makes it walk",
  (stack) => {
    let handProjectId: string | undefined;
    return Effect.gen(function* () {
      yield* stack.destroy();
      const workspace = yield* resolveWorkspace();
      const hand = yield* createProject({ name: HAND_PROJECT, workspaceId: workspace.id });
      handProjectId = hand.id;
      const handPrimary = hand.primaryEnvironmentId ?? hand.baseEnvironmentId;
      assert(handPrimary != null);
      // An Alchemy claim makes child list()s walk the project a person named.
      yield* stack.deploy(
        Railway.Service("Claimed", {
          project: { projectId: hand.id, environmentId: handPrimary },
          image: "nginx:alpine",
          publicDomain: false,
        }),
      );
      const { id: handEnvironmentId } = yield* waitOutEnvironmentCreateRateLimit(
        createEnvironment(hand.id, HAND_ENVIRONMENT),
      );

      const { environments } = yield* listedIds;
      expect(environments).not.toContain(handEnvironmentId);

      yield* stack.destroy();
    }).pipe(
      Effect.ensuring(stack.destroy().pipe(Effect.ignore)),
      Effect.ensuring(
        Effect.suspend(() =>
          handProjectId === undefined ? Effect.void : deleteProject(handProjectId),
        ).pipe(Effect.orDie),
      ),
    );
  },
  // Two creates pass Railway's one-per-30-seconds create gate, each possibly behind another file's.
  { tags: tags("project", "projectenvironment", "service"), timeout: 240_000 },
);

const readPartials = Query.fn((id: string) => ({
  iacPartials: RailwayApi.environment({ id }).iacPartials,
}));

const partials = (environmentId: string) =>
  readPartials(environmentId).pipe(Effect.map((env) => env.iacPartials ?? {}));

// Nuke deletes under a placeholder stage, so the claim it must release is the deploying stage's.
test.provider(
  "nuke releases the claim of the stage that deployed the service it deletes",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { api } = yield* stack.deploy(
        Effect.gen(function* () {
          const project = yield* Railway.Project("Released");
          return {
            api: yield* Railway.Service("Claimed", {
              project,
              image: "nginx:alpine",
              publicDomain: false,
            }),
          };
        }),
      );
      const address = `service.${api.name}`;
      expect((yield* partials(api.environmentId))[address]).toMatch(/^alchemy-/);

      const context = yield* nukeContext;
      const found = yield* Nuke.list({ context, mode: "live", include: ["Railway.Service"] });
      const targets = found.resources.filter(
        (target) => target.attributes.serviceId === api.serviceId,
      );
      expect(targets).toHaveLength(1);
      const result = yield* Nuke.destroy({
        targets,
        context,
        strategy: { type: "independent", retries: 0 },
      });
      expect(result.failed.map(({ failure }) => failure.message)).toEqual([]);
      expect(result.deleted).toHaveLength(1);

      const left = yield* partials(api.environmentId);
      expect({ service: left[address], database: left[`database.${api.name}`] }).toEqual({
        service: undefined,
        database: undefined,
      });

      yield* stack.destroy();
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore))),
  { tags: tags("project", "service"), timeout: 240_000 },
);

const createBucket = Query.fn((projectId: string, name: string) => ({
  id: RailwayApi.bucketCreate({ input: { projectId, name } }).id,
}));

const addBucketInstance = Query.fn((environmentId: string, bucketId: string) =>
  RailwayApi.environmentPatchCommit({
    environmentId,
    commitMessage: "Alchemy test: unclaimed bucket",
    patch: { buckets: { [bucketId]: { region: "sjc", isCreated: true } } },
  }),
);

const readEnvironmentConfig = Query.fn((id: string, projectId: string) => ({
  config: RailwayApi.environment({ id, projectId }).config,
}));

const holdsBucket = (environmentId: string, projectId: string, bucketId: string) =>
  readEnvironmentConfig(environmentId, projectId).pipe(
    Effect.map(({ config }) => {
      const buckets =
        config !== null && typeof config === "object" && !Array.isArray(config)
          ? (config as { buckets?: Record<string, { isDeleted?: boolean | null } | null> }).buckets
          : undefined;
      const row = buckets?.[bucketId];
      return row != null && row.isDeleted !== true;
    }),
    Effect.repeat({ schedule: Schedule.spaced("2 seconds"), until: (held) => held, times: 10 }),
  );

// A generated name lets nuke take an empty project, but not one holding a bucket nobody claims.
test.provider.skipIf(fast)(
  "nuke leaves out a project Alchemy named once it holds an unclaimed bucket",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const project = yield* stack.deploy(Railway.Project("Shelf"));

      const listed = listedIds.pipe(
        Effect.map(({ projects }) => projects.includes(project.projectId)),
      );
      expect(yield* listed).toBe(true);

      // Removed with the project by the destroy below.
      const { id: bucketId } = yield* createBucket(project.projectId, testName("hand-bkt"));
      yield* addBucketInstance(project.environmentId, bucketId);
      expect(yield* holdsBucket(project.environmentId, project.projectId, bucketId)).toBe(true);
      expect(yield* listed).toBe(false);

      yield* stack.destroy();
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore))),
  { tags: tags("bucket", "project"), timeout: 120_000 },
);

// Coordinated nuke lists Postgres, its backing Service, its Volume, and its Environment together:
// children must finish before the Environment and overlapping deletes must succeed once gone.
test.provider(
  "coordinated nuke deletes overlapping Postgres, Service, Volume, and Environment targets cleanly",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { project, environment, db } = yield* stack.deploy(
        Effect.gen(function* () {
          const project = yield* Railway.Project("Overlap");
          const environment = yield* Railway.Environment("Preview", { project });
          const db = yield* Railway.Postgres("Db", { project, environment });
          return { project, environment, db };
        }),
      );

      const context = yield* nukeContext;
      const found = yield* Nuke.list({
        context,
        mode: "live",
        include: ["Railway.Postgres", "Railway.Service", "Railway.Volume", "Railway.Environment"],
      });
      const targets = found.resources.filter((target) => {
        if (target.attributes.projectId !== project.projectId) return false;
        switch (target.providerId) {
          case "Railway.Postgres":
          case "Railway.Service":
            return target.attributes.serviceId === db.serviceId;
          case "Railway.Volume":
            return target.attributes.volumeId === db.volumeId;
          case "Railway.Environment":
            return target.attributes.environmentId === environment.environmentId;
          default:
            return false;
        }
      });
      expect(targets.map((target) => target.providerId).sort()).toEqual([
        "Railway.Environment",
        "Railway.Postgres",
        "Railway.Service",
        "Railway.Volume",
      ]);

      const result = yield* Nuke.destroy({
        targets,
        context,
        strategy: { type: "coordinated" },
      });
      expect(result.failed.map(({ failure }) => failure.message)).toEqual([]);
      expect(result.deleted).toHaveLength(targets.length);

      yield* stack.destroy();
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore))),
  // Project + Environment create pass Railway's environment create gate, plus Postgres boot and coordinated nuke.
  {
    tags: tags("project", "projectenvironment", "postgres", "service", "volume"),
    timeout: 300_000,
  },
);

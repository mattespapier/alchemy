import * as Railway from "@alchemy.run/railway";
import { RailwayAuth } from "@alchemy.run/railway/AuthProvider";
import { fromAuthProvider } from "@alchemy.run/railway/Credentials";
import { resolveWorkspace } from "@alchemy.run/railway/Environment";
import { createProject } from "@alchemy.run/railway/Project";
import { assert, expect } from "@alchemy.run/test";
import * as Test from "@alchemy.run/test/Alchemy";
import { Query } from "@distilled.cloud/core/query";
import { GraphQLLive, Railway as RailwaySdk } from "@distilled.cloud/railway";
import * as Drift from "alchemy/Drift";
import * as Provider from "alchemy/Provider";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import { stageSuffix, testName } from "../names.ts";
import { railwayApi } from "./limit.ts";
import { expectFound } from "./lookup.ts";
import { deleteProject, readProjectDeletedAt, waitUntilGone } from "./projectQueries.ts";
import { makeRailwayTest } from "./railwayTest.ts";
import { readService, readServiceVariables } from "./serviceQueries.ts";
import { providersWith, railwayWith } from "./tokenProviders.ts";

const { test, beforeAll, afterAll } = makeRailwayTest({ providers: Railway.providers() });

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const readProject = Query.fn((id: string) => {
  const project = RailwaySdk.project({ id });
  return {
    id: project.id,
    name: project.name,
    description: project.description,
    workspaceId: project.workspaceId,
  };
});

const readEnvironmentName = Query.fn((id: string, projectId: string) => ({
  name: RailwaySdk.environment({ id, projectId }).name,
}));

test.provider(
  "create, update, list, and delete a project",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          return yield* Railway.Project("Site", {
            description: "v1",
            defaultEnvironmentName: "primary",
          });
        }),
      );
      yield* expectFound(Railway.Project.lookup({ projectId: created.projectId }), created);

      expect(created.projectId).toEqual(expect.any(String));
      expect(created.projectId.length).toBeGreaterThan(0);
      expect(created.name).toEqual(expect.any(String));
      expect(created.name.length).toBeGreaterThan(0);
      expect(created.name.length).toBeLessThanOrEqual(32);
      expect(created.name).toMatch(/^[a-z][a-z0-9-]*$/);
      expect(created.workspaceId).toEqual(expect.any(String));
      expect(created.workspaceId.length).toBeGreaterThan(0);
      expect(created.environmentId).toEqual(expect.any(String));
      expect(created.environmentId.length).toBeGreaterThan(0);
      expect(created.url).toEqual(`https://railway.com/project/${created.projectId}`);

      const fetched = yield* readProject(created.projectId);
      expect(fetched.id).toEqual(created.projectId);
      expect(fetched.name).toEqual(created.name);
      expect(fetched.description).toEqual("v1");
      expect(fetched.workspaceId).toEqual(created.workspaceId);
      const environment = yield* readEnvironmentName(created.environmentId, created.projectId);
      expect(environment.name).toEqual("primary");

      const provider = yield* Provider.findProvider(Railway.Project);
      const listed = yield* provider.list();
      const found = listed.find((project) => project.projectId === created.projectId);
      assert(found !== undefined);
      expect(found.name).toEqual(created.name);
      expect(found.url).toEqual(created.url);
      expect(found.environmentId).toEqual(created.environmentId);

      const nextName = created.name.slice(0, -1) + (created.name.endsWith("z") ? "y" : "z");

      const updated = yield* stack.deploy(
        Effect.gen(function* () {
          return yield* Railway.Project("Site", { name: nextName, description: "v2" });
        }),
      );

      expect(updated.projectId).toEqual(created.projectId);
      expect(updated.name).toEqual(nextName);
      expect(updated.workspaceId).toEqual(created.workspaceId);
      expect(updated.environmentId).toEqual(created.environmentId);
      expect(updated.url).toEqual(created.url);

      const fetchedUpdate = yield* readProject(updated.projectId);
      expect(fetchedUpdate.id).toEqual(updated.projectId);
      expect(fetchedUpdate.name).toEqual(nextName);
      expect(fetchedUpdate.description).toEqual("v2");

      yield* stack.deploy(
        Effect.gen(function* () {
          return yield* Railway.Project("Site", { name: nextName });
        }),
      );
      expect((yield* readProject(updated.projectId)).description ?? "").toEqual("");

      yield* stack.destroy();

      const gone = yield* waitUntilGone(created.projectId);
      expect(gone).toEqual("gone");
    }).pipe(logLevel),
  { tags: ["provider:railway", "provider:railway:project", "live"], timeout: 120_000 },
);

const renameProject = Query.fn((id: string, name: string) => {
  const project = RailwaySdk.projectUpdate({ id, input: { name } });
  return { id: project.id, name: project.name };
});

const whileRateLimited = {
  while: (error: { readonly _tag: string }) => error._tag === "RailwayRateLimited",
  schedule: Schedule.spaced("10 seconds"),
  times: 6,
};

// Made before the drift case and renamed into its twin there, so the case makes two
// project creates behind Railway's 30 s create gate instead of three.
const distilled = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.provide(Layer.merge(GraphQLLive, fromAuthProvider().pipe(Layer.provide(RailwayAuth)))),
  );

const spareProject = beforeAll(
  distilled(
    resolveWorkspace().pipe(
      Effect.flatMap((workspace) =>
        createProject({ name: testName("drift-spare"), workspaceId: workspace.id }),
      ),
    ),
  ),
);

// A swallowed delete error leaks the twin.
afterAll(
  spareProject.pipe(
    Effect.flatMap((project) =>
      distilled(
        deleteProject(project.id).pipe(
          Effect.retry(whileRateLimited),
          Effect.catchTag("RailwayNotFound", () => Effect.void),
          Effect.andThen(waitUntilGone(project.id)),
          Effect.flatMap((status) =>
            status === "gone"
              ? Effect.void
              : Effect.die(`spare project ${project.id} is still listed`),
          ),
        ),
      ),
    ),
  ),
);

test.provider(
  "drift reports a project deleted out of band as missing, not its hand-made twin",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const deployed = yield* stack.deploy(Railway.Project("Twin"));
      yield* deleteProject(deployed.projectId);
      const deletedGone = yield* waitUntilGone(deployed.projectId);
      expect(deletedGone).toEqual("gone");

      const spare = yield* spareProject;
      const twin = yield* renameProject(spare.id, deployed.name);
      expect(twin.id).not.toEqual(deployed.projectId);

      // Falling back to a name lookup would read the twin as the deployed project.
      const detected = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(detected.resources.Twin).toMatchObject({
        action: "missing",
        resourceType: "Railway.Project",
      });

      // An unchanged redeploy plans a noop without reading the cloud, so force it through reconcile.
      const redeployed = yield* stack.deploy(Railway.Project("Twin"), { force: true });
      expect(redeployed.projectId).not.toEqual(deployed.projectId);
      expect(redeployed.projectId).not.toEqual(twin.id);
      const twinAfter = yield* readProject(twin.id);
      expect(twinAfter).toMatchObject({ id: twin.id, name: twin.name });
      const twinDeletedAt = yield* readProjectDeletedAt(twin.id);
      expect(twinDeletedAt.deletedAt).toBeNull();

      yield* stack.destroy();
    }).pipe(logLevel),
  { tags: ["provider:railway", "provider:railway:project", "live"], timeout: 300_000 },
);

// Names Alchemy does not generate, in a project no stage claims anything in.
const LOOKUP_PROJECT = testName("lookup-app");
const LOOKUP_ENVIRONMENT = testName("lookup-env");
const LOOKUP_SERVICE = testName("lookup-api");
const LOOKUP_VARIABLE = "LOOKUP_PROBE";
const LOOKUP_PORT = 5678;

const createServiceIn = Query.fn((projectId: string, environmentId: string, name: string) => ({
  id: RailwaySdk.serviceCreate({ input: { projectId, environmentId, name } }).id,
}));

const createServiceDomain = Query.fn(
  (environmentId: string, serviceId: string, targetPort: number) => ({
    id: RailwaySdk.serviceDomainCreate({ input: { environmentId, serviceId, targetPort } }).id,
  }),
);

const readEnvironmentDeletedAt = Query.fn((id: string, projectId: string) => ({
  deletedAt: RailwaySdk.environment({ id, projectId }).deletedAt,
}));

const projectEnvironments = (projectId: string) =>
  Query.items(
    RailwaySdk.environments({ projectId, first: 5 }).pipe(
      Query.map((environment) => ({ id: environment.id, name: environment.name })),
    ),
  ).pipe(
    Stream.runCollect,
    Effect.map((rows) => Array.from(rows)),
  );

test.provider(
  "a managed Variable lives in a looked-up project, environment and service",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const workspace = yield* resolveWorkspace();
      const handMade = yield* createProject({
        name: LOOKUP_PROJECT,
        workspaceId: workspace.id,
        defaultEnvironmentName: LOOKUP_ENVIRONMENT,
      });
      const projectId = handMade.id;
      yield* Effect.gen(function* () {
        const environments = yield* projectEnvironments(projectId);
        const environmentId = environments.find(
          (environment) => environment.name === LOOKUP_ENVIRONMENT,
        )?.id;
        assert(environmentId !== undefined);
        const { id: serviceId } = yield* createServiceIn(projectId, environmentId, LOOKUP_SERVICE);
        yield* createServiceDomain(environmentId, serviceId, LOOKUP_PORT);

        const program = Effect.gen(function* () {
          const project = Railway.Project.lookup({ projectId });
          const environment = Railway.Environment.lookup({ projectId, name: LOOKUP_ENVIRONMENT });
          const service = Railway.Service.lookup({
            projectId,
            environmentId,
            name: LOOKUP_SERVICE,
          });
          const variable = yield* Railway.Variable("Probe", {
            project,
            environment,
            service,
            name: LOOKUP_VARIABLE,
            value: "from-lookup",
          });
          return {
            project,
            byName: Railway.Project.lookup({ name: LOOKUP_PROJECT }),
            environment,
            environmentById: Railway.Environment.lookup({ environmentId }),
            service,
            serviceById: Railway.Service.lookup({ serviceId, environmentId }),
            variable,
          };
        });

        const deployed = yield* stack.deploy(program);
        expect({
          project: deployed.project.projectId,
          byName: deployed.byName.projectId,
          projectName: deployed.project.name,
          environment: deployed.environment.environmentId,
          environmentById: deployed.environmentById.environmentId,
          environmentName: deployed.environment.name,
          service: deployed.service.serviceId,
          serviceById: deployed.serviceById.serviceId,
          serviceName: deployed.service.name,
          serviceEnvironment: deployed.service.environmentId,
          servicePort: deployed.service.port,
          variable: {
            projectId: deployed.variable.projectId,
            environmentId: deployed.variable.environmentId,
            serviceId: deployed.variable.serviceId,
          },
        }).toEqual({
          project: projectId,
          byName: projectId,
          projectName: LOOKUP_PROJECT,
          environment: environmentId,
          environmentById: environmentId,
          environmentName: LOOKUP_ENVIRONMENT,
          service: serviceId,
          serviceById: serviceId,
          serviceName: LOOKUP_SERVICE,
          serviceEnvironment: environmentId,
          servicePort: LOOKUP_PORT,
          variable: { projectId, environmentId, serviceId },
        });
        const written = yield* readServiceVariables(projectId, environmentId, serviceId);
        expect(written[LOOKUP_VARIABLE]).toEqual("from-lookup");

        const plan = yield* stack.plan(program);
        expect(plan.resources.Probe?.action).toEqual("noop");

        yield* stack.destroy();

        const left = yield* readServiceVariables(projectId, environmentId, serviceId).pipe(
          Effect.repeat({
            schedule: Schedule.spaced("2 seconds"),
            until: (variables) => variables[LOOKUP_VARIABLE] === undefined,
            times: 10,
          }),
        );
        const projectAfter = yield* readProjectDeletedAt(projectId);
        const environmentAfter = yield* readEnvironmentDeletedAt(environmentId, projectId);
        const serviceAfter = yield* readService(serviceId);
        expect({
          variable: left[LOOKUP_VARIABLE],
          project: projectAfter.deletedAt ?? null,
          environment: environmentAfter.deletedAt ?? null,
          service: serviceAfter.deletedAt ?? null,
        }).toEqual({ variable: undefined, project: null, environment: null, service: null });
      }).pipe(
        Effect.ensuring(
          deleteProject(projectId).pipe(
            Effect.catchTag("RailwayNotFound", () => Effect.void),
            Effect.orDie,
          ),
        ),
      );
      const gone = yield* waitUntilGone(projectId);
      expect(gone).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 240_000,
  },
);

const tokenWorkspaceIds = Query.fn(() =>
  RailwaySdk.apiToken().workspaces.pipe(Query.map((workspace) => workspace.id)),
);

// Something in front of Railway can put another key on the request, and the deploy then creates a
// real project. Each rejected-token case first checks Railway refuses its token, so it stops there.
const tokenRefused = (token: string, kind: "account" | "project") =>
  tokenWorkspaceIds().pipe(
    Effect.provide(railwayWith(token, kind)),
    Effect.exit,
    Effect.map(Exit.isFailure),
  );

const rejected = Test.make({
  limit: railwayApi,
  providers: providersWith(railwayWith("not-a-railway-token", "account")),
});
const rejectedProject = Test.make({
  limit: railwayApi,
  providers: providersWith(railwayWith("not-a-railway-token", "project")),
});

rejected.test.provider(
  "a token Railway rejects fails the deploy with WorkspaceNotFound",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      expect(yield* tokenRefused("not-a-railway-token", "account")).toBe(true);
      const refused = yield* stack
        .deploy(
          Effect.gen(function* () {
            return { site: yield* Railway.Project("Site", {}) };
          }),
        )
        .pipe(Effect.flip);
      expect(refused).toMatchObject({ _tag: "Railway.WorkspaceNotFound" });
      yield* stack.destroy();
    }).pipe(logLevel),
  { tags: ["provider:railway", "provider:railway:project", "live"], timeout: 120_000 },
);

rejectedProject.test.provider(
  "a project token Railway rejects still asks for a workspace token",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      expect(yield* tokenRefused("not-a-railway-token", "project")).toBe(true);
      const refused = yield* stack
        .deploy(
          Effect.gen(function* () {
            return { site: yield* Railway.Project("Site", {}) };
          }),
        )
        .pipe(Effect.flip);
      expect(refused).toMatchObject({ _tag: "Railway.WorkspaceScopeRequired" });
      yield* stack.destroy();
    }).pipe(logLevel),
  { tags: ["provider:railway", "provider:railway:project", "live"], timeout: 120_000 },
);

const createService = Query.fn((projectId: string, name: string) => ({
  id: RailwaySdk.serviceCreate({ input: { projectId, name } }).id,
}));

// Names a person would pick, which the looser matcher used to take for Alchemy's.
const PERSON_PROJECT = `${stageSuffix()}-production`;
const PERSON_SERVICE = `${stageSuffix()}-database`;

test.provider(
  "list leaves out a project and services a person named",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const owned = yield* stack.deploy(
        Effect.gen(function* () {
          const project = yield* Railway.Project("Owned");
          const service = yield* Railway.Service("Api", {
            project,
            image: "hashicorp/http-echo",
            publicDomain: false,
          });
          return { project, service };
        }),
      );
      const projectProvider = yield* Provider.findProvider(Railway.Project);
      const serviceProvider = yield* Provider.findProvider(Railway.Service);

      const person = yield* createProject({
        name: PERSON_PROJECT,
        workspaceId: owned.project.workspaceId,
      });
      yield* Effect.gen(function* () {
        const inPerson = yield* createService(person.id, PERSON_SERVICE);
        const inOwned = yield* createService(owned.project.projectId, PERSON_SERVICE);

        const [projects, services] = yield* Effect.all(
          [projectProvider.list(), serviceProvider.list()],
          { concurrency: 2 },
        );
        const projectIds = projects.map((project) => project.projectId);
        const serviceIds = services.map((service) => service.serviceId);
        expect({
          ownedService: serviceIds.includes(owned.service.serviceId),
          personProject: projectIds.includes(person.id),
          personServiceInPersonProject: serviceIds.includes(inPerson.id),
          personServiceInOwnedProject: serviceIds.includes(inOwned.id),
        }).toEqual({
          ownedService: true,
          personProject: false,
          personServiceInPersonProject: false,
          personServiceInOwnedProject: false,
        });
      }).pipe(Effect.ensuring(deleteProject(person.id).pipe(Effect.orDie)));
      expect(yield* waitUntilGone(person.id)).toEqual("gone");

      yield* stack.destroy();
      expect(yield* waitUntilGone(owned.project.projectId)).toEqual("gone");
    }).pipe(logLevel),
  { tags: ["provider:railway", "provider:railway:project", "live"], timeout: 300_000 },
);

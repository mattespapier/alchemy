import * as Railway from "@alchemy.run/railway";
import { projectServices } from "@alchemy.run/railway/GraphQL";
import { assert, expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi, type TemplateDeployV2Input } from "@distilled.cloud/railway";
import * as Drift from "alchemy/Drift";
import * as Provider from "alchemy/Provider";
import { State, type CreatingResourceState } from "alchemy/State";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import { MinimumLogLevel } from "effect/References";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import { reveal } from "../Utils/Reveal.ts";
import { fixtureEnvironment, interruptOnceFound } from "./interruptedCreate.ts";
import {
  deleteProject,
  readProjectDeletedAt,
  waitUntilGone as waitUntilProjectGone,
} from "./projectQueries.ts";
import { makeRailwayPartitionTest } from "./railwayTest.ts";
import {
  deleteService,
  readServiceDeletedAt,
  waitUntilGone as waitUntilServiceGone,
} from "./serviceQueries.ts";
import { suiteProject } from "./suiteProject.ts";

const {
  test,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest({ providers: Railway.providers() }, "Template");

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const PUBLIC_TEMPLATE_CODE = "postgres";
const MISSING_TEMPLATE_CODE = "alchemy-test-no-such-template";

const readServiceTemplateId = Query.fn((id: string) => ({
  templateId: RailwayApi.service({ id }).templateId,
}));

const readTemplateByCode = Query.fn((code: string) => {
  const template = RailwayApi.template({ code });
  return {
    id: template.id,
    code: template.code,
    name: template.name,
    serializedConfig: template.serializedConfig,
  };
});

const readTemplateById = Query.fn((id: string) => {
  const template = RailwayApi.template({ id });
  return { id: template.id, code: template.code };
});

const readInstances = Query.fn((environmentId: string, projectId: string) =>
  RailwayApi.environment({ id: environmentId, projectId })
    .serviceInstances({ first: 50 })
    .pipe(
      Query.map((instance) => ({ serviceId: instance.serviceId, deletedAt: instance.deletedAt })),
    ),
);

const readVolumes = Query.fn((environmentId: string, projectId: string) =>
  RailwayApi.environment({ id: environmentId, projectId })
    .volumeInstances({ first: 50 })
    .pipe(
      Query.map((instance) => ({
        volumeId: instance.volumeId,
        serviceId: instance.serviceId,
        deletedAt: instance.deletedAt,
        state: instance.state,
      })),
    ),
);

const liveVolumes = (environmentId: string, projectId: string) =>
  readVolumes(environmentId, projectId).pipe(
    Effect.map((rows) =>
      (rows ?? []).filter(
        (row) => row.deletedAt == null && row.state !== "DELETED" && row.state !== "DELETING",
      ),
    ),
  );

const servicesIn = (environmentId: string, projectId: string) =>
  readInstances(environmentId, projectId).pipe(
    Effect.map((rows) =>
      (rows ?? []).filter((row) => row.deletedAt == null).map((row) => row.serviceId),
    ),
  );

test.provider(
  "lookup a well-known public template",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const fetched = yield* readTemplateByCode(PUBLIC_TEMPLATE_CODE);
      expect(fetched.id).toEqual(expect.any(String));
      expect(fetched.id.length).toBeGreaterThan(0);
      expect(fetched.code).toEqual(PUBLIC_TEMPLATE_CODE);
      expect(fetched.name).toEqual(expect.any(String));
      expect(fetched.serializedConfig).toBeDefined();

      yield* stack.destroy();
    }).pipe(logLevel),
  { tags: ["provider:railway", "provider:railway:template", "live"], timeout: 120_000 },
);

inPartition(
  "deploy, list, and delete a marketplace template",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const deployed = yield* Railway.Template("Postgres", {
            templateId: PUBLIC_TEMPLATE_CODE,
            project,
            environment,
          });
          return { project, environment, deployed };
        }),
      );

      expect(created.deployed.templateId).toEqual(expect.any(String));
      expect(created.deployed.templateId.length).toBeGreaterThan(0);
      expect(created.deployed.code).toEqual(PUBLIC_TEMPLATE_CODE);
      expect(created.deployed.name).toEqual(expect.any(String));
      expect(created.deployed.projectId).toEqual(created.project.projectId);
      expect(created.deployed.environmentId).toEqual(created.environment.environmentId);
      expect(created.deployed.workspaceId).toEqual(created.project.workspaceId);
      expect(created.deployed.ownsProject).toEqual(false);
      expect(created.deployed.serviceIds.length).toBeGreaterThan(0);
      expect(created.deployed.url).toEqual(
        `https://railway.com/project/${created.project.projectId}`,
      );

      const live = yield* projectServices(created.project.projectId, (service) => ({
        id: service.id,
        deletedAt: service.deletedAt,
      }));
      const liveIds = live.filter((node) => node.deletedAt == null).map((node) => node.id);
      for (const serviceId of created.deployed.serviceIds) {
        expect(liveIds).toContain(serviceId);
      }

      for (const serviceId of created.deployed.serviceIds) {
        const stamped = yield* readServiceTemplateId(serviceId);
        expect(stamped.templateId).toEqual(created.deployed.templateId);
      }

      const provider = yield* Provider.findProvider(Railway.Template);
      const listed = yield* provider.list();
      const found = listed.find(
        (row) =>
          row.projectId === created.deployed.projectId &&
          row.environmentId === created.environment.environmentId &&
          row.templateId === created.deployed.templateId,
      );
      assert(found !== undefined, "the deployed template is listed");
      expect([...found.serviceIds].sort()).toEqual([...created.deployed.serviceIds].sort());
      expect(found.templateId).toEqual(created.deployed.templateId);
      expect(found.serviceIds.length).toBeGreaterThan(0);
      // Railway refuses marketplace metadata by id for this template.
      expect(found.code).toBeUndefined();
      const metadata = yield* Effect.flip(readTemplateById(found.templateId));
      expect(metadata._tag).toEqual("RailwayForbidden");

      // Railway keeps the database's volume when its service is deleted, so the Template still
      // reads back and destroy deletes the volume.
      const { volumeIds } = created.deployed;
      expect(volumeIds.length).toBeGreaterThan(0);
      for (const serviceId of created.deployed.serviceIds) {
        yield* deleteService(serviceId);
        expect(
          yield* readServiceDeletedAt(serviceId).pipe(
            Effect.map((service) => service.deletedAt != null),
            Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
            Effect.repeat({
              schedule: Schedule.spaced("6 seconds"),
              until: (gone) => gone,
              times: 10,
            }),
          ),
        ).toEqual(true);
      }
      const drift = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect({
        action: drift.resources.Postgres?.action,
        code: drift.resources.Postgres?.attr?.code,
        volumeIds: drift.resources.Postgres?.attr?.volumeIds,
      }).toEqual({ action: "drifted", code: PUBLIC_TEMPLATE_CODE, volumeIds });

      yield* stack.destroy();

      for (const serviceId of created.deployed.serviceIds) {
        const gone = yield* waitUntilServiceGone(serviceId);
        expect(gone).toEqual("gone");
      }
      const left = (yield* liveVolumes(
        created.environment.environmentId,
        created.project.projectId,
      )).map((row) => row.volumeId);
      for (const volumeId of volumeIds) expect(left).not.toContain(volumeId);
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:template",
      "live",
    ],
    // Railway takes about a minute to delete the template's Postgres service.
    timeout: 360_000,
  },
);

// A workspace token cannot read a published template by id, so the provider finds it in the
// marketplace listing.
inPartition.skipIf(!!process.env.FAST)(
  "a published template passed by id deploys within Railway's page limit, and its redeploy reads it by code",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { id } = yield* readTemplateByCode(PUBLIC_TEMPLATE_CODE);
      const program = Effect.gen(function* () {
        const { project, environment } = yield* sharedPartition;
        return yield* Railway.Template("ById", { templateId: id, project, environment });
      });

      const first = yield* stack.deploy(program);
      expect(first.templateId).toEqual(id);
      expect(first.code).toEqual(PUBLIC_TEMPLATE_CODE);
      expect(first.serviceIds.length).toBeGreaterThan(0);

      // An unchanged redeploy plans a noop without reading the cloud, so force it through reconcile.
      const [elapsed, second] = yield* Effect.timed(stack.deploy(program, { force: true }));
      expect(second.serviceIds).toEqual(first.serviceIds);
      // Finding Postgres in the listing takes about two minutes; a read by code takes seconds.
      expect(Duration.toSeconds(elapsed)).toBeLessThan(60);

      yield* stack.destroy();
      for (const serviceId of first.serviceIds) {
        expect(yield* waitUntilServiceGone(serviceId)).toEqual("gone");
      }
      const left = (yield* liveVolumes(first.environmentId, first.projectId)).map(
        (row) => row.volumeId,
      );
      for (const volumeId of first.volumeIds) expect(left).not.toContain(volumeId);
    }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:template", "live"],
    timeout: 420_000,
  },
);

test.provider.skipIf(!!process.env.FAST)(
  "a Template whose create was interrupted reuses the project it made, and one interrupted in a passed project is deleted by destroy",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const program = Railway.Template("Owned", { templateId: PUBLIC_TEMPLATE_CODE });

      const first = yield* stack.deploy(program);
      expect(first.ownsProject).toEqual(true);

      // A crash between the create and saving its attributes leaves only the attempted props.
      const stateService = yield* State;
      const state = yield* stateService;
      const key = { stack: stack.name, stage: stack.stage, fqn: "Owned" };
      const persisted = yield* state.get(key);
      assert(persisted?.status === "created", "the Template row is created");
      const { attr: _attr, ...rest } = persisted;
      yield* state.set({
        ...key,
        value: { ...rest, status: "creating" } satisfies CreatingResourceState,
      });

      const second = yield* stack.deploy(program);
      expect(second.projectId).toEqual(first.projectId);

      const again = yield* state.get(key);
      assert(again?.status === "created", "the Template row is created");
      const { attr: _again, ...restAgain } = again;
      yield* state.set({
        ...key,
        value: { ...restAgain, status: "creating" } satisfies CreatingResourceState,
      });
      const [destroyed] = yield* Effect.timed(stack.destroy());
      expect(yield* waitUntilProjectGone(first.projectId)).toEqual("gone");
      // Deleting the owned project removes its services; deleting each Postgres service first takes about a minute.
      expect(Duration.toSeconds(destroyed)).toBeLessThan(30);

      const project = yield* stack.deploy(suiteProject);
      const environment = yield* fixtureEnvironment(project.projectId, "tpl", stack.stage);

      const made = yield* interruptOnceFound(
        stack.deploy(
          Railway.Template("Interrupted", {
            templateId: PUBLIC_TEMPLATE_CODE,
            project,
            environment: { environmentId: environment.id },
          }),
        ),
        Effect.gen(function* () {
          const [serviceIds, volumeRows] = yield* Effect.all(
            [
              servicesIn(environment.id, project.projectId),
              liveVolumes(environment.id, project.projectId),
            ],
            { concurrency: "unbounded" },
          );
          const volumeIds = volumeRows.map((row) => row.volumeId);
          return serviceIds.length > 0 && volumeIds.length > 0
            ? { serviceIds, volumeIds }
            : undefined;
        }),
      );

      yield* stack.destroy();
      for (const serviceId of made.serviceIds) {
        expect(yield* waitUntilServiceGone(serviceId)).toEqual("gone");
      }
      const left = yield* liveVolumes(environment.id, project.projectId).pipe(
        Effect.map((rows) => rows.map((row) => row.volumeId)),
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (ids) => made.volumeIds.every((id) => !ids.includes(id)),
          times: 10,
        }),
      );
      for (const volumeId of made.volumeIds) expect(left).not.toContain(volumeId);
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), Effect.scoped, logLevel),
  {
    tags: ["provider:railway", "provider:railway:project", "provider:railway:template", "live"],
    timeout: 240_000,
  },
);

const isJsonRecord = Schema.is(Schema.Record(Schema.String, Schema.Unknown));

const readServiceName = Query.fn((id: string) => {
  const service = RailwayApi.service({ id });
  return { name: service.name, templateServiceId: service.templateServiceId };
});

const queryVariables = Query.fn((projectId: string, environmentId: string, serviceId: string) =>
  RailwayApi.variables({ projectId, environmentId, serviceId }),
);

const readVariables = (projectId: string, environmentId: string, serviceId: string) =>
  queryVariables(projectId, environmentId, serviceId).pipe(Effect.map(reveal));

const deployTemplate = Query.fn((input: TemplateDeployV2Input) => ({
  workflowId: RailwayApi.templateDeployV2({ input }).workflowId,
}));

const templateServices = (serializedConfig: unknown) => {
  const config: unknown =
    typeof serializedConfig === "string" ? JSON.parse(serializedConfig) : serializedConfig;
  assert(
    isJsonRecord(config) && isJsonRecord(config.services),
    "the template's config has services",
  );
  return { config, services: config.services };
};

// What the provider sends for a variable with no `value`.
const withValues = (variables: unknown) =>
  isJsonRecord(variables)
    ? Object.fromEntries(
        Object.entries(variables).map(([name, item]) => [
          name,
          isJsonRecord(item)
            ? {
                ...item,
                value:
                  typeof item.value === "string"
                    ? item.value
                    : typeof item.defaultValue === "string"
                      ? item.defaultValue
                      : "",
              }
            : item,
        ]),
      )
    : {};

// The provider names a passed project's template services itself, and a reference to a renamed
// service's template name renders empty unless rewritten.
inPartition(
  "a Template in a passed project points a reference to its service's template name at the service it deploys",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const marketplace = yield* readTemplateByCode(PUBLIC_TEMPLATE_CODE);
      const { config, services } = templateServices(marketplace.serializedConfig);
      const serializedConfig = {
        ...config,
        services: Object.fromEntries(
          Object.entries(services).map(([key, service]) => [
            key,
            isJsonRecord(service) && typeof service.name === "string"
              ? {
                  ...service,
                  variables: {
                    ...withValues(service.variables),
                    PEER_HOST: { value: `\${{${service.name}.RAILWAY_PRIVATE_DOMAIN}}` },
                  },
                }
              : service,
          ]),
        ),
      };

      const deployed = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          return yield* Railway.Template("Referenced", {
            templateId: PUBLIC_TEMPLATE_CODE,
            serializedConfig,
            project,
            environment,
          });
        }),
      );
      expect(deployed.serviceIds.length).toBeGreaterThan(0);
      for (const serviceId of deployed.serviceIds) {
        const { name } = yield* readServiceName(serviceId);
        const rendered: unknown = yield* readVariables(
          deployed.projectId,
          deployed.environmentId,
          serviceId,
        );
        assert(isJsonRecord(rendered), "Railway returns the service's variables");
        expect(rendered.PEER_HOST).toEqual(`${name}.railway.internal`);
      }

      yield* stack.destroy();
      for (const serviceId of deployed.serviceIds) {
        expect(yield* waitUntilServiceGone(serviceId)).toEqual("gone");
      }
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:template",
      "live",
    ],
    timeout: 240_000,
  },
);

// A claim another resource sends while a template deploys can be accepted against the
// environment's config from before the template landed, and drop the template's service
// instance unless environment patches are serialized.
inPartition.skipIf(!!process.env.FAST)(
  "a Template deployed beside a new service keeps its services and their volumes in the environment",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const deployed = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          yield* Railway.Service("Neighbour", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
          });
          return yield* Railway.Template("Beside", {
            templateId: PUBLIC_TEMPLATE_CODE,
            project,
            environment,
          });
        }),
      );
      const { projectId, environmentId, serviceIds } = deployed;
      const listed = yield* servicesIn(environmentId, projectId);
      const attached = (yield* liveVolumes(environmentId, projectId))
        .map((row) => row.serviceId)
        .filter((serviceId) => serviceId != null && serviceIds.includes(serviceId));
      expect({
        inEnvironment: serviceIds.filter((serviceId) => listed.includes(serviceId)),
        attached: [...new Set(attached)].sort(),
      }).toEqual({ inEnvironment: serviceIds, attached: [...serviceIds].sort() });

      yield* stack.destroy();
      for (const serviceId of serviceIds) {
        expect(yield* waitUntilServiceGone(serviceId)).toEqual("gone");
      }
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:template",
      "live",
    ],
    timeout: 300_000,
  },
);

// Railway lists a template's services 2 to 5 s after it accepts templateDeployV2. A run stopped
// in between leaves only the `creating` row, and the services appear shortly afterward.
inPartition(
  "a Template stopped in a passed project before Railway lists its services has them deleted by destroy once they appear",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { project, environment } = yield* sharedPartition;
      const marketplace = yield* readTemplateByCode(PUBLIC_TEMPLATE_CODE);
      const { config, services } = templateServices(marketplace.serializedConfig);

      const first = yield* stack.deploy(
        Railway.Template("Late", {
          templateId: PUBLIC_TEMPLATE_CODE,
          project,
          environment,
        }),
      );
      const names = new Map(
        (yield* Effect.forEach(first.serviceIds, readServiceName)).map((service) => [
          service.templateServiceId,
          service.name,
        ]),
      );
      expect([...names.keys()].sort()).toEqual(Object.keys(services).sort());
      const stateService = yield* State;
      const state = yield* stateService;
      const key = { stack: stack.name, stage: stack.stage, fqn: "Late" };
      const persisted = yield* state.get(key);
      assert(persisted?.status === "created", "the Template row is created");
      yield* stack.destroy();
      for (const serviceId of first.serviceIds) {
        expect(yield* waitUntilServiceGone(serviceId)).toEqual("gone");
      }

      // The same deploy again, stopped once Railway accepts it: the row is back to `creating`.
      const { attr: _attr, ...rest } = persisted;
      yield* state.set({
        ...key,
        value: { ...rest, status: "creating" } satisfies CreatingResourceState,
      });
      yield* deployTemplate({
        templateId: marketplace.id,
        serializedConfig: {
          ...config,
          services: Object.fromEntries(
            Object.entries(services).map(([serviceKey, service]) => [
              serviceKey,
              isJsonRecord(service)
                ? {
                    ...service,
                    name: names.get(serviceKey),
                    variables: withValues(service.variables),
                  }
                : service,
            ]),
          ),
        },
        projectId: project.projectId,
        environmentId: environment.environmentId,
        workspaceId: project.workspaceId,
      });
      expect(yield* servicesIn(environment.environmentId, project.projectId)).toEqual([]);

      yield* stack.destroy();
      // Negative confirmation window (12s) verifying no delayed template services materialize after destroy.
      const left = yield* servicesIn(environment.environmentId, project.projectId).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (ids) => ids.length > 0,
          times: 4,
        }),
      );
      expect(left).toEqual([]);
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: ["provider:railway", "provider:railway:project", "provider:railway:template", "live"],
    timeout: 300_000,
  },
);

inPartition(
  "two instances of the same marketplace template stay isolated and removing one preserves the other",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const deployBoth = Effect.gen(function* () {
        const { project, environment } = yield* sharedPartition;
        const first = yield* Railway.Template("PostgresA", {
          templateId: PUBLIC_TEMPLATE_CODE,
          project,
          environment,
        });
        const second = yield* Railway.Template("PostgresB", {
          templateId: PUBLIC_TEMPLATE_CODE,
          project,
          environment,
        });
        return { project, environment, first, second };
      });

      const both = yield* stack.deploy(deployBoth);
      expect(both.first.serviceIds.length).toBeGreaterThan(0);
      expect(both.second.serviceIds.length).toBeGreaterThan(0);
      expect(both.first.volumeIds.length).toBeGreaterThan(0);
      expect(both.second.volumeIds.length).toBeGreaterThan(0);
      for (const serviceId of both.first.serviceIds) {
        expect(both.second.serviceIds).not.toContain(serviceId);
      }
      for (const volumeId of both.first.volumeIds) {
        expect(both.second.volumeIds).not.toContain(volumeId);
      }

      const deploySecondOnly = Effect.gen(function* () {
        const { project, environment } = yield* sharedPartition;
        return yield* Railway.Template("PostgresB", {
          templateId: PUBLIC_TEMPLATE_CODE,
          project,
          environment,
        });
      });

      const kept = yield* stack.deploy(deploySecondOnly);
      expect(kept.serviceIds).toEqual(both.second.serviceIds);
      expect(kept.volumeIds).toEqual(both.second.volumeIds);

      for (const serviceId of both.first.serviceIds) {
        expect(yield* waitUntilServiceGone(serviceId)).toEqual("gone");
      }
      const remainingServices = yield* servicesIn(
        both.environment.environmentId,
        both.project.projectId,
      );
      for (const serviceId of both.second.serviceIds) {
        expect(remainingServices).toContain(serviceId);
      }

      const remainingVolumes = yield* liveVolumes(
        both.environment.environmentId,
        both.project.projectId,
      ).pipe(
        Effect.map((rows) => rows.map((row) => row.volumeId)),
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (ids) => both.first.volumeIds.every((id) => !ids.includes(id)),
          times: 10,
        }),
      );
      for (const volumeId of both.first.volumeIds) {
        expect(remainingVolumes).not.toContain(volumeId);
      }
      for (const volumeId of both.second.volumeIds) {
        expect(remainingVolumes).toContain(volumeId);
      }

      yield* stack.destroy();
      for (const serviceId of both.second.serviceIds) {
        expect(yield* waitUntilServiceGone(serviceId)).toEqual("gone");
      }
      const leftVolumes = yield* liveVolumes(
        both.environment.environmentId,
        both.project.projectId,
      ).pipe(
        Effect.map((rows) => rows.map((row) => row.volumeId)),
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (ids) => both.second.volumeIds.every((id) => !ids.includes(id)),
          times: 10,
        }),
      );
      for (const volumeId of both.second.volumeIds) {
        expect(leftVolumes).not.toContain(volumeId);
      }
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:template",
      "live",
    ],
    timeout: 420_000,
  },
);

test.provider.skipIf(!!process.env.FAST)(
  "a Template whose owned project was deleted out of band deploys into a new project, which a failed replacement keeps",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const program = Railway.Template("Recreated", { templateId: PUBLIC_TEMPLATE_CODE });

      const first = yield* stack.deploy(program);
      expect(first.ownsProject).toEqual(true);
      yield* deleteProject(first.projectId);
      expect(yield* waitUntilProjectGone(first.projectId)).toEqual("gone");

      // An unchanged redeploy plans a noop without reading the cloud, so force it through reconcile.
      const second = yield* stack.deploy(program, { force: true });
      expect(second.projectId).not.toEqual(first.projectId);
      expect(second.environmentId).not.toEqual(first.environmentId);
      expect(second.serviceIds.length).toBeGreaterThan(0);
      const live = yield* servicesIn(second.environmentId, second.projectId);
      for (const serviceId of second.serviceIds) expect(live).toContain(serviceId);

      const refused = yield* Effect.result(
        stack.deploy(Railway.Template("Recreated", { templateId: MISSING_TEMPLATE_CODE })),
      );
      assert(Result.isFailure(refused), "a replacement with an unknown template fails");
      expect((yield* readProjectDeletedAt(second.projectId)).deletedAt ?? null).toBeNull();

      yield* stack.destroy();
      expect(yield* waitUntilProjectGone(second.projectId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:project", "provider:railway:template", "live"],
    timeout: 240_000,
  },
);

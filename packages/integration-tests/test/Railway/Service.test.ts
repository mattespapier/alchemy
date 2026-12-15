import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Railway from "@alchemy.run/railway";
import { collect, DeleteNeedsAdmin, projectServices } from "@alchemy.run/railway/GraphQL";
import { serviceCheckSuites } from "@alchemy.run/railway/ServiceChecks";
import { serviceImageUpdates } from "@alchemy.run/railway/ServiceImageUpdates";
import { serviceIpv6Egress } from "@alchemy.run/railway/ServiceIpv6Egress";
import { serviceLimits } from "@alchemy.run/railway/ServiceLimits";
import { activeReplicaRegions, serviceRegionPlacement } from "@alchemy.run/railway/ServiceRegion";
import { withEnvironmentConfigLock } from "@alchemy.run/railway/transient";
import { assert, describe, expect } from "@alchemy.run/test";
import * as Test from "@alchemy.run/test/Alchemy";
import * as TestCore from "@alchemy.run/test/Core";
import { Query } from "@distilled.cloud/core/query";
import type { EnvironmentConfig } from "@distilled.cloud/railway";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import { adopt, OwnedBySomeoneElse } from "alchemy/AdoptPolicy";
import { DestroyError } from "alchemy/Apply";
import * as Drift from "alchemy/Drift";
import * as Provider from "alchemy/Provider";
import * as RemovalPolicy from "alchemy/RemovalPolicy";
import { sha256 } from "alchemy/Util/sha256";
import * as Cause from "effect/Cause";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as HttpClient from "effect/http/HttpClient";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Redacted from "effect/Redacted";
import { MinimumLogLevel } from "effect/References";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import { testName } from "../names.ts";
import { doWork, OtelCollector, waitForWorkSpan, withCollectorUrl } from "../Utils/Telemetry.ts";
import RedactedRuntimeApi, { RuntimeSecret } from "./fixtures/redacted-runtime.ts";
import { Partition, Site } from "./fixtures/suite-env.ts";
import TracedApi from "./fixtures/traced-api.ts";
import { fixtureEnvironment, interruptOnceFound } from "./interruptedCreate.ts";
import { railwayApi } from "./limit.ts";
import { NotServing } from "./notServing.ts";
import { environmentCreate, makeRailwayPartitionTest } from "./railwayTest.ts";
import { placedRegions, placedReplicas } from "./regionPlacement.ts";
import {
  deleteService,
  environmentDeployments,
  readPrivateDomain,
  readService,
  readServiceInstance,
  readServiceVariables,
  waitUntilGone,
  waitUntilInstanceGone,
} from "./serviceQueries.ts";
import { suitePartition, suiteProject } from "./suiteProject.ts";
import { providersWith, railwayWith } from "./tokenProviders.ts";
import { waitUntilVolumeGone } from "./waitUntilVolumeGone.ts";

const {
  test,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest(
  { providers: Layer.mergeAll(Railway.providers(), Cloudflare.providers()) },
  "Service",
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const readServiceDomains = Query.fn(
  (input: { projectId: string; environmentId: string; serviceId: string }) => ({
    serviceDomains: RailwayApi.domains(input).serviceDomains.pipe(
      Query.map((domain) => ({
        id: domain.id,
        domain: domain.domain,
        targetPort: domain.targetPort,
        deletedAt: domain.deletedAt,
        syncStatus: domain.syncStatus,
      })),
    ),
  }),
);

const environmentPatchCommit = Query.fn(
  (args: {
    environmentId: string;
    commitMessage: string;
    patch: EnvironmentConfig;
    skipDeploys?: boolean;
  }) => RailwayApi.environmentPatchCommit(args),
);

const readAutoDeploy = Query.fn(
  (args: { environmentId: string; projectId: string; serviceId: string }) => ({
    enabled: RailwayApi.serviceInstanceAutoDeployStatus({
      environmentId: args.environmentId,
      projectId: args.projectId,
      serviceId: args.serviceId,
    }).enabled,
  }),
);

const readEnvironmentConfig = Query.fn((id: string, projectId: string) => ({
  config: RailwayApi.environment({ id, projectId }).config,
}));

const readLatestDeployment = Query.fn((environmentId: string, serviceId: string) => ({
  latestDeployment: RailwayApi.serviceInstance({
    environmentId,
    serviceId,
  }).latestDeployment.pipe(
    Query.map((deployment) => ({ id: deployment.id, status: deployment.status })),
  ),
}));

const waitUntilNoServiceDomains = (input: {
  projectId: string;
  environmentId: string;
  serviceId: string;
}) =>
  readServiceDomains(input).pipe(
    Effect.map((domains) =>
      domains.serviceDomains.some(
        (domain) =>
          domain.deletedAt == null &&
          domain.syncStatus !== "DELETED" &&
          domain.syncStatus !== "DELETING",
      )
        ? ("found" as const)
        : ("gone" as const),
    ),
    Effect.repeat({
      schedule: Schedule.spaced("1 second"),
      until: (status) => status === "gone",
      times: 10,
    }),
  );

inPartition.skipIf(!!process.env.FAST)(
  "create, serve, list, update, trace, and delete an image service",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "ubuntu/nginx:latest",
            port: 80,
            healthcheckPath: "/",
            preDeploy: { command: "echo predeploy" },
            startCommand: "nginx -g 'daemon off;'",
          });
          return { project, environment, api };
        }),
      );

      expect(created.api.serviceId).toEqual(expect.any(String));
      expect(created.api.serviceId.length).toBeGreaterThan(0);
      expect(created.api.projectId).toEqual(created.project.projectId);
      expect(created.api.environmentId).toEqual(created.environment.environmentId);
      expect(created.api.name).toEqual(expect.any(String));
      expect(created.api.name.length).toBeGreaterThan(0);
      expect(created.api.name.length).toBeLessThanOrEqual(32);
      expect(created.api.name).toMatch(/^[a-z][a-z0-9-]*$/);
      expect(created.api.port).toEqual(80);
      expect(created.api.domain).toEqual(expect.any(String));
      expect(created.api.domain).toContain("up.railway.app");
      expect(created.api.url).toEqual(`https://${created.api.domain}`);
      expect(created.api.domainId).toEqual(expect.any(String));
      expect(created.api.domainId!.length).toBeGreaterThan(0);

      const fetched = yield* readService(created.api.serviceId);
      expect(fetched.id).toEqual(created.api.serviceId);
      expect(fetched.name).toEqual(created.api.name);
      expect(fetched.projectId).toEqual(created.api.projectId);
      expect(fetched.deletedAt).toBeNull();

      const instance = yield* readServiceInstance(created.api.environmentId, created.api.serviceId);
      expect(instance.serviceId).toEqual(created.api.serviceId);
      expect(instance.environmentId).toEqual(created.api.environmentId);
      expect(instance.source?.image).toEqual("ubuntu/nginx:latest");
      expect(instance.healthcheckPath).toEqual("/");
      expect(
        instance.preDeployCommand === "echo predeploy" ||
          (Array.isArray(instance.preDeployCommand) &&
            instance.preDeployCommand.length === 1 &&
            instance.preDeployCommand[0] === "echo predeploy"),
      ).toEqual(true);
      expect(instance.startCommand).toEqual("nginx -g 'daemon off;'");
      // Railway omits numReplicas until you scale; default is one replica.
      expect(instance.numReplicas === null || instance.numReplicas === 1).toEqual(true);
      expect(created.api.healthcheckPath).toEqual("/");
      expect(created.api.replicas === undefined || created.api.replicas === 1).toEqual(true);

      const domains = yield* readServiceDomains({
        environmentId: created.api.environmentId,
        projectId: created.api.projectId,
        serviceId: created.api.serviceId,
      });
      const liveDomain = domains.serviceDomains.find(
        (domain) => domain.deletedAt == null && domain.syncStatus !== "DELETED",
      );
      expect(liveDomain).toBeDefined();
      expect(liveDomain?.domain).toEqual(created.api.domain);
      expect(liveDomain?.targetPort).toEqual(80);

      const provider = yield* Provider.findProvider(Railway.Service);
      const listed = yield* provider.list();
      const found = listed.find((service) => service.serviceId === created.api.serviceId);
      expect(found).toBeDefined();
      expect(found?.name).toEqual(created.api.name);
      expect(found?.projectId).toEqual(created.api.projectId);
      expect(created.api.deploymentId).toEqual(expect.any(String));
      expect(found?.environmentId).toEqual(created.api.environmentId);
      expect(found?.deploymentId).toEqual(created.api.deploymentId);

      const client = yield* HttpClient.HttpClient;
      const body = yield* client.get(created.api.url!).pipe(
        Effect.filterOrFail(
          (res) => res.status === 200,
          (res) => new NotServing({ status: res.status, body: "" }),
        ),
        Effect.flatMap((res) => res.text),
        Effect.retry({ schedule: Schedule.spaced("4 seconds"), times: 10 }),
      );
      expect(typeof body).toEqual("string");
      expect(body.length).toBeGreaterThan(0);

      const nextName = created.api.name.slice(0, -1) + (created.api.name.endsWith("z") ? "y" : "z");

      const updated = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "nginx:latest",
            port: 80,
            name: nextName,
            healthcheckPath: "/",
            preDeploy: { command: null },
            startCommand: null,
          });
          return { project, environment, api };
        }),
      );

      expect(updated.api.serviceId).toEqual(created.api.serviceId);
      expect(updated.api.name).toEqual(nextName);
      expect(updated.api.projectId).toEqual(created.api.projectId);
      expect(updated.api.url).toEqual(created.api.url);

      const updatedInstance = yield* readServiceInstance(
        updated.api.environmentId,
        updated.api.serviceId,
      );
      expect(updatedInstance.source?.image).toEqual("nginx:latest");
      expect(updatedInstance.healthcheckPath).toEqual("/");
      expect(
        updatedInstance.preDeployCommand == null ||
          (Array.isArray(updatedInstance.preDeployCommand) &&
            updatedInstance.preDeployCommand.length === 0),
      ).toEqual(true);
      // Railway ignores a `null` start command; the provider sends `""` to clear it.
      expect(updatedInstance.startCommand == null || updatedInstance.startCommand === "").toEqual(
        true,
      );

      const fetchedUpdate = yield* readService(updated.api.serviceId);
      expect(fetchedUpdate.id).toEqual(updated.api.serviceId);
      expect(fetchedUpdate.name).toEqual(nextName);

      const privateUpdate = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            name: nextName,
            healthcheckPath: "/health",
            publicDomain: false,
          });
          return { api };
        }),
      );

      expect(privateUpdate.api.serviceId).toEqual(created.api.serviceId);
      // Railway pins the private endpoint to the old name across a rename.
      expect(privateUpdate.api.dnsName).toEqual(`${created.api.name}.railway.internal`);
      expect(privateUpdate.api.dnsName).toEqual(
        yield* readPrivateDomain(
          privateUpdate.api.projectId,
          privateUpdate.api.environmentId,
          privateUpdate.api.serviceId,
        ),
      );
      expect(privateUpdate.api.url).toBeUndefined();
      expect(privateUpdate.api.domain).toBeUndefined();
      expect(privateUpdate.api.domainId).toBeUndefined();
      expect(
        yield* waitUntilNoServiceDomains({
          projectId: privateUpdate.api.projectId,
          environmentId: privateUpdate.api.environmentId,
          serviceId: privateUpdate.api.serviceId,
        }),
      ).toEqual("gone");

      const publicUpdate = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            name: nextName,
            healthcheckPath: "/health",
            publicDomain: true,
          });
          return { api };
        }),
      );

      expect(publicUpdate.api.serviceId).toEqual(created.api.serviceId);
      expect(publicUpdate.api.domainId).toEqual(expect.any(String));
      expect(publicUpdate.api.url).toEqual(`https://${publicUpdate.api.domain}`);
      expect(publicUpdate.api.dnsName).toEqual(`${created.api.name}.railway.internal`);

      // Add a foreign generated domain. The config map key may not equal
      // the GraphQL id, and list order is not ownership — wait for a new
      // live row rather than assuming `[0] === patch UUID`.
      const liveDomainIds = (domains: {
        serviceDomains: ReadonlyArray<{ id: string; deletedAt: string | null; syncStatus: string }>;
      }) =>
        domains.serviceDomains
          .filter(
            (domain) =>
              domain.deletedAt == null &&
              domain.syncStatus !== "DELETED" &&
              domain.syncStatus !== "DELETING",
          )
          .map((domain) => domain.id);
      const beforeForeign = new Set(
        liveDomainIds(
          yield* readServiceDomains({
            projectId: publicUpdate.api.projectId,
            environmentId: publicUpdate.api.environmentId,
            serviceId: publicUpdate.api.serviceId,
          }),
        ),
      );
      const foreignPatchId = yield* Effect.sync(() => crypto.randomUUID());
      yield* withEnvironmentConfigLock(
        publicUpdate.api.environmentId,
        environmentPatchCommit({
          environmentId: publicUpdate.api.environmentId,
          commitMessage: "Arrange generated domains for ownership test",
          patch: {
            services: {
              [publicUpdate.api.serviceId]: {
                networking: {
                  serviceDomains: { [foreignPatchId]: {} },
                },
              },
            },
          },
        }),
      );
      const orderedIds = yield* readServiceDomains({
        projectId: publicUpdate.api.projectId,
        environmentId: publicUpdate.api.environmentId,
        serviceId: publicUpdate.api.serviceId,
      }).pipe(
        Effect.map(liveDomainIds),
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (ids) =>
            ids.includes(publicUpdate.api.domainId!) &&
            (ids.includes(foreignPatchId) || ids.some((id) => !beforeForeign.has(id))),
          times: 10,
        }),
      );
      const foreignDomainId =
        orderedIds.find((id) => id === foreignPatchId) ??
        orderedIds.find((id) => !beforeForeign.has(id));
      assert(
        foreignDomainId !== undefined,
        `foreign service domain did not appear within 30s (observed: ${orderedIds.join(", ")})`,
      );
      expect(foreignDomainId).not.toEqual(publicUpdate.api.domainId);
      expect(orderedIds).toContain(publicUpdate.api.domainId);

      const publicWithForeignDomain = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            name: nextName,
            healthcheckPath: "/health",
            publicDomain: true,
          });
          return { api };
        }),
      );
      expect(publicWithForeignDomain.api.domainId).toEqual(publicUpdate.api.domainId);

      const privateWithForeignDomain = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            name: nextName,
            healthcheckPath: "/health",
            publicDomain: false,
          });
          return { api };
        }),
      );
      expect(privateWithForeignDomain.api.domainId).toBeUndefined();
      const remainingDomains = yield* readServiceDomains({
        projectId: publicUpdate.api.projectId,
        environmentId: publicUpdate.api.environmentId,
        serviceId: publicUpdate.api.serviceId,
      });
      const remainingIds = remainingDomains.serviceDomains
        .filter((domain) => domain.deletedAt == null && domain.syncStatus !== "DELETED")
        .map((domain) => domain.id);
      expect(remainingIds).toContain(foreignDomainId);
      expect(remainingIds).not.toContain(publicUpdate.api.domainId);

      const traced = (tracing: Railway.ServiceProps["tracing"]) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            name: nextName,
            healthcheckPath: "/health",
            publicDomain: false,
            tracing,
          });
          return { api };
        });
      const { projectId, environmentId, serviceId } = privateWithForeignDomain.api;

      yield* stack.deploy(traced(true));
      expect(yield* readTracingSwitches(environmentId, serviceId)).toEqual({
        tracingEnabled: true,
        autoInstrumentationEnabled: false,
      });
      const tracingVarsOn = yield* readServiceVariables(projectId, environmentId, serviceId);
      expect({
        OTEL_METRICS_EXPORTER: tracingVarsOn.OTEL_METRICS_EXPORTER,
        OTEL_LOGS_EXPORTER: tracingVarsOn.OTEL_LOGS_EXPORTER,
      }).toEqual({
        OTEL_METRICS_EXPORTER: "none",
        OTEL_LOGS_EXPORTER: "none",
      });

      const auto = yield* Effect.result(stack.deploy(traced({ autoInstrumentation: true })));
      if (Result.isSuccess(auto)) {
        expect(yield* readTracingSwitches(environmentId, serviceId)).toEqual({
          tracingEnabled: true,
          autoInstrumentationEnabled: true,
        });
      } else {
        expect({
          _tag: auto.failure._tag,
          message: "message" in auto.failure ? auto.failure.message : undefined,
        }).toEqual({
          _tag: "RailwayValidationError",
          message: expect.stringMatching(/Auto-instrumentation is not available/i),
        });
      }

      // Omitting `tracing` keeps Railway's switches and OTLP exporter variables.
      yield* stack.deploy(traced(undefined));
      expect(yield* readTracingSwitches(environmentId, serviceId)).toEqual({
        tracingEnabled: true,
        autoInstrumentationEnabled: Result.isSuccess(auto),
      });
      const tracingVarsKept = yield* readServiceVariables(projectId, environmentId, serviceId);
      expect({
        OTEL_METRICS_EXPORTER: tracingVarsKept.OTEL_METRICS_EXPORTER,
        OTEL_LOGS_EXPORTER: tracingVarsKept.OTEL_LOGS_EXPORTER,
      }).toEqual({
        OTEL_METRICS_EXPORTER: "none",
        OTEL_LOGS_EXPORTER: "none",
      });

      yield* stack.deploy(traced(false));
      expect(yield* readTracingSwitches(environmentId, serviceId)).toEqual({
        tracingEnabled: false,
        autoInstrumentationEnabled: false,
      });
      const tracingVarsOff = yield* readServiceVariables(projectId, environmentId, serviceId);
      expect({
        OTEL_METRICS_EXPORTER: tracingVarsOff.OTEL_METRICS_EXPORTER,
        OTEL_LOGS_EXPORTER: tracingVarsOff.OTEL_LOGS_EXPORTER,
      }).toEqual({
        OTEL_METRICS_EXPORTER: undefined,
        OTEL_LOGS_EXPORTER: undefined,
      });

      yield* stack.destroy();

      const gone = yield* waitUntilGone(created.api.serviceId);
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
    // Multiple deployment cycles plus deletion need their own lifecycle budget.
    timeout: 330_000,
  },
);

inPartition(
  "create, read, and delete a private image service",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (cronSchedule: string | undefined) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const worker = yield* Railway.Service("Worker", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
            cronSchedule,
          });
          return { worker };
        });
      const created = yield* stack.deploy(program("0 0 1 1 *"));

      expect(created.worker.serviceId).toEqual(expect.any(String));
      expect(created.worker.dnsName).toEqual(`${created.worker.name}.railway.internal`);
      expect(created.worker.url).toBeUndefined();
      expect(created.worker.domain).toBeUndefined();
      expect(created.worker.domainId).toBeUndefined();
      expect(
        yield* waitUntilNoServiceDomains({
          projectId: created.worker.projectId,
          environmentId: created.worker.environmentId,
          serviceId: created.worker.serviceId,
        }),
      ).toEqual("gone");

      const token = created.worker.rpcToken;
      expect(Redacted.isRedacted(token)).toBe(true);
      expect(Redacted.value(token)).toEqual("");

      expect(
        (yield* readServiceInstance(created.worker.environmentId, created.worker.serviceId))
          .cronSchedule,
      ).toEqual("0 0 1 1 *");

      // A second deploy removes the schedule without claiming or creating a
      // generated domain.
      const refreshed = yield* stack.deploy(program(undefined));
      expect(refreshed.worker.serviceId).toEqual(created.worker.serviceId);
      expect(
        (yield* readServiceInstance(created.worker.environmentId, created.worker.serviceId))
          .cronSchedule,
      ).toBeNull();
      expect(refreshed.worker.dnsName).toEqual(created.worker.dnsName);
      expect(refreshed.worker.url).toBeUndefined();
      expect(refreshed.worker.domain).toBeUndefined();
      expect(refreshed.worker.domainId).toBeUndefined();

      yield* stack.destroy();
      expect(yield* waitUntilGone(created.worker.serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 120_000,
  },
);

const upsertHandMadeVariable = Query.fn(
  (input: {
    projectId: string;
    environmentId: string;
    serviceId: string;
    name: string;
    value: string;
  }) =>
    RailwayApi.variableUpsert({
      input: { ...input, value: Redacted.make(input.value), skipDeploys: true },
    }),
);

test.provider.skipIf(!!process.env.FAST)(
  "create a traced service with a volume in a region at one replica, then move it, drop a removed env key, and protect it",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      // With `moved`, the Service goes to an environment the same deploy creates, so its
      // environment id is still unknown when the plan is made.
      const program = (props: {
        env: Record<string, string | number | boolean>;
        region?: string;
        replicas?: number;
        volume?: boolean;
        protect?: boolean;
        moved?: boolean;
      }) =>
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const target = props.moved
            ? yield* Railway.Environment("Target", { project })
            : environment;
          const api = yield* Railway.Service("Region", {
            project,
            environment: target,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
            env: props.env,
            tracing: true,
            ...(props.region !== undefined ? { region: props.region } : {}),
            ...(props.replicas !== undefined ? { replicas: props.replicas } : {}),
          }).pipe(RemovalPolicy.protect(props.protect ?? false));
          const data = props.volume
            ? yield* Railway.Volume("ReplicaData", {
                project,
                environment: target,
                mountPath: "/data",
                service: api,
              })
            : undefined;
          return { api, data };
        });

      const region = "europe-west4-drams3a";
      const initialEnv = { KEEP_ME: "1", DROP_ME: "2", WORKERS: 4, VERBOSE: true };
      const created = yield* stack.deploy(program({ region, env: initialEnv, volume: true }));

      expect(created.api.region).toEqual(region);
      expect(yield* placedRegions(created.api)).toEqual([region]);
      const { projectId, environmentId, serviceId } = created.api;
      const where = { environmentId, projectId, serviceId };
      expect(yield* placedReplicas(where)).toEqual({ [region]: 1 });
      expect(yield* readTracingSwitches(environmentId, serviceId)).toEqual({
        tracingEnabled: true,
        autoInstrumentationEnabled: false,
      });
      const before = yield* readServiceVariables(projectId, environmentId, serviceId);
      expect({
        WORKERS: before.WORKERS,
        VERBOSE: before.VERBOSE,
      }).toEqual({ WORKERS: "4", VERBOSE: "true" });
      // A variable made outside Alchemy is not Alchemy's to delete.
      yield* upsertHandMadeVariable({
        projectId,
        environmentId,
        serviceId,
        name: "HAND_MADE",
        value: "3",
      });

      const refused = yield* stack
        .deploy(program({ region, env: initialEnv, volume: true, replicas: 2 }))
        .pipe(Effect.flip);
      expect(refused).toMatchObject({
        _tag: "Railway.VolumeWithReplicas",
        serviceId: where.serviceId,
        replicas: 2,
      });
      expect(yield* placedReplicas(where)).toEqual({ [region]: 1 });

      yield* stack.deploy(program({ region, env: initialEnv }));

      const moved = "us-west2";
      const env = { KEEP_ME: "1" };
      const updated = yield* stack.deploy(program({ region: moved, env }));

      expect(updated.api.serviceId).toEqual(created.api.serviceId);
      expect(updated.api.region).toEqual(moved);
      expect(yield* placedRegions(updated.api)).toEqual([moved]);
      const after = yield* readServiceVariables(projectId, environmentId, serviceId);
      expect({
        KEEP_ME: after.KEEP_ME,
        DROP_ME: after.DROP_ME,
        HAND_MADE: after.HAND_MADE,
      }).toEqual({ KEEP_ME: "1", DROP_ME: undefined, HAND_MADE: "3" });

      const invalidReplicas = yield* stack.deploy(program({ env, replicas: 0 })).pipe(Effect.flip);
      expect(invalidReplicas).toMatchObject({
        _tag: "Railway.ServiceReplicasInvalid",
        replicas: 0,
      });

      let cleaned = false;
      yield* Effect.gen(function* () {
        yield* stack.deploy(program({ env, protect: true }));
        const outcome = yield* stack.plan(program({ env, protect: true, moved: true })).pipe(
          Effect.map((plan) => ({ planned: plan.resources.Region?.action })),
          Effect.catchIf(
            (error): error is RemovalPolicy.ProtectedResource =>
              error instanceof RemovalPolicy.ProtectedResource,
            (error) => Effect.succeed({ refused: error.resources }),
          ),
        );
        expect(outcome).toEqual({ refused: [{ fqn: "Region", action: "replace" }] });
        yield* stack.deploy(program({ env, protect: false }));
        yield* stack.destroy();
        cleaned = true;
      }).pipe(
        Effect.ensuring(
          Effect.suspend(() =>
            cleaned
              ? Effect.void
              : stack
                  .deploy(program({ env, protect: false }))
                  .pipe(Effect.ignore, Effect.andThen(stack.destroy().pipe(Effect.ignore))),
          ),
        ),
      );

      const gone = yield* waitUntilGone(created.api.serviceId);
      expect(gone).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:volume",
      "live",
    ],
    timeout: 480_000,
  },
);

inPartition(
  "rejects waitForChecks on a non-repo service before cloud writes",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const refused = yield* stack
        .deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            return yield* Railway.Service("BadChecks", {
              project,
              environment,
              image: "hashicorp/http-echo",
              publicDomain: false,
              waitForChecks: true,
            });
          }),
        )
        .pipe(Effect.flip);
      expect(refused).toMatchObject({ _tag: "Railway.ServiceSourceInvalid" });
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: ["provider:railway", "provider:railway:service", "live"],
    timeout: 120_000,
  },
);

// Deploys a real repo, so it takes an explicit one instead of the first
// repo the GitHub connection lists: RAILWAY_TEST_GITHUB_REPO=owner/name,
// built from its `main` branch.
const checksRepo = process.env.RAILWAY_TEST_GITHUB_REPO;

test.provider.skipIf(checksRepo === undefined)(
  "wait for checks on a github repo service",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (waitForChecks: boolean | undefined) =>
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const api = yield* Railway.Service("Checks", {
            project,
            environment,
            repo: checksRepo!,
            branch: "main",
            waitForChecks,
          });
          return { api };
        });
      const observed = (api: { projectId: string; environmentId: string; serviceId: string }) =>
        readEnvironmentConfig(api.environmentId, api.projectId).pipe(
          Effect.flatMap((row) => serviceCheckSuites(row.config, api.serviceId)),
        );

      const enabled = program(true);
      const on = yield* stack.deploy(enabled);
      expect(on.api.waitForChecks).toBe(true);
      expect(yield* observed(on.api)).toBe(true);

      // Deploying the same setting again changes nothing.
      expect((yield* stack.plan(enabled)).resources.Checks?.action).toEqual("noop");

      // `read` agrees with what reconcile returned. Compare only this
      // setting: `deploymentId` moves on while the GitHub build runs.
      const target = { name: stack.name, stage: stack.stage };
      const detectWaitForChecks = Drift.detect(target).pipe(
        Effect.map((result) => result.resources.Checks?.attr?.waitForChecks),
        Effect.provide(stack.state),
      );
      expect(yield* detectWaitForChecks).toBe(true);

      // Turned off in the dashboard: drift reports it and repair restores it.
      yield* withEnvironmentConfigLock(
        on.api.environmentId,
        environmentPatchCommit({
          environmentId: on.api.environmentId,
          commitMessage: "Disable wait for CI out of band",
          patch: { services: { [on.api.serviceId]: { source: { checkSuites: false } } } },
          skipDeploys: true,
        }),
      );
      const drifted = yield* detectWaitForChecks.pipe(
        Effect.repeat({
          until: (value) => value === false,
          schedule: Schedule.spaced("2 seconds"),
          times: 15,
        }),
      );
      expect(drifted).toBe(false);
      yield* Drift.repair(target).pipe(Effect.provide(stack.state));
      expect(yield* observed(on.api)).toBe(true);

      // Omitted leaves the setting as it is.
      const kept = yield* stack.deploy(program(undefined));
      expect(kept.api.serviceId).toEqual(on.api.serviceId);
      expect(kept.api.waitForChecks).toBe(true);
      expect(yield* observed(kept.api)).toBe(true);

      const off = yield* stack.deploy(program(false));
      expect(off.api.serviceId).toEqual(on.api.serviceId);
      expect(off.api.waitForChecks).toBe(false);
      expect(yield* observed(off.api)).toBe(false);

      yield* stack.destroy();
      expect(yield* waitUntilGone(on.api.serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 180_000,
  },
);

// Stand-in for the multi-region case above when `--fast` skips it.
inPartition.skipIf(!process.env.FAST)(
  "pin a service to a region and move it",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const region = "europe-west4-drams3a";
      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const api = yield* Railway.Service("Region", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
            region,
          });
          return { api };
        }),
      );

      expect(created.api.region).toEqual(region);
      const createdRegions = yield* placedRegions(created.api);
      expect(createdRegions).toEqual([region]);

      const moved = "us-west2";
      const updated = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const api = yield* Railway.Service("Region", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
            region: moved,
          });
          return { api };
        }),
      );

      expect(updated.api.serviceId).toEqual(created.api.serviceId);
      expect(updated.api.region).toEqual(moved);
      const updatedRegions = yield* placedRegions(updated.api);
      expect(updatedRegions).toEqual([moved]);

      yield* stack.destroy();

      const gone = yield* waitUntilGone(created.api.serviceId);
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
    timeout: 180_000,
  },
);

const readVolumeMount = Query.fn((id: string) => {
  const instance = RailwayApi.volumeInstance({ id });
  return { serviceId: instance.serviceId, deletedAt: instance.deletedAt };
});

const readCustomDomainDeleted = Query.fn((id: string, projectId: string) => ({
  deletedAt: RailwayApi.customDomain({ id, projectId }).deletedAt,
}));

const liveTcpProxyIds = (environmentId: string, serviceId: string) =>
  Query.fn(() =>
    RailwayApi.tcpProxies({ environmentId, serviceId }).pipe(
      Query.map((proxy) => ({ id: proxy.id, deletedAt: proxy.deletedAt })),
    ),
  )().pipe(
    Effect.map((proxies) =>
      proxies.filter((proxy) => proxy.deletedAt == null).map((proxy) => proxy.id),
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as string[])),
  );

inPartition(
  "children of a Service deleted outside alchemy redeploy onto a new one and destroy",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const { environment } = yield* sharedPartition;
      const hostname = `${testName("parent")}.alchemy-test-2.us`;
      const program = Effect.gen(function* () {
        const { project, environment } = yield* sharedPartition;
        const api = yield* Railway.Service("Api", {
          project,
          environment,
          image: "hashicorp/http-echo",
          port: 5678,
          publicDomain: false,
        });
        const tcp = yield* Railway.TcpProxy("Tcp", {
          service: api,
          environment,
          applicationPort: 5678,
        });
        const domain = yield* Railway.CustomDomain("Www", {
          service: api,
          environment,
          domain: hostname,
          targetPort: 5678,
        });
        const variable = yield* Railway.Variable("Greeting", {
          project,
          environment,
          service: api,
          name: "GREETING",
          value: "hello",
        });
        const data = yield* Railway.Volume("Data", {
          project,
          environment,
          service: api,
          mountPath: "/data",
        });
        return { api, tcp, domain, variable, data };
      });

      const before = yield* stack.deploy(program);
      const oldServiceId = before.api.serviceId;
      expect({
        tcp: before.tcp.serviceId,
        domain: before.domain.serviceId,
        variable: before.variable.serviceId,
      }).toEqual({ tcp: oldServiceId, domain: oldServiceId, variable: oldServiceId });

      yield* deleteService(oldServiceId);
      expect(yield* waitUntilGone(oldServiceId)).toEqual("gone");

      const after = yield* stack.deploy(program, { force: true });
      const newServiceId = after.api.serviceId;
      expect(newServiceId).not.toEqual(oldServiceId);
      const mount = yield* readVolumeMount(after.data.volumeInstanceId);
      expect({
        tcp: after.tcp.serviceId,
        domain: after.domain.serviceId,
        variable: after.variable.serviceId,
        volume: mount.serviceId,
        volumeDeleted: mount.deletedAt != null,
      }).toEqual({
        tcp: newServiceId,
        domain: newServiceId,
        variable: newServiceId,
        volume: newServiceId,
        volumeDeleted: false,
      });

      yield* stack.destroy();
      expect(yield* waitUntilGone(newServiceId)).toEqual("gone");
      expect(yield* liveTcpProxyIds(environment.environmentId, newServiceId)).toEqual([]);
      expect(yield* waitUntilVolumeGone(after.data.volumeInstanceId)).toEqual("gone");
      expect(
        yield* readCustomDomainDeleted(after.domain.customDomainId, after.domain.projectId).pipe(
          Effect.map((domain) => domain.deletedAt != null),
          Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
        ),
      ).toBe(true);
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:customdomain",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:tcpproxy",
      "provider:railway:variable",
      "provider:railway:volume",
      "live",
    ],
    timeout: 240_000,
  },
);

inPartition(
  "destroy deletes a Service whose delete Railway is still running",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
          });
          return { api };
        }),
      );
      const { serviceId, environmentId } = created.api;

      // Both deletion orders (destroy first or out-of-band delete first) must settle to "gone".
      yield* Effect.all([stack.destroy(), Effect.result(deleteService(serviceId, environmentId))], {
        concurrency: 2,
      });

      expect(yield* waitUntilInstanceGone(environmentId, serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:service", "live"],
    timeout: 120_000,
  },
);

const readTracingSwitches = Query.fn((environmentId: string, serviceId: string) => {
  const instance = RailwayApi.serviceInstance({ environmentId, serviceId });
  return {
    tracingEnabled: instance.tracingEnabled,
    autoInstrumentationEnabled: instance.autoInstrumentationEnabled,
  };
});

const readEdgeRules = Query.fn((environmentId: string, serviceId: string) =>
  RailwayApi.serviceInstance({ environmentId, serviceId }).edgeConfig.pipe(
    Query.map((config) => ({ edgeRules: config.edgeRules })),
  ),
);

const liveRules = (environmentId: string, serviceId: string) =>
  readEdgeRules(environmentId, serviceId).pipe(
    Effect.map((config) => {
      const rules = (config?.edgeRules as { rules?: unknown } | null | undefined)?.rules;
      return Array.isArray(rules) ? (rules as Array<Record<string, unknown>>) : [];
    }),
  );

// Slow, so left out under FAST: the pre-deploy timeout steps each redeploy nginx, and the edge-rule
// steps make six more deploys with requests through Railway's edge.
inPartition.skipIf(!!process.env.FAST)(
  "set, change, keep, and clear the pre-deploy timeout and edge rules",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const block = (path: string, status: number) => ({
        description: `Block ${path}`,
        priority: 10,
        if: { attr: "http.path" as const, op: "matches" as const, value: `${path}*` },
        then: { action: "block" as const, params: { status, body: "edge-blocked" } },
      });
      const program = (
        props: {
          timeoutSeconds?: number | null;
          edgeRules?: Railway.EdgeRule[] | null;
        } = {},
      ) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          // http-echo has no shell for the pre-deploy command.
          const api = yield* Railway.Service("Edge", {
            project,
            environment,
            image: "nginx:alpine",
            port: 80,
            healthcheckPath: "/",
            preDeploy:
              props.timeoutSeconds === undefined
                ? { command: "echo predeploy" }
                : { command: "echo predeploy", timeoutSeconds: props.timeoutSeconds },
            ...(props.edgeRules === undefined ? {} : { edgeRules: props.edgeRules }),
          });
          return { api };
        });
      // Railway returns the command as a string or a one-element list.
      const readPreDeploy = (environmentId: string, serviceId: string) =>
        readServiceInstance(environmentId, serviceId).pipe(
          Effect.map((instance) => ({
            command: [instance.preDeployCommand].flat(),
            timeoutSeconds: instance.preDeployTimeoutSeconds,
          })),
        );
      const command = ["echo predeploy"];
      const client = yield* HttpClient.HttpClient;
      const statusOf = (url: string, expected: number) =>
        client.get(url).pipe(
          Effect.map((res) => res.status),
          Effect.filterOrFail(
            (status) => status === expected,
            (status) => new NotServing({ status, body: "" }),
          ),
          // Railway edge-rule propagation to the live edge takes up to ~45s after deploy.
          Effect.retry({ schedule: Schedule.spaced("5 seconds"), times: 10 }),
        );

      const set = yield* stack.deploy(
        program({ timeoutSeconds: 120, edgeRules: [block("/blocked", 403)] }),
      );
      const { environmentId, serviceId, url } = set.api;
      expect(yield* readPreDeploy(environmentId, serviceId)).toEqual({
        command,
        timeoutSeconds: 120,
      });
      const first = yield* liveRules(environmentId, serviceId);
      expect(first.length).toEqual(1);
      expect(first[0]).toMatchObject({ priority: 10, then: { action: "block" } });
      expect(yield* statusOf(`${url}/blocked`, 403)).toEqual(403);

      yield* stack.deploy(program({ timeoutSeconds: 600 }));
      expect(yield* readPreDeploy(environmentId, serviceId)).toEqual({
        command,
        timeoutSeconds: 600,
      });

      yield* stack.deploy(program());
      expect(yield* readPreDeploy(environmentId, serviceId)).toEqual({
        command,
        timeoutSeconds: 600,
      });

      const invalid = yield* Effect.flip(stack.deploy(program({ timeoutSeconds: 3601 })));
      assert(invalid instanceof Railway.ServicePreDeployTimeoutInvalid);
      expect(invalid.timeoutSeconds).toEqual(3601);
      expect(yield* readPreDeploy(environmentId, serviceId)).toEqual({
        command,
        timeoutSeconds: 600,
      });

      yield* stack.deploy(program({ timeoutSeconds: null }));
      expect(yield* readPreDeploy(environmentId, serviceId)).toEqual({
        command,
        timeoutSeconds: null,
      });

      yield* stack.deploy(program({ edgeRules: [block("/teapot", 418)] }));
      const second = yield* liveRules(environmentId, serviceId);
      expect(second.length).toEqual(1);
      expect(second[0]).toMatchObject({ if: { value: "/teapot*" } });
      expect(yield* statusOf(`${url}/teapot`, 418)).toEqual(418);

      // The same rules write nothing: Railway would assign a new rule id. Another prop changes
      // so the deploy reaches reconcile.
      yield* stack.deploy(program({ edgeRules: [block("/teapot", 418)], timeoutSeconds: 300 }));
      expect((yield* liveRules(environmentId, serviceId))[0]?.id).toEqual(second[0]?.id);

      // Dropping the status override is a change.
      yield* stack.deploy(
        program({
          edgeRules: [{ ...block("/teapot", 418), then: { action: "block" } }],
          timeoutSeconds: 300,
        }),
      );
      const bare = yield* liveRules(environmentId, serviceId);
      expect(bare.length).toEqual(1);
      expect(bare[0]?.then).not.toMatchObject({ params: { status: 418 } });

      const refused = yield* Effect.flip(
        stack.deploy(program({ edgeRules: [block("/bad", 200)] })),
      );
      assert(refused instanceof Railway.ServiceEdgeRulesInvalid);
      expect(refused.diagnostics.length).toBeGreaterThan(0);
      expect((yield* liveRules(environmentId, serviceId))[0]).toMatchObject({
        if: { value: "/teapot*" },
      });

      // Omitting `edgeRules` leaves the live rules alone.
      yield* stack.deploy(program());
      expect((yield* liveRules(environmentId, serviceId))[0]).toMatchObject({
        if: { value: "/teapot*" },
      });

      // Explicit `edgeRules: []` clears the live rules.
      yield* stack.deploy(program({ edgeRules: [] }));
      expect(yield* liveRules(environmentId, serviceId)).toEqual([]);
      expect(yield* statusOf(`${url}/teapot`, 404)).toEqual(404);

      yield* stack.destroy();
      expect(yield* waitUntilGone(serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 480_000,
  },
);

// A user-given name is not the generated shape, so only the stage's claim marks the service as this create's.
test.provider(
  "a named Service whose create is interrupted once the service exists is deleted by destroy",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const NAME = testName("ir-named");
      const project = yield* stack.deploy(suiteProject);
      const environment = yield* fixtureEnvironment(project.projectId, "named", stack.stage);

      const service = yield* interruptOnceFound(
        stack.deploy(
          Railway.Service("InterruptedNamed", {
            project,
            environment: { environmentId: environment.id },
            name: NAME,
            image: "nginx:alpine",
          }),
        ),
        projectServices(project.projectId, (row) => ({
          id: row.id,
          name: row.name,
          deletedAt: row.deletedAt,
        })).pipe(
          Effect.map((services) =>
            services.find((row) => row.name === NAME && row.deletedAt == null),
          ),
        ),
      );

      yield* stack.destroy();
      expect(yield* waitUntilGone(service.id)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), Effect.scoped, logLevel),
  {
    tags: ["provider:railway", "provider:railway:service", "live"],
    timeout: 240_000,
  },
);

test.provider(
  "a second Service declared with an existing Service's name is refused without adopt",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const NAME = testName("dup-named");
      const project = yield* stack.deploy(suiteProject);
      const environment = yield* fixtureEnvironment(project.projectId, "dup", stack.stage);
      const declare = (logicalId: string) =>
        Railway.Service(logicalId, {
          project,
          environment: { environmentId: environment.id },
          name: NAME,
          image: "nginx:alpine",
        });

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          return { first: yield* declare("First") };
        }),
      );

      const refused = yield* stack
        .deploy(
          Effect.gen(function* () {
            return { first: yield* declare("First"), second: yield* declare("Second") };
          }),
        )
        .pipe(Effect.flip);
      expect(refused).toBeInstanceOf(OwnedBySomeoneElse);
      expect(refused).toMatchObject({ resourceType: "Railway.Service", logicalId: "Second" });

      yield* stack.destroy();
      expect(yield* waitUntilGone(created.first.serviceId)).toEqual("gone");
    }).pipe(Effect.scoped, logLevel),
  {
    tags: ["provider:railway", "provider:railway:service", "live"],
    timeout: 240_000,
  },
);

// Railway refuses the second of two creates of one name with RailwayNameTaken or a bare "Problem
// processing request", and may list the first's service only a moment later.
test.provider(
  "two stacks creating a service with one user-given name at once leave one service, and the other fails with OwnedBySomeoneElse",
  (stack) => {
    const rival = TestCore.scratchStack(
      { providers: Railway.providers(), stage: stack.stage },
      "RailwayServiceNameRace",
      "test/Railway/Service.test.ts",
    );
    const NAME = testName("race");
    return Effect.gen(function* () {
      yield* stack.destroy();
      yield* rival.destroy();
      const project = yield* stack.deploy(suiteProject);
      const environment = yield* fixtureEnvironment(project.projectId, "race", stack.stage);
      const racer = Railway.Service("Racer", {
        project,
        environment: { environmentId: environment.id },
        name: NAME,
        image: "nginx:alpine",
      });

      const results = yield* Effect.all(
        [stack.deploy(racer).pipe(Effect.result), rival.deploy(racer).pipe(Effect.result)],
        { concurrency: 2 },
      );
      expect(
        results
          .map((result) =>
            Result.isSuccess(result)
              ? "created"
              : result.failure instanceof OwnedBySomeoneElse
                ? "refused"
                : String(result.failure),
          )
          .sort(),
      ).toEqual(["created", "refused"]);
      const [ours, theirs] = results;
      const winner = Result.isSuccess(ours)
        ? ours.success
        : Result.isSuccess(theirs)
          ? theirs.success
          : undefined;
      assert(winner !== undefined);
      const services = yield* projectServices(project.projectId, (row) => ({
        id: row.id,
        name: row.name,
        deletedAt: row.deletedAt,
      }));
      expect(
        services.filter((row) => row.name === NAME && row.deletedAt == null).map((row) => row.id),
      ).toEqual([winner.serviceId]);

      const winnerStack = Result.isSuccess(ours) ? stack : rival;
      const loser = Result.isSuccess(ours) ? rival : stack;
      const adopted = yield* loser.deploy(racer.pipe(adopt(true)));
      expect(adopted.serviceId).toEqual(winner.serviceId);

      yield* loser.destroy();
      yield* winnerStack.destroy();
      expect(yield* waitUntilGone(winner.serviceId)).toEqual("gone");
    }).pipe(
      // A cleanup retry destroys both; a second pass destroys whichever held ownership first.
      Effect.ensuring(
        Effect.all(
          [
            rival.destroy().pipe(Effect.ignore),
            stack.destroy().pipe(Effect.ignore),
            rival.destroy().pipe(Effect.ignore),
          ],
          { concurrency: 1 },
        ),
      ),
      Effect.scoped,
      logLevel,
    );
  },
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 240_000,
  },
);

describe("deployments", () => {
  const failingBuildDir = `${import.meta.dirname}/fixtures/failing-build`;

  inPartition(
    "a failed build surfaces the build log",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        const error = yield* Effect.flip(
          stack.deploy(
            Effect.gen(function* () {
              const { project, environment } = yield* sharedPartition;
              return yield* Railway.Service("Broken", {
                project,
                environment,
                context: failingBuildDir,
                port: 80,
                publicDomain: false,
              });
            }),
          ),
        );

        assert(error instanceof Railway.ServiceDeployFailed);
        // Railway drops the last seconds of a failing step's stdout and can deliver "Build Failed" later,
        // so the case asserts the lines Railway always keeps.
        expect(error.message).toMatch(/\[info\] filler line \d+/);
        expect(error.message).not.toContain("[info] filler line 1\n");

        yield* stack.destroy();
        expect(yield* waitUntilGone(error.serviceId)).toEqual("gone");
      }).pipe(logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:project",
        "provider:railway:projectenvironment",
        "provider:railway:service",
        "live",
      ],
      timeout: 180_000,
    },
  );

  inPartition(
    "a redeploy that fails is reported, not the deployment it replaced",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        const program = (image: string) =>
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            return yield* Railway.Service("Redeploy", {
              project,
              environment,
              image,
              port: 5678,
              publicDomain: false,
            });
          });
        const created = yield* stack.deploy(program("hashicorp/http-echo"));

        // Reading `latestDeployment` straight after the deploy call still shows the previous SUCCESS.
        const error = yield* Effect.flip(
          stack.deploy(program("ghcr.io/alchemy-run/alchemy-railway-missing-image:0")),
        );
        assert(error instanceof Railway.ServiceDeployFailed);
        expect(error.serviceId).toEqual(created.serviceId);

        yield* stack.destroy();
        expect(yield* waitUntilGone(created.serviceId)).toEqual("gone");
      }).pipe(logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:project",
        "provider:railway:projectenvironment",
        "provider:railway:service",
        "live",
      ],
      timeout: 180_000,
    },
  );

  test.provider(
    "a service create Railway refuses fails with Railway's reason",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();
        const refusedName = testName("refused-service").padEnd(300, "s");

        const refused = yield* stack
          .deploy(
            Effect.gen(function* () {
              const project = yield* suiteProject;
              return yield* Railway.Service("Refused", {
                project,
                image: "redis:7-alpine",
                name: refusedName,
              });
            }),
          )
          .pipe(Effect.flip);
        expect(refused.message).toContain("Invalid service name");

        yield* stack.destroy();
      }).pipe(logLevel),
    {
      tags: ["provider:railway", "provider:railway:project", "provider:railway:service", "live"],
      timeout: 120_000,
    },
  );

  const setServiceImage = Query.fn((environmentId: string, serviceId: string, image: string) =>
    RailwayApi.serviceInstanceUpdate({ environmentId, serviceId, input: { source: { image } } }),
  );

  const redeployServiceInstance = Query.fn((environmentId: string, serviceId: string) =>
    RailwayApi.serviceInstanceDeployV2({ environmentId, serviceId }),
  );

  // A refresh keeps the recorded deployment through Railway's own rollouts, but a newer failed one must show.
  inPartition(
    "a refresh reports a newer deployment that failed",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        const created = yield* stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            return yield* Railway.Service("Rollout", {
              project,
              environment,
              image: "hashicorp/http-echo",
              port: 5678,
              publicDomain: false,
            });
          }),
        );
        expect(created.deploymentId).toEqual(expect.any(String));
        expect(
          (yield* readLatestDeployment(created.environmentId, created.serviceId)).latestDeployment
            ?.status,
        ).toEqual("SUCCESS");

        yield* setServiceImage(
          created.environmentId,
          created.serviceId,
          "ghcr.io/alchemy-run/alchemy-railway-missing-image:0",
        );
        yield* redeployServiceInstance(created.environmentId, created.serviceId);
        const latest = yield* readLatestDeployment(created.environmentId, created.serviceId).pipe(
          Effect.repeat({
            schedule: Schedule.spaced("10 seconds"),
            until: ({ latestDeployment }) =>
              latestDeployment != null &&
              latestDeployment.id !== created.deploymentId &&
              latestDeployment.status === "FAILED",
            times: 9,
          }),
        );
        const failed = latest.latestDeployment;
        assert(failed != null);
        expect(failed.id).not.toEqual(created.deploymentId);
        // An image Railway cannot pull fails the deployment; it never starts, so it cannot crash.
        expect(failed.status).toEqual("FAILED");

        const detected = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
        const rollout = detected.resources.Rollout;
        expect({
          action: rollout?.action,
          deploymentId: rollout?.attr?.deploymentId,
        }).toEqual({
          action: "drifted",
          deploymentId: failed.id,
        });

        yield* stack.destroy();
        expect(yield* waitUntilGone(created.serviceId)).toEqual("gone");
      }).pipe(logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:project",
        "provider:railway:projectenvironment",
        "provider:railway:service",
        "live",
      ],
      timeout: 300_000,
    },
  );

  // Railway commits a new service's staged patch 6-35 s later with a deployment of its own, and stops
  // ours (REMOVED) when that lands after reconcile started.
  inPartition.skipIf(!!process.env.FAST)(
    "fresh services and databases deployed together settle on the deployment that serves",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        const created = yield* stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const service = yield* Railway.Service("FreshA", {
              project,
              environment,
              image: "hashicorp/http-echo",
              port: 5678,
              publicDomain: false,
            });
            const pg = yield* Railway.Postgres("FreshPg", { project, environment, public: false });
            const redis = yield* Railway.Redis("FreshRedis", { project, environment });
            return {
              resources: [service, pg, redis].map((resource) => ({
                serviceId: resource.serviceId,
                environmentId: resource.environmentId,
              })),
            };
          }),
        );

        for (const resource of created.resources) {
          // Railway's own deployment may land after the deploy returned, so read until it settles.
          const { latestDeployment } = yield* readLatestDeployment(
            resource.environmentId,
            resource.serviceId,
          ).pipe(
            Effect.repeat({
              schedule: Schedule.spaced("10 seconds"),
              until: ({ latestDeployment }) => latestDeployment?.status === "SUCCESS",
              times: 9,
            }),
          );
          expect(latestDeployment?.status).toEqual("SUCCESS");
        }

        yield* stack.destroy();
        for (const resource of created.resources) {
          expect(yield* waitUntilGone(resource.serviceId)).toEqual("gone");
        }
      }).pipe(logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:project",
        "provider:railway:projectenvironment",
        "provider:railway:service",
        "provider:railway:postgres",
        "provider:railway:redis",
        "live",
      ],
      timeout: 240_000,
    },
  );
});

describe("environments", () => {
  test.provider(
    "deleting one environment's service keeps its instances in other environments, and destroying it with a fork of its environment deletes it",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        // Railway keeps one service per project with an instance per environment.
        const created = yield* stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* suitePartition;
            const staging = yield* Railway.Environment("Staging", { project });
            const prod = yield* Railway.Service("WebProd", {
              project,
              environment,
              image: "hashicorp/http-echo",
              port: 5678,
              publicDomain: false,
            });
            const stage = yield* Railway.Service("WebStaging", {
              project,
              environment: staging,
              name: prod.name,
              image: "hashicorp/http-echo",
              port: 5678,
              publicDomain: false,
            });
            const fork = yield* Railway.Environment("Fork", {
              project,
              sourceEnvironmentId: environment.environmentId,
            });
            return { prod, stage, fork };
          }),
        );
        expect(created.stage.serviceId).toEqual(created.prod.serviceId);
        expect(created.stage.environmentId).not.toEqual(created.prod.environmentId);
        // The instance added to the fresh environment exists once deploy returns.
        const stagingInstance = yield* readServiceInstance(
          created.stage.environmentId,
          created.stage.serviceId,
        );
        expect(stagingInstance.serviceId).toEqual(created.stage.serviceId);
        const forkInstance = yield* readServiceInstance(
          created.fork.environmentId,
          created.prod.serviceId,
        );
        expect(forkInstance.serviceId).toEqual(created.prod.serviceId);

        const stagingRuns = yield* environmentDeployments({
          projectId: created.stage.projectId,
          environmentId: created.stage.environmentId,
        });
        expect(stagingRuns.map((run) => run.id)).toEqual([created.stage.deploymentId]);

        yield* deleteService(created.stage.serviceId, created.stage.environmentId);
        expect(
          yield* waitUntilInstanceGone(created.stage.environmentId, created.stage.serviceId),
        ).toEqual("gone");

        const detected = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
        expect({
          stage: detected.resources.WebStaging?.action,
          prod: detected.resources.WebProd?.action,
        }).toEqual({ stage: "missing", prod: "unchanged" });

        yield* stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* suitePartition;
            yield* Railway.Environment("Staging", { project });
            const prod = yield* Railway.Service("WebProd", {
              project,
              environment,
              image: "hashicorp/http-echo",
              port: 5678,
              publicDomain: false,
            });
            yield* Railway.Environment("Fork", {
              project,
              sourceEnvironmentId: environment.environmentId,
            });
            return { prod };
          }),
        );

        const service = yield* readService(created.prod.serviceId);
        expect(service.deletedAt).toBeNull();
        const prodInstance = yield* readServiceInstance(
          created.prod.environmentId,
          created.prod.serviceId,
        );
        expect(prodInstance.serviceId).toEqual(created.prod.serviceId);

        // WebProd and Fork destroy concurrently; wait for Railway's ~5s async orphan cleanup.
        yield* stack.destroy();
        expect(yield* waitUntilGone(created.prod.serviceId)).toEqual("gone");
      }).pipe(logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:project",
        "provider:railway:projectenvironment",
        "provider:railway:service",
        "live",
      ],
      timeout: 300_000,
    },
  );

  // `created` goes to an environment the same deploy creates. `keepMoved` keeps that environment
  // declared while the Service is replaced out of it.
  const environmentProgram = (
    environment: "omitted" | "partition" | "primary" | "created",
    keepMoved = false,
  ) =>
    Effect.gen(function* () {
      const { project, environment: partition } = yield* sharedPartition;
      const created =
        environment === "created" || keepMoved
          ? yield* Railway.Environment("Moved", { project })
          : undefined;
      const api = yield* Railway.Service("Api", {
        project,
        ...(environment === "partition"
          ? { environment: partition }
          : environment === "primary"
            ? { environment: project }
            : environment === "created" && created !== undefined
              ? { environment: created }
              : {}),
        image: "hashicorp/http-echo",
        port: 5678,
        publicDomain: false,
      });
      return { project, partition, created, api };
    });

  inPartition(
    "a Service moved to an environment created in the same deploy is replaced there, and one with no environment plans by its project's primary environment",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        const staged = yield* stack.deploy(environmentProgram("partition"));
        expect(staged.api.environmentId).toEqual(staged.partition.environmentId);

        const explicit = yield* stack.plan(environmentProgram("primary"));
        const fallback = yield* stack.plan(environmentProgram("omitted"));
        const plan = yield* stack.plan(environmentProgram("created"));
        expect({
          explicit: explicit.resources.Api?.action,
          fallback: fallback.resources.Api?.action,
          created: plan.resources.Api?.action,
        }).toEqual({ explicit: "replace", fallback: "replace", created: "replace" });

        const moved = yield* stack.deploy(environmentProgram("created"));
        expect(moved.created?.environmentId).toEqual(expect.any(String));
        expect(moved.api.environmentId).toEqual(moved.created?.environmentId);
        expect(moved.api.serviceId).not.toEqual(staged.api.serviceId);
        const movedInstance = yield* readServiceInstance(
          moved.api.environmentId,
          moved.api.serviceId,
        );
        expect(movedInstance.environmentId).toEqual(moved.created?.environmentId);
        expect(yield* waitUntilGone(staged.api.serviceId)).toEqual("gone");

        const primary = yield* stack.deploy(environmentProgram("primary", true));
        expect(primary.api.environmentId).toEqual(primary.project.environmentId);
        expect(primary.api.serviceId).not.toEqual(moved.api.serviceId);
        const primaryInstance = yield* readServiceInstance(
          primary.api.environmentId,
          primary.api.serviceId,
        );
        expect(primaryInstance.environmentId).toEqual(primary.project.environmentId);
        expect(yield* waitUntilGone(moved.api.serviceId)).toEqual("gone");

        yield* stack.destroy();
        expect(yield* waitUntilGone(primary.api.serviceId)).toEqual("gone");
      }).pipe(logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:projectenvironment",
        "provider:railway:service",
        "live",
      ],
      timeout: 300_000,
      exclusive: [environmentCreate, "railway:suite-primary"],
    },
  );

  inPartition(
    "creating a service in a secondary environment creates no instance in production",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        const readInstanceOrUndefined = (environmentId: string, serviceId: string) =>
          readServiceInstance(environmentId, serviceId).pipe(
            Effect.catchTag("RailwayNotFound", () => Effect.undefined),
          );

        const created = yield* stack.deploy(
          Effect.gen(function* () {
            const { project, environment: sibling } = yield* sharedPartition;
            const staging = yield* Railway.Environment("ScopedStaging", { project });
            const api = yield* Railway.Service("ScopedOnlyInStaging", {
              project,
              environment: staging,
              image: "hashicorp/http-echo",
              port: 5678,
              publicDomain: false,
            });
            return { project, sibling, staging, api };
          }),
        );

        const stagingInstance = yield* readInstanceOrUndefined(
          created.staging.environmentId,
          created.api.serviceId,
        );
        expect(stagingInstance?.serviceId).toEqual(created.api.serviceId);

        const productionInstance = yield* readInstanceOrUndefined(
          created.project.environmentId,
          created.api.serviceId,
        );
        expect(productionInstance).toBeUndefined();

        const siblingInstance = yield* readInstanceOrUndefined(
          created.sibling.environmentId,
          created.api.serviceId,
        );
        expect(siblingInstance).toBeUndefined();

        yield* stack.destroy();
        expect(yield* waitUntilGone(created.api.serviceId)).toEqual("gone");
      }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:project",
        "provider:railway:projectenvironment",
        "provider:railway:service",
        "live",
      ],
      timeout: 240_000,
      exclusive: environmentCreate,
    },
  );
});

describe("restart policy", () => {
  inPartition(
    "a healthy Service updated to exit 1 under restart NEVER fails the deploy",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        const program = (props: { image: string; startCommand?: string; port?: number }) =>
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const job = yield* Railway.Service("CrashUpdate", {
              project,
              environment,
              ...props,
              restartPolicyType: "NEVER",
              publicDomain: false,
            });
            return { job };
          });
        const healthy = yield* stack.deploy(program({ image: "hashicorp/http-echo", port: 5678 }));

        const outcome = yield* stack
          .deploy(program({ image: "alpine:3.20", startCommand: "sh -c 'echo crash; exit 1'" }))
          .pipe(
            Effect.match({
              onSuccess: (deployed) => ({
                tag: "deployed",
                newDeployment: deployed.job.deploymentId !== healthy.job.deploymentId,
              }),
              onFailure: (error) => ({
                tag: error._tag,
                status: error instanceof Railway.ServiceDeployFailed ? error.status : undefined,
                newDeployment:
                  error instanceof Railway.ServiceDeployFailed &&
                  error.deploymentId !== healthy.job.deploymentId,
              }),
            }),
          );
        expect(outcome).toEqual({
          tag: "Railway.ServiceDeployFailed",
          status: expect.stringMatching(/^(CRASHED|FAILED)$/),
          newDeployment: true,
        });

        yield* stack.destroy();
        expect(yield* waitUntilGone(healthy.job.serviceId)).toEqual("gone");
      }).pipe(logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:project",
        "provider:railway:projectenvironment",
        "provider:railway:service",
        "live",
      ],
      timeout: 180_000,
    },
  );
});

describe("sources", () => {
  const readGithubRepos = Query.fn(() =>
    RailwayApi.githubRepos().pipe(
      Query.map((repo) => ({ fullName: repo.fullName, defaultBranch: repo.defaultBranch })),
    ),
  );

  const localContextDir = `${import.meta.dirname}/fixtures/local-context`;

  inPartition(
    "create, serve, switch to image, and delete a local Docker context service",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        const created = yield* stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const api = yield* Railway.Service("Ctx", {
              project,
              environment,
              context: localContextDir,
              port: 80,
              healthcheckPath: "/",
            });
            return { api };
          }),
        );

        expect(created.api.serviceId).toEqual(expect.any(String));
        expect(created.api.domain).toContain("up.railway.app");
        expect(created.api.url).toEqual(`https://${created.api.domain}`);

        const fromContext = yield* readServiceInstance(
          created.api.environmentId,
          created.api.serviceId,
        );
        expect(fromContext.dockerfilePath).toEqual("Dockerfile");

        const client = yield* HttpClient.HttpClient;
        const body = yield* client.get(created.api.url!).pipe(
          Effect.filterOrFail(
            (res) => res.status === 200,
            (res) => new NotServing({ status: res.status, body: "" }),
          ),
          Effect.flatMap((res) => res.text),
          Effect.retry({ schedule: Schedule.spaced("4 seconds"), times: 10 }),
        );
        expect(typeof body).toEqual("string");
        expect(body.length).toBeGreaterThan(0);

        const updated = yield* stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const api = yield* Railway.Service("Ctx", {
              project,
              environment,
              image: "nginx:alpine",
              port: 80,
              healthcheckPath: "/",
            });
            return { api };
          }),
        );
        expect(updated.api.serviceId).toEqual(created.api.serviceId);

        const fromImage = yield* readServiceInstance(
          updated.api.environmentId,
          updated.api.serviceId,
        );
        expect(fromImage.source?.image).toEqual(expect.stringContaining("nginx:alpine"));

        const afterImage = yield* client.get(updated.api.url!).pipe(
          Effect.filterOrFail(
            (res) => res.status === 200,
            (res) => new NotServing({ status: res.status, body: "" }),
          ),
          Effect.flatMap((res) => res.text),
          Effect.retry({ schedule: Schedule.spaced("4 seconds"), times: 10 }),
        );
        expect(typeof afterImage).toEqual("string");
        expect(afterImage.length).toBeGreaterThan(0);

        yield* stack.destroy();
        expect(yield* waitUntilGone(created.api.serviceId)).toEqual("gone");
      }).pipe(logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:project",
        "provider:railway:projectenvironment",
        "provider:railway:service",
        "live",
      ],
      timeout: 180_000,
    },
  );

  const expectServes = (url: string, expected: string) =>
    Effect.gen(function* () {
      const client = yield* HttpClient.HttpClient;
      return yield* client.get(url).pipe(
        Effect.timeout("10 seconds"),
        Effect.flatMap((res) =>
          res.text.pipe(
            Effect.flatMap((body) =>
              res.status === 200 && body === expected
                ? Effect.succeed(body)
                : Effect.fail(new NotServing({ status: res.status, body })),
            ),
          ),
        ),
        Effect.retry({ schedule: Schedule.spaced("6 seconds"), times: 10 }),
      );
    });

  const suiteEnvPath = `${import.meta.dirname}/fixtures/suite-env.ts`;

  class FixtureImportFailed extends Data.TaggedError("FixtureImportFailed")<{
    readonly path: string;
    readonly cause: unknown;
  }> {}

  const importFixture = <M>(path: string) =>
    Effect.tryPromise({
      try: () => import(path) as Promise<M>,
      catch: (cause) => new FixtureImportFailed({ path, cause }),
    });

  const editedServiceSource = (
    body: string,
  ) => `import { Service } from "@alchemy.run/railway/Service";
import * as Effect from "effect/Effect";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { Partition, Site } from ${JSON.stringify(suiteEnvPath)};

export default class Edited extends Service<Edited>()(
  "Edited",
  { project: Site, environment: Partition, main: import.meta.url },
  Effect.gen(function* () {
    return { fetch: Effect.succeed(HttpServerResponse.text(${JSON.stringify(body)})) };
  }),
) {}
`;

  test.provider(
    "an edit to a main Service's code redeploys it, and switching it to an image drops the /health check",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        yield* fs.makeDirectory(path.resolve(".tmp"), { recursive: true });
        const directory = yield* fs.makeTempDirectoryScoped({
          directory: path.resolve(".tmp"),
          prefix: "railway-edited-service-",
        });
        const main = path.join(directory, "edited.ts");
        yield* fs.writeFileString(main, editedServiceSource("before"));
        const { default: Edited } = yield* importFixture<{ default: typeof TracedApi }>(main);
        const hosted = Effect.gen(function* () {
          const api = yield* Edited;
          return { api };
        });

        const created = yield* stack.deploy(hosted);
        expect(yield* expectServes(created.api.url!, "before")).toEqual("before");

        yield* fs.writeFileString(main, editedServiceSource("after"));
        const edited = yield* stack.plan(hosted);
        expect(edited.resources.Edited?.action).toEqual("update");
        const redeployed = yield* stack.deploy(hosted);
        expect(redeployed.api.serviceId).toEqual(created.api.serviceId);
        expect(redeployed.api.code.hash).not.toEqual(created.api.code.hash);
        expect(yield* expectServes(redeployed.api.url!, "after")).toEqual("after");
        const replanned = yield* stack.plan(hosted);
        expect(replanned.resources.Edited?.action).toEqual("noop");

        const fromMain = yield* readServiceInstance(
          created.api.environmentId,
          created.api.serviceId,
        );
        expect(fromMain.healthcheckPath).toEqual("/health");

        // nginx answers 404 on /health, so a check left behind fails the deploy.
        const switched = yield* stack.deploy(
          Effect.gen(function* () {
            const api = yield* Railway.Service("Edited", {
              project: Site,
              environment: Partition,
              image: "nginx:alpine",
              port: 80,
            });
            return { api };
          }),
        );
        expect(switched.api.serviceId).toEqual(created.api.serviceId);
        const fromImage = yield* readServiceInstance(
          switched.api.environmentId,
          switched.api.serviceId,
        );
        expect({
          // Railway may read a cleared path back as "".
          healthcheckPath: fromImage.healthcheckPath || null,
          image: fromImage.source?.image,
        }).toEqual({ healthcheckPath: null, image: expect.stringContaining("nginx:alpine") });

        yield* stack.destroy();
        expect(yield* waitUntilGone(created.api.serviceId)).toEqual("gone");
      }).pipe(Effect.scoped, logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:projectenvironment",
        "provider:railway:service",
        "live",
      ],
      timeout: 300_000,
    },
  );

  // Railway builds a context Dockerfile's cache mounts only when their ids start with the Service id.
  const cacheMountContextDir = `${import.meta.dirname}/fixtures/cache-mount`;

  inPartition(
    "a context Dockerfile with cache mounts builds on Railway",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        const deployed = yield* stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const cached = yield* Railway.Service("CacheMount", {
              project,
              environment,
              context: cacheMountContextDir,
              publicDomain: false,
            });
            return { cached };
          }),
        );
        expect(deployed.cached.deploymentId).toEqual(expect.any(String));
        expect(
          (yield* readLatestDeployment(deployed.cached.environmentId, deployed.cached.serviceId))
            .latestDeployment?.status,
        ).toEqual("SUCCESS");

        yield* stack.destroy();
        expect(yield* waitUntilGone(deployed.cached.serviceId)).toEqual("gone");
      }).pipe(logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:projectenvironment",
        "provider:railway:service",
        "live",
      ],
      timeout: 240_000,
    },
  );

  // GitHub repo source requires a GitHub App connection on the Railway
  // account. The probe always runs and pins the typed gate tag. The
  // lifecycle is opt-in via RAILWAY_TEST_GITHUB=1.
  const githubEntitled = !!process.env.RAILWAY_TEST_GITHUB;

  test.provider.skipIf(githubEntitled)(
    "unconnected GitHub surfaces a typed entitlement error",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        // Railway answers an unconnected GitHub App with the same `Not Authorized` as any other auth failure.
        const result = yield* Effect.result(readGithubRepos());
        assert(Result.isFailure(result));
        expect(result.failure._tag).toEqual("RailwayForbidden");

        yield* stack.destroy();
      }).pipe(logLevel),
    { tags: ["provider:railway", "provider:railway:service", "live"], timeout: 120_000 },
  );

  test.provider.skipIf(!githubEntitled)(
    "create a github repo service",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        const repos = yield* readGithubRepos();
        const repo = repos[0];
        expect(repo).toBeDefined();
        expect(repo!.fullName.length).toBeGreaterThan(0);

        const created = yield* stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* suitePartition;
            const api = yield* Railway.Service("Api", {
              project,
              environment,
              repo: repo!.fullName,
              branch: repo!.defaultBranch,
            });
            return { project, environment, api };
          }),
        );

        expect(created.api.serviceId).toEqual(expect.any(String));
        expect(created.api.repo).toEqual(repo!.fullName);

        const instance = yield* readServiceInstance(
          created.api.environmentId,
          created.api.serviceId,
        );
        expect(instance.source?.repo).toEqual(repo!.fullName);

        yield* stack.destroy();

        const gone = yield* waitUntilGone(created.api.serviceId);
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

  // Fixture repo: its default branch has no Dockerfile, so a deployment
  // Railway starts from it (with Railpack) fails. Only `fixtureBranch` has
  // `fixtureDockerfile`, an http-echo image answering `fixtureBody`.
  const fixtureRepo = "alchemy-run/railway-test-fixture";
  const fixtureBranch = "dockerfile";
  const fixtureDockerfile = "docker/echo.Dockerfile";
  const fixtureBody = "alchemy railway dockerfile branch";

  const readServiceDeployments = (environmentId: string, serviceId: string) =>
    collect(
      RailwayApi.deployments({ first: 20, input: { environmentId, serviceId } }).pipe(
        Query.map((deployment) => ({
          id: deployment.id,
          createdAt: deployment.createdAt,
          status: deployment.status,
          meta: deployment.meta,
        })),
      ),
    );

  test.provider.skipIf(!githubEntitled)(
    "a new repo service first deploys its branch and Dockerfile",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        const created = yield* stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* suitePartition;
            const api = yield* Railway.Service("Branch", {
              project,
              environment,
              repo: fixtureRepo,
              branch: fixtureBranch,
              dockerfilePath: fixtureDockerfile,
              port: 5678,
            });
            return { api };
          }),
        );

        const instance = yield* readServiceInstance(
          created.api.environmentId,
          created.api.serviceId,
        );
        expect(instance.source?.repo).toEqual(fixtureRepo);
        expect(instance.dockerfilePath).toEqual(fixtureDockerfile);

        // Before the fix, serviceCreate attached the repo first and Railway
        // deployed the default branch with Railpack before the branch and
        // Dockerfile were set. Every deployment must come from the branch.
        const deployments = yield* readServiceDeployments(
          created.api.environmentId,
          created.api.serviceId,
        );
        expect(deployments.length).toBeGreaterThan(0);
        const first = deployments.toSorted((a, b) => a.createdAt.localeCompare(b.createdAt))[0]!;
        expect(first.meta).toMatchObject({ branch: fixtureBranch });
        for (const deployment of deployments) {
          expect(deployment.meta).toMatchObject({ branch: fixtureBranch });
        }

        const client = yield* HttpClient.HttpClient;
        const body = yield* client.get(created.api.url!).pipe(
          Effect.filterOrFail(
            (res) => res.status === 200,
            (res) => new NotServing({ status: res.status, body: "" }),
          ),
          Effect.flatMap((res) => res.text),
          Effect.retry({ schedule: Schedule.spaced("5 seconds"), times: 12 }),
        );
        expect(body.trim()).toEqual(fixtureBody);

        yield* stack.destroy();

        const gone = yield* waitUntilGone(created.api.serviceId);
        expect(gone).toEqual("gone");
      }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:project",
        "provider:railway:projectenvironment",
        "provider:railway:service",
        "live",
      ],
      timeout: 300_000,
    },
  );
});

describe("variables", () => {
  test.provider(
    "a Redacted value read through the runtime context is Redacted at runtime",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        const created = yield* stack.deploy(
          Effect.gen(function* () {
            const secret = yield* RuntimeSecret;
            const api = yield* RedactedRuntimeApi;
            return { secret, api };
          }),
        );

        const token = created.api.rpcToken;
        expect(Redacted.isRedacted(token)).toBe(true);
        expect(Redacted.value(token).length).toBeGreaterThanOrEqual(32);
        expect(JSON.stringify(created)).not.toContain(Redacted.value(token));

        const client = yield* HttpClient.HttpClient;
        const body = yield* client.get(created.api.url!).pipe(
          Effect.flatMap((res) =>
            res.status === 200
              ? res.json
              : res.text.pipe(
                  Effect.flatMap((body) =>
                    Effect.fail(new NotServing({ status: res.status, body })),
                  ),
                ),
          ),
          Effect.retry({
            while: (error) =>
              error._tag === "NotServing" ||
              (error._tag === "HttpClientError" && error.reason._tag === "TransportError"),
            schedule: Schedule.spaced("5 seconds"),
            times: 12,
          }),
        );
        expect(body).toEqual({
          isRedacted: true,
          sha256: yield* sha256(Redacted.value(created.secret.text)),
          plainText: "plain-text",
          plainSecret: "plain-secret",
        });

        yield* stack.destroy();
        expect(yield* waitUntilGone(created.api.serviceId)).toEqual("gone");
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
});

// Needs `RAILWAY_TEST_PROJECT_TOKEN`, a project token for an empty project kept for this test. It is
// read here, never from `RAILWAY_TOKEN`, so the rest of the suite keeps the account token.
const projectToken = process.env.RAILWAY_TEST_PROJECT_TOKEN;
const projectRailway = railwayWith(projectToken ?? "", "project");
const projectScoped = Test.make({ limit: railwayApi, providers: providersWith(projectRailway) });

const myEmail = Query.fn(() => ({ email: RailwayApi.me().email }));

const projectTokenScope = Query.fn(() => {
  const token = RailwayApi.projectToken();
  return {
    projectId: token.projectId,
    environmentId: token.environmentId,
    projectName: token.project.name,
    environmentName: token.environment.name,
  };
});

const placed = (ref: Railway.ProjectRef) =>
  Effect.gen(function* () {
    const api = yield* Railway.Service("Api", {
      project: ref,
      image: "hashicorp/http-echo",
      port: 5678,
      publicDomain: false,
    });
    const greeting = yield* Railway.Variable("Greeting", {
      project: ref,
      service: api,
      name: "GREETING",
      value: "hello",
    });
    return { api, greeting };
  });

projectScoped.test.provider.skipIf(!projectToken)(
  "a project token deploys into its own project and refuses a new one",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const me = yield* myEmail().pipe(Effect.provide(projectRailway), Effect.flip);
      expect(me._tag).toEqual("RailwayForbidden");
      const scope = yield* projectTokenScope().pipe(Effect.provide(projectRailway));
      const ref = { projectId: scope.projectId, environmentId: scope.environmentId };

      const { api } = yield* stack.deploy(placed(ref));
      expect(api.projectId).toEqual(scope.projectId);
      expect(api.environmentId).toEqual(scope.environmentId);
      const service = yield* readService(api.serviceId).pipe(Effect.provide(projectRailway));
      expect(service.projectId).toEqual(scope.projectId);
      const variables = yield* readServiceVariables(
        scope.projectId,
        scope.environmentId,
        api.serviceId,
      ).pipe(Effect.provide(projectRailway));
      expect(variables.GREETING).toEqual("hello");

      const refused = yield* stack
        .deploy(
          Effect.gen(function* () {
            yield* placed(ref);
            return { site: yield* Railway.Project("Site", {}) };
          }),
        )
        .pipe(Effect.flip);
      expect(refused).toMatchObject({ _tag: "Railway.WorkspaceScopeRequired" });

      yield* stack.destroy();
      const gone = yield* waitUntilGone(api.serviceId).pipe(Effect.provide(projectRailway));
      expect(gone).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:service",
      "provider:railway:variable",
      "live",
    ],
    timeout: 120_000,
  },
);

// A project token can't answer `me`, so the stack works only if no lookup asks for the workspace.
projectScoped.test.provider.skipIf(!projectToken)(
  "a project token deploys into the project and environment it looks up",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const me = yield* myEmail().pipe(Effect.provide(projectRailway), Effect.flip);
      expect(me._tag).toEqual("RailwayForbidden");
      const scope = yield* projectTokenScope().pipe(Effect.provide(projectRailway));
      const { projectId, environmentId } = scope;

      const deployed = yield* stack.deploy(
        Effect.gen(function* () {
          const project = Railway.Project.lookup({ projectId });
          const environment = Railway.Environment.lookup({ projectId, environmentId });
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
          });
          yield* Railway.Variable("Greeting", {
            project,
            environment,
            service: api,
            name: "GREETING",
            value: "hello",
          });
          return { project, environment, api };
        }),
      );
      expect({
        project: deployed.project.projectId,
        projectName: deployed.project.name,
        environment: deployed.environment.environmentId,
        environmentName: deployed.environment.name,
        serviceEnvironment: deployed.api.environmentId,
      }).toEqual({
        project: projectId,
        projectName: scope.projectName,
        environment: environmentId,
        environmentName: scope.environmentName,
        serviceEnvironment: environmentId,
      });
      const service = yield* readService(deployed.api.serviceId).pipe(
        Effect.provide(projectRailway),
      );
      expect(service.projectId).toEqual(projectId);
      const variables = yield* readServiceVariables(
        projectId,
        environmentId,
        deployed.api.serviceId,
      ).pipe(Effect.provide(projectRailway));
      expect(variables.GREETING).toEqual("hello");

      yield* stack.destroy();
      const gone = yield* waitUntilGone(deployed.api.serviceId).pipe(
        Effect.provide(projectRailway),
      );
      expect(gone).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:variable",
      "live",
    ],
    timeout: 120_000,
  },
);

// Needs `RAILWAY_TEST_MEMBER_TOKEN`, an account token of a MEMBER (not ADMIN) of a project kept for
// this test, and `RAILWAY_TEST_MEMBER_ENVIRONMENT`, that project's `<projectId>/<environmentId>`.
const memberToken = process.env.RAILWAY_TEST_MEMBER_TOKEN;
const [memberProjectId = "", memberEnvironmentId = ""] = (
  process.env.RAILWAY_TEST_MEMBER_ENVIRONMENT ?? ""
).split("/");
const memberRailway = railwayWith(memberToken ?? "", "account");
const member = Test.make({ limit: railwayApi, providers: providersWith(memberRailway) });

// Railway lets only a project Admin delete a service, so the admin token finishes the member's destroy.
const MEMBER_CASE =
  "a destroy by a non-admin member fails on the service delete with DeleteNeedsAdmin";
member.test.provider.skipIf(!memberToken || memberEnvironmentId.length === 0)(
  MEMBER_CASE,
  (stack) => {
    const admin = TestCore.scratchStack(
      { providers: Railway.providers(), stage: stack.stage },
      MEMBER_CASE,
      "test/Railway/Service.test.ts",
    );
    return Effect.gen(function* () {
      expect(admin.name).toEqual(stack.name);
      yield* admin.destroy();
      const ref = { projectId: memberProjectId, environmentId: memberEnvironmentId };

      const { api } = yield* stack.deploy(placed(ref));
      const refused = yield* stack.destroy().pipe(Effect.flip);
      const kept = yield* readService(api.serviceId).pipe(Effect.provide(memberRailway));

      assert(refused instanceof DestroyError);
      expect(refused.failures.map((failure) => failure.logicalId)).toEqual(["Api"]);
      expect(refused.blocked.map((blocked) => blocked.logicalId)).toEqual([]);
      const deleteCause = Cause.findError(refused.failures[0]!.cause);
      assert(Result.isSuccess(deleteCause));
      assert(deleteCause.success instanceof DeleteNeedsAdmin);
      expect(deleteCause.success).toMatchObject({
        resourceType: "Service",
        resourceName: api.name,
        serviceId: api.serviceId,
        projectId: memberProjectId,
      });
      expect(kept.deletedAt ?? null).toBeNull();

      yield* admin.destroy();
      const gone = yield* waitUntilGone(api.serviceId).pipe(Effect.provide(memberRailway));
      expect(gone).toEqual("gone");
    }).pipe(Effect.ensuring(admin.destroy().pipe(Effect.ignore)), logLevel);
  },
  {
    tags: ["provider:railway", "provider:railway:service", "live"],
    timeout: 120_000,
  },
);

inPartition(
  "adopting a service with publicDomain adopt takes over its existing generated domain",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const createService = Query.fn(
        (input: { projectId: string; environmentId: string; name: string }) => ({
          id: RailwayApi.serviceCreate({
            input: {
              projectId: input.projectId,
              environmentId: input.environmentId,
              name: input.name,
              source: { image: "hashicorp/http-echo" },
            },
          }).id,
        }),
      );
      const createServiceDomain = (environmentId: string, serviceId: string) =>
        withEnvironmentConfigLock(
          environmentId,
          Query.fn(() => {
            const created = RailwayApi.serviceDomainCreate({
              input: { environmentId, serviceId },
            });
            return { id: created.id, domain: created.domain };
          })(),
        ).pipe(
          Effect.retry({
            while: (error) => error._tag === "RailwayServiceDomainCreateFailed",
            schedule: Schedule.spaced("2 seconds"),
            times: 5,
          }),
        );

      const { project, environment } = yield* sharedPartition;
      const serviceName = testName("ext-dom");
      const existingService = yield* createService({
        projectId: project.projectId,
        environmentId: environment.environmentId,
        name: serviceName,
      });

      yield* Effect.gen(function* () {
        const instance = yield* readServiceInstance(
          environment.environmentId,
          existingService.id,
        ).pipe(
          Effect.catchTag("RailwayNotFound", () => Effect.undefined),
          Effect.repeat({
            schedule: Schedule.spaced("2 seconds"),
            until: (row) => row !== undefined,
            times: 10,
          }),
        );
        expect(instance).toBeDefined();
        const existingDomain = yield* createServiceDomain(
          environment.environmentId,
          existingService.id,
        );

        const missingDomain = yield* stack
          .deploy(
            Effect.gen(function* () {
              const { project: p, environment: e } = yield* sharedPartition;
              return yield* Railway.Service("AdoptedDomainService", {
                project: p,
                environment: e,
                name: serviceName,
                image: "hashicorp/http-echo",
                port: 5678,
                publicDomain: { adopt: "nonexistent-adopt-target.up.railway.app" },
              }).pipe(adopt(true));
            }),
          )
          .pipe(Effect.flip);
        expect(missingDomain).toMatchObject({
          _tag: "Railway.AdoptedServiceDomainNotFound",
          serviceId: existingService.id,
          domain: "nonexistent-adopt-target.up.railway.app",
        });

        const adopted = yield* stack.deploy(
          Effect.gen(function* () {
            const { project: p, environment: e } = yield* sharedPartition;
            const api = yield* Railway.Service("AdoptedDomainService", {
              project: p,
              environment: e,
              name: serviceName,
              image: "hashicorp/http-echo",
              port: 5678,
              publicDomain: { adopt: existingDomain.domain },
            }).pipe(adopt(true));
            return { api };
          }),
        );

        expect(adopted.api.serviceId).toEqual(existingService.id);
        expect(adopted.api.domainId).toEqual(existingDomain.id);
        expect(adopted.api.domain).toEqual(existingDomain.domain);
        expect(adopted.api.url).toEqual(`https://${existingDomain.domain}`);

        const liveDomains = (yield* readServiceDomains({
          projectId: project.projectId,
          environmentId: environment.environmentId,
          serviceId: existingService.id,
        })).serviceDomains.filter((row) => row.deletedAt == null && row.syncStatus !== "DELETED");
        expect(liveDomains.map((row) => row.id)).toEqual([existingDomain.id]);
        expect(liveDomains[0]?.targetPort).toEqual(5678);

        const detected = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
        expect(detected.resources.AdoptedDomainService?.action).toEqual("unchanged");

        const kept = yield* stack.deploy(
          Effect.gen(function* () {
            const { project: p, environment: e } = yield* sharedPartition;
            const api = yield* Railway.Service("AdoptedDomainService", {
              project: p,
              environment: e,
              name: serviceName,
              image: "hashicorp/http-echo",
              port: 5678,
              publicDomain: true,
            }).pipe(adopt(true));
            return { api };
          }),
        );
        expect(kept.api.serviceId).toEqual(existingService.id);
        expect(kept.api.domainId).toEqual(existingDomain.id);
        expect(kept.api.domain).toEqual(existingDomain.domain);
        const liveAfterKeep = (yield* readServiceDomains({
          projectId: project.projectId,
          environmentId: environment.environmentId,
          serviceId: existingService.id,
        })).serviceDomains.filter((row) => row.deletedAt == null && row.syncStatus !== "DELETED");
        expect(liveAfterKeep.map((row) => row.id)).toEqual([existingDomain.id]);

        yield* stack.destroy();
        expect(yield* waitUntilGone(existingService.id)).toEqual("gone");
      }).pipe(
        Effect.ensuring(
          Effect.all(
            [
              stack.destroy().pipe(Effect.ignore),
              deleteService(existingService.id, environment.environmentId).pipe(Effect.ignore),
            ],
            { concurrency: 1 },
          ),
        ),
      );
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

test.provider(
  "set a service's replica count and resource limits, then change them",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const region = "us-west2";
      const scaled = (replicas: number, limits: Railway.ServiceLimits) =>
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const api = yield* Railway.Service("Scaled", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
            region,
            replicas,
            limits,
          });
          return { api };
        });
      const placedConfig = (serviceId: string, environmentId: string, projectId: string) =>
        Effect.gen(function* () {
          const { config } = yield* readEnvironmentConfig(environmentId, projectId);
          return {
            placement: activeReplicaRegions(serviceRegionPlacement(config, serviceId)),
            limits: yield* serviceLimits(config, serviceId),
          };
        });

      const first = scaled(2, { cpu: 1, memoryBytes: 1_000_000_000 });
      const created = yield* stack.deploy(first);
      expect(created.api.region).toEqual(region);
      expect(created.api.replicas).toEqual(2);
      expect(created.api.limits).toEqual({ cpu: 1, memoryBytes: 1_000_000_000 });
      expect(
        yield* placedConfig(
          created.api.serviceId,
          created.api.environmentId,
          created.api.projectId,
        ),
      ).toEqual({
        placement: [{ region, replicas: 2 }],
        limits: { cpu: 1, memoryBytes: 1_000_000_000 },
      });

      // Deploying the same counts and limits again changes nothing.
      expect((yield* stack.plan(first)).resources.Scaled?.action).toEqual("noop");

      const updated = yield* stack.deploy(scaled(1, { cpu: 2, memoryBytes: 2_000_000_000 }));
      expect(updated.api.serviceId).toEqual(created.api.serviceId);
      expect(updated.api.replicas).toEqual(1);
      expect(updated.api.limits).toEqual({ cpu: 2, memoryBytes: 2_000_000_000 });
      expect(
        yield* placedConfig(
          updated.api.serviceId,
          updated.api.environmentId,
          updated.api.projectId,
        ),
      ).toEqual({
        placement: [{ region, replicas: 1 }],
        limits: { cpu: 2, memoryBytes: 2_000_000_000 },
      });

      yield* stack.destroy();

      const gone = yield* waitUntilGone(created.api.serviceId);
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

test.provider(
  "set IPv6 egress, leave it alone when omitted, then turn it off",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (ipv6Egress: boolean | undefined) =>
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const api = yield* Railway.Service("Ipv6Egress", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
            ipv6Egress,
          });
          return { api };
        });
      const observed = (api: { environmentId: string; projectId: string; serviceId: string }) =>
        readEnvironmentConfig(api.environmentId, api.projectId).pipe(
          Effect.flatMap((environment) => serviceIpv6Egress(environment.config, api.serviceId)),
        );

      const enabled = program(true);
      const created = yield* stack.deploy(enabled);
      expect(created.api.ipv6Egress).toEqual(true);
      expect(yield* observed(created.api)).toEqual(Option.some(true));

      // Deploying the same setting again changes nothing.
      expect((yield* stack.plan(enabled)).resources.Ipv6Egress?.action).toEqual("noop");

      // Omitted right after `true`, so resetting to the default would show.
      const left = yield* stack.deploy(program(undefined));
      expect(left.api.serviceId).toEqual(created.api.serviceId);
      expect(left.api.ipv6Egress).toEqual(true);
      expect(yield* observed(left.api)).toEqual(Option.some(true));

      const disabled = yield* stack.deploy(program(false));
      expect(disabled.api.serviceId).toEqual(created.api.serviceId);
      expect(disabled.api.ipv6Egress).toEqual(false);
      expect(yield* observed(disabled.api)).toEqual(Option.some(false));

      yield* stack.destroy();

      const gone = yield* waitUntilGone(created.api.serviceId);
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
    timeout: 180_000,
  },
);

test.provider(
  "set, change, keep and clear an image update policy",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (imageUpdates: Railway.ImageUpdates | undefined, autoUpdates?: boolean) =>
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const api = yield* Railway.Service("ImageUpdates", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
            autoUpdates,
            ...(imageUpdates !== undefined ? { imageUpdates } : {}),
          });
          return { api };
        });
      const observe = (api: { environmentId: string; projectId: string; serviceId: string }) =>
        readEnvironmentConfig(api.environmentId, api.projectId).pipe(
          Effect.flatMap((read) => serviceImageUpdates(read.config, api.serviceId)),
        );

      const policy = {
        type: "patch",
        tagMode: "semver",
        schedule: [{ day: 6, startHour: 2, endHour: 6 }],
      } as const;
      // The auto-deploy toggle off beside a policy: neither overwrites the other.
      const first = program(policy, false);
      const created = yield* stack.deploy(first);
      expect(yield* observe(created.api)).toEqual(policy);
      expect(created.api.imageUpdates).toEqual(policy);
      expect((yield* readAutoDeploy(created.api)).enabled).toBe(false);

      // Deploying the same policy again changes nothing.
      expect((yield* stack.plan(first)).resources.ImageUpdates?.action).toEqual("noop");

      // A fresh deploy reads back exactly what reconcile returned.
      const target = { name: stack.name, stage: stack.stage };
      const baseline = yield* Drift.detect(target).pipe(Effect.provide(stack.state));
      expect(baseline.resources.ImageUpdates?.action).toEqual("unchanged");

      // Disabled in the dashboard: drift reports it and repair restores it.
      yield* withEnvironmentConfigLock(
        created.api.environmentId,
        environmentPatchCommit({
          environmentId: created.api.environmentId,
          commitMessage: "Disable image updates out of band",
          patch: {
            services: {
              [created.api.serviceId]: { source: { autoUpdates: { type: "disabled" } } },
            },
          },
          skipDeploys: true,
        }),
      );
      const drifted = yield* Drift.detect(target).pipe(
        Effect.map((result) => result.resources.ImageUpdates?.action),
        Effect.provide(stack.state),
        Effect.repeat({
          until: (action) => action === "drifted",
          schedule: Schedule.spaced("2 seconds"),
          times: 15,
        }),
      );
      expect(drifted).toEqual("drifted");
      yield* Drift.repair(target).pipe(Effect.provide(stack.state));
      expect(yield* observe(created.api)).toEqual(policy);
      expect((yield* readAutoDeploy(created.api)).enabled).toBe(false);

      const changed = yield* stack.deploy(
        program({
          type: "minor",
          tagMode: "sha",
          schedule: [
            { day: 0, startHour: 0, endHour: 24 },
            { day: 6, startHour: 0, endHour: 24 },
          ],
        }),
      );
      expect(changed.api.serviceId).toEqual(created.api.serviceId);
      const afterChange = yield* observe(changed.api);
      expect(afterChange.type).toEqual("minor");
      expect(afterChange.tagMode).toEqual("sha");
      expect([...(afterChange.schedule ?? [])].sort((a, b) => a.day - b.day)).toEqual([
        { day: 0, startHour: 0, endHour: 24 },
        { day: 6, startHour: 0, endHour: 24 },
      ]);

      // Omitted right after a full policy, so resetting any field would show.
      yield* stack.deploy(program(undefined));
      const afterOmit = yield* observe(changed.api);
      expect(afterOmit.type).toEqual("minor");
      expect(afterOmit.tagMode).toEqual("sha");
      expect([...(afterOmit.schedule ?? [])].sort((a, b) => a.day - b.day)).toEqual([
        { day: 0, startHour: 0, endHour: 24 },
        { day: 6, startHour: 0, endHour: 24 },
      ]);

      // `schedule: []` clears the windows and leaves type and tag mode alone.
      yield* stack.deploy(program({ type: "minor", schedule: [] }));
      const afterClear = yield* observe(changed.api);
      expect(afterClear.type).toEqual("minor");
      expect(afterClear.tagMode).toEqual("sha");
      expect(afterClear.schedule ?? []).toEqual([]);

      yield* stack.deploy(program({ type: "disabled" }));
      expect((yield* observe(changed.api)).type).toEqual("disabled");

      yield* stack.destroy();
      expect(yield* waitUntilGone(created.api.serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 180_000,
  },
);

inPartition(
  "preserves a semver image tag bumped by Railway under an active image update policy",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const bumpServiceImage = Query.fn((environmentId: string, serviceId: string, image: string) =>
        RailwayApi.serviceInstanceUpdate({
          environmentId,
          serviceId,
          input: { source: { image } },
        }),
      );

      const deploy = (
        step: string,
        imageUpdates: Railway.ImageUpdates | undefined,
        checkLookup?: boolean,
      ) =>
        stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const api = yield* Railway.Service("SemverAutoUpdated", {
              project,
              environment,
              image: "hashicorp/http-echo:0.2.1",
              startCommand: "/http-echo -text=ok",
              port: 5678,
              publicDomain: false,
              env: { STEP: step },
              ...(imageUpdates !== undefined ? { imageUpdates } : {}),
            });
            const lookedUp = checkLookup
              ? Railway.Service.lookup({
                  serviceId: api.serviceId,
                  environmentId: api.environmentId,
                })
              : undefined;
            return { api, lookedUp };
          }),
        );

      const policy: Railway.ImageUpdates = { type: "patch", tagMode: "semver" };
      const created = yield* deploy("1", policy);
      yield* bumpServiceImage(
        created.api.environmentId,
        created.api.serviceId,
        "hashicorp/http-echo:0.2.3",
      );
      expect(
        (yield* readServiceInstance(created.api.environmentId, created.api.serviceId)).source
          ?.image,
      ).toEqual("hashicorp/http-echo:0.2.3");

      const detected = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(detected.resources.SemverAutoUpdated?.action).toEqual("unchanged");

      const redeployed = yield* deploy("2", policy, true);
      expect(redeployed.api.image).toEqual("hashicorp/http-echo:0.2.3");
      expect(redeployed.lookedUp?.image).toEqual("hashicorp/http-echo:0.2.3");
      expect(redeployed.lookedUp?.imageUpdates).toEqual(policy);
      expect(
        (yield* readServiceInstance(created.api.environmentId, created.api.serviceId)).source
          ?.image,
      ).toEqual("hashicorp/http-echo:0.2.3");

      // Switching away from `semver` converges back to the declared image tag.
      const converged = yield* deploy("3", { type: "patch", tagMode: "sha" });
      expect(converged.api.image).toEqual("hashicorp/http-echo:0.2.1");
      expect(
        (yield* readServiceInstance(created.api.environmentId, created.api.serviceId)).source
          ?.image,
      ).toEqual("hashicorp/http-echo:0.2.1");

      yield* stack.destroy();
      expect(yield* waitUntilGone(created.api.serviceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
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

test.provider(
  "a Service program exports spans to the bound OTLP destination",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      // The traced program binds the collector url at deploy, so it deploys first.
      const collector = yield* stack.deploy(OtelCollector());
      const api = yield* stack
        .deploy(
          Effect.gen(function* () {
            yield* OtelCollector();
            return yield* TracedApi;
          }),
        )
        .pipe(withCollectorUrl(collector.url!));

      expect(yield* doWork(api.url!, "railway")).toBe("did work railway");
      const traces = yield* waitForWorkSpan(collector.url!, "railway");
      expect(traces).toContain("work:railway");
      expect(traces).toContain("railway-service-e2e");

      yield* stack.destroy();
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:service",
      "provider:cloudflare",
      "provider:cloudflare:worker",
      "live",
    ],
    optInTags: ["provider:cloudflare"],
    timeout: 600_000,
  },
);

inPartition(
  "a service switched from an image to main drops the image source",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const path = yield* Path.Path;

      const image = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          return yield* Railway.Service("Switched", {
            project,
            environment,
            image: "hashicorp/http-echo",
            publicDomain: false,
          });
        }),
      );
      const before = yield* readServiceInstance(image.environmentId, image.serviceId);
      expect(before.source?.image).toEqual(expect.stringContaining("hashicorp/http-echo"));

      const hosted = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          return yield* Railway.Service("Switched", {
            project,
            environment,
            main: path.resolve(import.meta.dirname, "fixtures", "async-ping.ts"),
            // What runs is checked through its source, not by serving.
            healthcheckPath: null,
          });
        }),
      );
      expect(hosted.serviceId).toEqual(image.serviceId);

      // The upload is what runs: no image or repo source is left to deploy.
      const after = yield* readServiceInstance(hosted.environmentId, hosted.serviceId);
      expect(after.source?.image ?? null).toBeNull();
      expect(after.source?.repo ?? null).toBeNull();

      yield* stack.destroy();
      expect(yield* waitUntilGone(hosted.serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:service", "live"],
    timeout: 300_000,
  },
);

const readDeploymentTriggers = (projectId: string, environmentId: string, serviceId: string) =>
  Query.items(
    RailwayApi.deploymentTriggers({ projectId, environmentId, serviceId, first: 50 }).pipe(
      Query.map((trigger) => ({ branch: trigger.branch, repository: trigger.repository })),
    ),
  ).pipe(
    Stream.runCollect,
    Effect.map((triggers) => Array.from(triggers)),
  );

// Creating a service with a branch makes Railway create its deployment
// trigger, which it lists only after a while. Needs a repo the token's
// GitHub connection can deploy: RAILWAY_TEST_GITHUB_REPO=owner/name.
const triggerRepo = process.env.RAILWAY_TEST_GITHUB_REPO;
const triggerBranch = "main";

test.provider.skipIf(triggerRepo === undefined)(
  "a github repo service created with a branch keeps one deployment trigger",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const { api } = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const api = yield* Railway.Service("Triggered", {
            project,
            environment,
            repo: triggerRepo!,
            branch: triggerBranch,
          });
          return { api };
        }),
      );

      const triggers = yield* readDeploymentTriggers(
        api.projectId,
        api.environmentId,
        api.serviceId,
      );
      expect(triggers).toEqual([{ branch: triggerBranch, repository: triggerRepo }]);

      yield* stack.destroy();
      expect(yield* waitUntilGone(api.serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:service", "live"],
    timeout: 300_000,
  },
);

const createForeignService = Query.fn(
  (input: { projectId: string; environmentId: string; name: string; image: string }) => ({
    id: RailwayApi.serviceCreate({
      input: {
        projectId: input.projectId,
        environmentId: input.environmentId,
        name: input.name,
        source: { image: input.image },
      },
    }).id,
  }),
);

inPartition(
  "adopts an existing image service without minting an RPC token",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const { environment } = yield* sharedPartition;
      const name = testName("adopt-img");
      const foreign = yield* createForeignService({
        projectId: environment.projectId,
        environmentId: environment.environmentId,
        name,
        image: "hashicorp/http-echo",
      });

      let destroyed = false;
      yield* Effect.gen(function* () {
        const adopted = yield* stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            return yield* Railway.Service("Adopted", {
              project,
              environment,
              name,
              image: "hashicorp/http-echo",
              publicDomain: false,
            }).pipe(adopt(true));
          }),
        );

        expect(adopted.serviceId).toEqual(foreign.id);
        expect(Redacted.value(adopted.rpcToken)).toEqual("");
        const variables = yield* readServiceVariables(
          adopted.projectId,
          adopted.environmentId,
          adopted.serviceId,
        );
        expect(Object.keys(variables)).not.toContain("ALCHEMY_RPC_TOKEN");

        yield* stack.destroy();
        destroyed = true;
        expect(yield* waitUntilGone(adopted.serviceId)).toEqual("gone");
      }).pipe(
        Effect.ensuring(
          Effect.suspend(() =>
            destroyed ? Effect.void : deleteService(foreign.id).pipe(Effect.ignore),
          ),
        ),
      );
    }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:service", "live"],
    timeout: 300_000,
  },
);

inPartition(
  "sets, partially updates, keeps when omitted, and clears a service's resource limits on null",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const deployWith = (limits?: Railway.ServiceLimitsInput, checkLookup?: boolean) =>
        stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const api = yield* Railway.Service("Limits", {
              project,
              environment,
              image: "hashicorp/http-echo",
              port: 5678,
              publicDomain: false,
              ...(limits !== undefined ? { limits } : {}),
            });
            const fn = yield* Railway.Function("LimitsFn", {
              project,
              environment,
              source: 'Bun.serve({ port: 3000, fetch: () => new Response("ok") });',
              http: false,
              ...(limits !== undefined ? { limits } : {}),
            });
            const lookedUp = checkLookup
              ? Railway.Service.lookup({
                  serviceId: api.serviceId,
                  environmentId: api.environmentId,
                })
              : undefined;
            return { api, fn, lookedUp };
          }),
        );

      const created = yield* deployWith({ cpu: 1, memoryBytes: 1_000_000_000 });
      expect(created.api.limits).toEqual({ cpu: 1, memoryBytes: 1_000_000_000 });
      expect(created.fn.limits).toEqual({ cpu: 1, memoryBytes: 1_000_000_000 });

      const createdConfig = yield* readEnvironmentConfig(
        created.api.environmentId,
        created.api.projectId,
      );
      expect(yield* serviceLimits(createdConfig.config, created.api.serviceId)).toEqual({
        cpu: 1,
        memoryBytes: 1_000_000_000,
      });
      expect(yield* serviceLimits(createdConfig.config, created.fn.serviceId)).toEqual({
        cpu: 1,
        memoryBytes: 1_000_000_000,
      });

      const initialDrift = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(initialDrift.resources.Limits?.action).toEqual("unchanged");
      expect(initialDrift.resources.LimitsFn?.action).toEqual("unchanged");

      const updated = yield* deployWith({ memoryBytes: 2_000_000_000 });
      expect(updated.api.serviceId).toEqual(created.api.serviceId);
      expect(updated.api.limits).toEqual({ cpu: 1, memoryBytes: 2_000_000_000 });
      expect(updated.fn.limits).toEqual({ cpu: 1, memoryBytes: 2_000_000_000 });

      // Omitting `limits` leaves the current limits alone on Railway.
      const leftByOmit = yield* deployWith(undefined, true);
      expect(leftByOmit.api.serviceId).toEqual(created.api.serviceId);
      expect(leftByOmit.api.limits).toEqual({ cpu: 1, memoryBytes: 2_000_000_000 });
      expect(leftByOmit.fn.limits).toEqual({ cpu: 1, memoryBytes: 2_000_000_000 });
      expect(leftByOmit.lookedUp?.limits).toEqual({ cpu: 1, memoryBytes: 2_000_000_000 });

      const omittedConfig = yield* readEnvironmentConfig(
        created.api.environmentId,
        created.api.projectId,
      );
      expect(yield* serviceLimits(omittedConfig.config, created.api.serviceId)).toEqual({
        cpu: 1,
        memoryBytes: 2_000_000_000,
      });
      expect(yield* serviceLimits(omittedConfig.config, created.fn.serviceId)).toEqual({
        cpu: 1,
        memoryBytes: 2_000_000_000,
      });

      const omittedDrift = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(omittedDrift.resources.Limits?.action).toEqual("unchanged");
      expect(omittedDrift.resources.LimitsFn?.action).toEqual("unchanged");

      // Explicit `limits: null` clears both limits on Railway.
      const cleared = yield* deployWith(null, true);
      expect(cleared.api.serviceId).toEqual(created.api.serviceId);
      expect(cleared.api.limits).toBeUndefined();
      expect(cleared.fn.limits).toBeUndefined();
      expect(cleared.lookedUp?.limits).toBeUndefined();

      const clearedConfig = yield* readEnvironmentConfig(
        created.api.environmentId,
        created.api.projectId,
      );
      expect(yield* serviceLimits(clearedConfig.config, created.api.serviceId)).toBeUndefined();
      expect(yield* serviceLimits(clearedConfig.config, created.fn.serviceId)).toBeUndefined();

      const clearedDrift = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(clearedDrift.resources.Limits?.action).toEqual("unchanged");
      expect(clearedDrift.resources.LimitsFn?.action).toEqual("unchanged");

      yield* stack.destroy();
      expect(yield* waitUntilGone(created.api.serviceId)).toEqual("gone");
      expect(yield* waitUntilGone(created.fn.serviceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:function",
      "live",
    ],
    timeout: 300_000,
  },
);

inPartition(
  "sets, keeps when omitted, rotates, and clears service registry credentials on null",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const invalidSource = yield* stack
        .deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            return yield* Railway.Service("RegistryRepoBad", {
              project,
              environment,
              repo: "acme/web",
              publicDomain: false,
              registryCredentials: {
                username: "deploy-bot",
                password: Redacted.make("secret-one"),
              },
            });
          }),
        )
        .pipe(Effect.flip);
      expect(invalidSource).toMatchObject({ _tag: "Railway.ServiceSourceInvalid" });

      const invalidCreds = yield* stack
        .deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            return yield* Railway.Service("RegistryEmptyBad", {
              project,
              environment,
              image: "hashicorp/http-echo",
              publicDomain: false,
              registryCredentials: {
                username: "deploy-bot",
                password: Redacted.make(""),
              },
            });
          }),
        )
        .pipe(Effect.flip);
      expect(invalidCreds).toMatchObject({ _tag: "Railway.ServiceRegistryCredentialsInvalid" });

      const deploy = (
        registryCredentials: Railway.RegistryCredentials | null | undefined,
        options?: { force?: boolean },
      ) =>
        stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const api = yield* Railway.Service("RegistryLive", {
              project,
              environment,
              image: "hashicorp/http-echo",
              port: 5678,
              publicDomain: false,
              registryCredentials,
            });
            return { api };
          }),
          options,
        );

      const firstCreds = {
        username: "deploy-bot",
        password: Redacted.make("secret-one"),
      };
      const maskedRegistryCredentials = (
        config: EnvironmentConfig | null | undefined,
        serviceId: string,
      ): { readonly username: string; readonly password: string } | undefined => {
        const creds = config?.services?.[serviceId]?.deploy?.registryCredentials;
        if (
          creds == null ||
          typeof creds.username !== "string" ||
          typeof creds.password !== "string"
        ) {
          return undefined;
        }
        return { username: creds.username, password: creds.password };
      };
      const created = yield* deploy(firstCreds);
      expect(created.api.deploymentId).toEqual(expect.any(String));
      expect(
        (yield* readLatestDeployment(created.api.environmentId, created.api.serviceId))
          .latestDeployment?.status,
      ).toEqual("SUCCESS");
      expect(Redacted.isRedacted(created.api.registryCredentialsDigest)).toBe(true);
      expect(Redacted.value(created.api.registryCredentialsDigest!)).toMatch(/^[0-9a-f]{64}$/);
      const createdConfig = yield* readEnvironmentConfig(
        created.api.environmentId,
        created.api.projectId,
      );
      expect(maskedRegistryCredentials(createdConfig.config, created.api.serviceId)).toEqual({
        username: "*****",
        password: "*****",
      });

      const createdDrift = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(createdDrift.resources.RegistryLive?.action).toEqual("unchanged");

      const forced = yield* deploy(firstCreds, { force: true });
      expect(forced.api.deploymentId).toEqual(created.api.deploymentId);
      expect(Redacted.value(forced.api.registryCredentialsDigest!)).toEqual(
        Redacted.value(created.api.registryCredentialsDigest!),
      );

      // Omitting `registryCredentials` leaves stored credentials alone on Railway.
      const omitted = yield* deploy(undefined);
      expect(omitted.api.deploymentId).toEqual(created.api.deploymentId);
      expect(Redacted.value(omitted.api.registryCredentialsDigest!)).toEqual(
        Redacted.value(created.api.registryCredentialsDigest!),
      );
      const omittedConfig = yield* readEnvironmentConfig(
        omitted.api.environmentId,
        omitted.api.projectId,
      );
      expect(maskedRegistryCredentials(omittedConfig.config, omitted.api.serviceId)).toEqual({
        username: "*****",
        password: "*****",
      });

      const omittedDrift = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(omittedDrift.resources.RegistryLive?.action).toEqual("unchanged");

      const rotated = yield* deploy({
        username: "deploy-bot",
        password: Redacted.make("secret-two"),
      });
      expect(rotated.api.deploymentId).toEqual(expect.any(String));
      expect(rotated.api.deploymentId).not.toEqual(created.api.deploymentId);
      expect(
        (yield* readLatestDeployment(rotated.api.environmentId, rotated.api.serviceId))
          .latestDeployment?.status,
      ).toEqual("SUCCESS");
      expect(Redacted.value(rotated.api.registryCredentialsDigest!)).not.toEqual(
        Redacted.value(created.api.registryCredentialsDigest!),
      );
      const rotatedConfig = yield* readEnvironmentConfig(
        rotated.api.environmentId,
        rotated.api.projectId,
      );
      expect(maskedRegistryCredentials(rotatedConfig.config, rotated.api.serviceId)).toEqual({
        username: "*****",
        password: "*****",
      });

      const cleared = yield* deploy(null);
      expect(cleared.api.registryCredentialsDigest).toBeUndefined();
      const clearedConfig = yield* readEnvironmentConfig(
        cleared.api.environmentId,
        cleared.api.projectId,
      );
      expect(
        maskedRegistryCredentials(clearedConfig.config, cleared.api.serviceId),
      ).toBeUndefined();

      const clearedDrift = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(clearedDrift.resources.RegistryLive?.action).toEqual("unchanged");

      yield* stack.destroy();
      expect(yield* waitUntilGone(created.api.serviceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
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

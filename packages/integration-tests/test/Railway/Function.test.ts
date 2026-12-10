import * as Railway from "@alchemy.run/railway";
import { serviceIpv6Egress } from "@alchemy.run/railway/ServiceIpv6Egress";
import { activeReplicaRegions, serviceRegionPlacement } from "@alchemy.run/railway/ServiceRegion";
import { withEnvironmentConfigLock } from "@alchemy.run/railway/transient";
import { assert, expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Drift from "alchemy/Drift";
import * as Provider from "alchemy/Provider";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as HttpClient from "effect/http/HttpClient";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Redacted from "effect/Redacted";
import { MinimumLogLevel } from "effect/References";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import { expectSettled } from "./expectSettled.ts";
import BoundFn from "./fixtures/fn-binding-env-bound.ts";
import UnboundFn from "./fixtures/fn-binding-env-unbound.ts";
import Ping, { PingEnvironment } from "./fixtures/ping.ts";
import { Cache } from "./fixtures/redis-shared.ts";
import { SuiteEnvironment } from "./fixtures/suite-env.ts";
import TracedFn from "./fixtures/traced-fn.ts";
import { DeploymentFailed, NotServing } from "./notServing.ts";
import { makeRailwayPartitionTest } from "./railwayTest.ts";
import { placedRegions } from "./regionPlacement.ts";
import {
  deleteService,
  readServiceVariables,
  waitUntilGone,
  waitUntilInstanceGone,
} from "./serviceQueries.ts";
import { suitePartition } from "./suiteProject.ts";

const {
  test,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest({ providers: Railway.providers() }, "Function");

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const HTTP_SOURCE = `
Bun.serve({
  hostname: "0.0.0.0",
  port: Number(process.env.PORT ?? 3000),
  fetch() {
    return new Response("ok");
  },
});
`;

const readService = Query.fn((id: string) => {
  const service = RailwayApi.service({ id });
  return {
    id: service.id,
    name: service.name,
    projectId: service.projectId,
    deletedAt: service.deletedAt,
  };
});

const readServiceInstance = Query.fn((environmentId: string, serviceId: string) => {
  const instance = RailwayApi.serviceInstance({ environmentId, serviceId });
  return {
    serviceId: instance.serviceId,
    environmentId: instance.environmentId,
    source: instance.source.pipe(Query.map((source) => ({ image: source.image }))),
    startCommand: instance.startCommand,
    cronSchedule: instance.cronSchedule,
  };
});

const readBunRuntime = Query.fn(() => {
  const runtime = RailwayApi.functionRuntime({ name: "bun" });
  return { name: runtime.name, latestVersion: { image: runtime.latestVersion.image } };
});

const readLatestDeploymentId = Query.fn((environmentId: string, serviceId: string) => ({
  id: RailwayApi.serviceInstance({ environmentId, serviceId }).latestDeployment.pipe(
    Query.map((d) => d.id),
  ),
}));

const readDeploymentLogs = Query.fn((deploymentId: string) => ({
  build: RailwayApi.buildLogs({ deploymentId, limit: 40 }).pipe(Query.map((row) => row.message)),
  deploy: RailwayApi.deploymentLogs({ deploymentId, limit: 40 }).pipe(
    Query.map((row) => row.message),
  ),
}));

// A 502 alone does not say why the process is not listening, so a failure carries the deployment's logs.
const withDeploymentLogs =
  (environmentId: string, serviceId: string) =>
  <A, E, R>(self: Effect.Effect<A, E, R>) =>
    self.pipe(
      Effect.catch((error) =>
        readLatestDeploymentId(environmentId, serviceId).pipe(
          Effect.flatMap(({ id }) =>
            id == null ? Effect.succeed({ build: [], deploy: [] }) : readDeploymentLogs(id),
          ),
          Effect.orElseSucceed(() => ({ build: [] as string[], deploy: [] as string[] })),
          Effect.flatMap((logs) =>
            Effect.fail(
              new DeploymentFailed({
                reason: String(error),
                build: logs.build,
                deploy: logs.deploy,
              }),
            ),
          ),
        ),
      ),
    );

const readServiceDomainIds = Query.fn(
  (input: { projectId: string; environmentId: string; serviceId: string }) =>
    RailwayApi.domains(input).serviceDomains.pipe(
      Query.map((domain) => ({
        id: domain.id,
        deletedAt: domain.deletedAt,
        syncStatus: domain.syncStatus,
      })),
    ),
);

const liveDomainIds = (input: { projectId: string; environmentId: string; serviceId: string }) =>
  readServiceDomainIds(input).pipe(
    Effect.map((domains) =>
      domains
        .filter(
          (domain) =>
            domain.deletedAt == null &&
            domain.syncStatus !== "DELETED" &&
            domain.syncStatus !== "DELETING",
        )
        .map((domain) => domain.id),
    ),
  );

const rawServiceDomainDelete = Query.fn((id: string) => RailwayApi.serviceDomainDelete({ id }));

const serviceDomainDelete = (id: string) =>
  rawServiceDomainDelete(id).pipe(
    Effect.catchTag("RailwayNotFound", () => Effect.void),
    Effect.retry({
      while: (error) => error._tag === "RailwayDomainDeleteFailed",
      schedule: Schedule.exponential("1 second"),
      times: 3,
    }),
    Effect.asVoid,
  );

const createServiceDomain = Query.fn((input: { environmentId: string; serviceId: string }) => ({
  id: RailwayApi.serviceDomainCreate({ input }).id,
}));

const readEnvironmentConfig = Query.fn((id: string, projectId: string) => ({
  config: RailwayApi.environment({ id, projectId }).config,
}));

// A relative path resolves against the directory alchemy runs from, where no `fn.ts` sits; a
// file: URL resolves next to the fixture.
const functionPathUrl = new URL("./fixtures/function-path/fn.ts", import.meta.url);
const asyncPingPath = `${import.meta.dirname}/fixtures/async-ping.ts`;

inPartition(
  "create, list, and delete a canvas Function",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const fs = yield* FileSystem.FileSystem;
      const fnInCwd = yield* fs.exists("./fn.ts");
      expect(fnInCwd).toBe(false);

      const program = Effect.gen(function* () {
        const { project, environment } = yield* sharedPartition;
        const ping = yield* Railway.Function("Ping", {
          project,
          environment,
          source: HTTP_SOURCE,
        });
        const job = yield* Railway.Function("Cleanup", {
          project,
          environment,
          path: functionPathUrl.href,
          cronSchedule: "0 * * * *",
        });
        return { project, environment, ping, job };
      });
      const created = yield* stack.deploy(program);
      yield* expectSettled(stack, program);

      expect(created.ping.serviceId).toEqual(expect.any(String));
      expect(created.ping.serviceId.length).toBeGreaterThan(0);
      expect(created.ping.projectId).toEqual(created.project.projectId);
      expect(created.ping.environmentId).toEqual(created.environment.environmentId);
      expect(created.ping.name).toEqual(expect.any(String));
      expect(created.ping.name.length).toBeGreaterThan(0);
      expect(created.ping.name.length).toBeLessThanOrEqual(32);
      expect(created.ping.name).toMatch(/^[a-z][a-z0-9-]*$/);
      expect(created.ping.runtime).toEqual("bun");
      expect(created.ping.image).toEqual(expect.any(String));
      expect(Railway.isFunctionImage(created.ping.image)).toEqual(true);
      expect(created.ping.code.hash).toEqual(expect.any(String));
      expect(created.ping.code.hash.length).toBeGreaterThan(0);
      expect(created.ping.domain).toEqual(expect.any(String));
      expect(created.ping.domain).toContain("up.railway.app");
      expect(created.ping.url).toEqual(`https://${created.ping.domain}`);
      expect(created.ping.dnsName).toEqual(`${created.ping.name}.railway.internal`);
      expect(Redacted.value(created.ping.rpcToken).length).toBeGreaterThanOrEqual(32);
      expect(created.ping.domainId).toEqual(expect.any(String));
      expect(created.ping.domainId!.length).toBeGreaterThan(0);

      const fetched = yield* readService(created.ping.serviceId);
      expect(fetched.id).toEqual(created.ping.serviceId);
      expect(fetched.name).toEqual(created.ping.name);
      expect(fetched.projectId).toEqual(created.ping.projectId);
      expect(fetched.deletedAt).toBeNull();

      const instance = yield* readServiceInstance(
        created.ping.environmentId,
        created.ping.serviceId,
      );
      expect(instance.serviceId).toEqual(created.ping.serviceId);
      expect(instance.environmentId).toEqual(created.ping.environmentId);
      expect(Railway.isFunctionImage(instance.source?.image)).toEqual(true);
      expect(instance.startCommand).toEqual(expect.stringMatching(/^\.\/run\.sh /));

      const runtime = yield* readBunRuntime();
      expect(runtime.name).toEqual("bun");
      expect(runtime.latestVersion.image.length).toBeGreaterThan(0);
      expect(instance.source?.image).toEqual(runtime.latestVersion.image);

      const provider = yield* Provider.findProvider(Railway.Function);
      const listed = yield* provider.list();
      const found = listed.find((fn) => fn.serviceId === created.ping.serviceId);
      expect(found).toBeDefined();
      expect(found?.name).toEqual(created.ping.name);
      expect(found?.projectId).toEqual(created.ping.projectId);
      expect(Railway.isFunctionImage(found?.image)).toEqual(true);

      const client = yield* HttpClient.HttpClient;
      const body = yield* client.get(created.ping.url!).pipe(
        Effect.filterOrFail(
          (res) => res.status === 200,
          (res) => new NotServing({ status: res.status, body: "" }),
        ),
        Effect.flatMap((res) => res.text),
        Effect.retry({ schedule: Schedule.spaced("4 seconds"), times: 10 }),
      );
      expect(body).toEqual("ok");

      expect(created.job.serviceId).toEqual(expect.any(String));
      expect(created.job.cronSchedule).toEqual("0 * * * *");
      expect(created.job.url).toBeUndefined();
      expect(created.job.domain).toBeUndefined();
      const jobInstance = yield* readServiceInstance(
        created.job.environmentId,
        created.job.serviceId,
      );
      expect(jobInstance.cronSchedule).toEqual("0 * * * *");
      expect(Railway.isFunctionImage(jobInstance.source?.image)).toEqual(true);
      const jobSource = yield* Effect.sync(() =>
        Buffer.from(jobInstance.startCommand!.replace(/^\.\/run\.sh /, ""), "base64").toString(),
      );
      expect(jobSource).toContain("function-path-fixture");

      const relocated = (environment: "primary" | "omitted") =>
        Effect.gen(function* () {
          const { project } = yield* sharedPartition;
          const ping = yield* Railway.Function("Ping", {
            project,
            ...(environment === "primary" ? { environment: project } : {}),
            source: HTTP_SOURCE,
          });
          return { ping };
        });
      const explicit = yield* stack.plan(relocated("primary"));
      const fallback = yield* stack.plan(relocated("omitted"));
      expect({
        explicit: explicit.resources.Ping?.action,
        fallback: fallback.resources.Ping?.action,
      }).toEqual({ explicit: "replace", fallback: "replace" });

      yield* stack.destroy();

      const gone = yield* waitUntilGone(created.ping.serviceId);
      expect(gone).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 240_000,
  },
);

inPartition(
  "create, serve, and delete an async Function (main + fetch, no Effect)",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const ping = yield* Railway.Function("AsyncPing", {
            project,
            environment,
            main: asyncPingPath,
          });
          return { ping };
        }),
      );

      expect(created.ping.serviceId).toEqual(expect.any(String));
      expect(created.ping.runtime).toEqual("bun");
      expect(Railway.isFunctionImage(created.ping.image)).toEqual(true);
      expect(created.ping.code.hash).toEqual(expect.any(String));
      expect(created.ping.domain).toContain("up.railway.app");
      expect(created.ping.url).toEqual(`https://${created.ping.domain}`);
      expect(created.ping.dnsName).toEqual(`${created.ping.name}.railway.internal`);

      const instance = yield* readServiceInstance(
        created.ping.environmentId,
        created.ping.serviceId,
      );
      expect(Railway.isFunctionImage(instance.source?.image)).toEqual(true);
      expect(instance.startCommand).toEqual(expect.stringMatching(/^\.\/run\.sh /));
      expect(instance.startCommand!.length).toBeLessThanOrEqual(Railway.FUNCTION_MAX_BYTES);

      const client = yield* HttpClient.HttpClient;
      const body = yield* client.get(created.ping.url!).pipe(
        Effect.flatMap((res) =>
          res.status === 200
            ? res.text
            : res.text.pipe(
                Effect.flatMap((text) =>
                  Effect.fail(new NotServing({ status: res.status, body: text })),
                ),
              ),
        ),
        Effect.retry({ schedule: Schedule.spaced("4 seconds"), times: 10 }),
      );
      expect(body).toEqual("ok");

      yield* stack.destroy();

      const gone = yield* waitUntilGone(created.ping.serviceId);
      expect(gone).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 240_000,
  },
);

inPartition(
  "create, serve, and delete an Effect-native Function",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { environment } = yield* sharedPartition;
          const ping = yield* Ping.pipe(Effect.provideService(PingEnvironment, environment));
          return { ping };
        }),
      );

      expect(created.ping.serviceId).toEqual(expect.any(String));
      expect(created.ping.runtime).toEqual("bun");
      expect(Railway.isFunctionImage(created.ping.image)).toEqual(true);
      expect(created.ping.code.hash).toEqual(expect.any(String));
      expect(created.ping.domain).toContain("up.railway.app");
      expect(created.ping.url).toEqual(`https://${created.ping.domain}`);
      expect(created.ping.dnsName).toEqual(`${created.ping.name}.railway.internal`);
      expect(Redacted.value(created.ping.rpcToken).length).toBeGreaterThanOrEqual(32);

      const instance = yield* readServiceInstance(
        created.ping.environmentId,
        created.ping.serviceId,
      );
      expect(Railway.isFunctionImage(instance.source?.image)).toEqual(true);
      expect(instance.startCommand).toEqual(expect.stringMatching(/^\.\/run\.sh /));
      expect(instance.startCommand!.length).toBeLessThanOrEqual(Railway.FUNCTION_MAX_BYTES);

      const client = yield* HttpClient.HttpClient;
      const body = yield* client.get(created.ping.url!).pipe(
        Effect.timeout("10 seconds"),
        Effect.flatMap((res) =>
          res.status === 200
            ? res.text
            : res.text.pipe(
                Effect.flatMap((text) =>
                  Effect.fail(new NotServing({ status: res.status, body: text })),
                ),
              ),
        ),
        // An uploaded Function installs its packages as it starts.
        Effect.retry({ schedule: Schedule.spaced("6 seconds"), times: 10 }),
        withDeploymentLogs(created.ping.environmentId, created.ping.serviceId),
      );
      expect(body).toEqual("ok");

      yield* stack.destroy();

      const gone = yield* waitUntilGone(created.ping.serviceId);
      expect(gone).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 240_000,
  },
);

inPartition(
  "pin a function to a region and move it",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const pinned = (region: string) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const ping = yield* Railway.Function("FnRegion", {
            project,
            environment,
            source: `console.log("tick");`,
            http: false,
            region,
          });
          return { ping };
        });
      const region = "europe-west4-drams3a";
      const created = yield* stack.deploy(pinned(region));

      expect(created.ping.region).toEqual(region);
      expect(yield* placedRegions(created.ping)).toEqual([region]);

      const moved = "us-west2";
      const updated = yield* stack.deploy(pinned(moved));
      yield* expectSettled(stack, pinned(moved));

      expect(updated.ping.serviceId).toEqual(created.ping.serviceId);
      expect(updated.ping.region).toEqual(moved);
      expect(yield* placedRegions(updated.ping)).toEqual([moved]);

      yield* stack.destroy();

      const gone = yield* waitUntilGone(created.ping.serviceId);
      expect(gone).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 240_000,
  },
);

const setHealthcheckPath = Query.fn(
  (environmentId: string, serviceId: string, healthcheckPath: string) =>
    RailwayApi.serviceInstanceUpdate({ environmentId, serviceId, input: { healthcheckPath } }),
);

const readLatestDeployment = Query.fn((environmentId: string, serviceId: string) => ({
  latestDeployment: RailwayApi.serviceInstance({ environmentId, serviceId }).latestDeployment.pipe(
    Query.map((deployment) => ({ id: deployment.id, status: deployment.status })),
  ),
}));

// Slow: Railway holds a deploy in DEPLOYING until its healthcheck answers, and this source listens
// only after 75 seconds. Function has no healthcheck prop, so the case sets it directly.
inPartition.skipIf(!!process.env.FAST)(
  "wait out a Function deploy longer than 50 seconds",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const deploy = (source: string) =>
        stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const fn = yield* Railway.Function("SlowStart", { project, environment, source });
            return { fn };
          }),
        );
      const created = yield* deploy(HTTP_SOURCE);
      yield* setHealthcheckPath(created.fn.environmentId, created.fn.serviceId, "/");

      const updated = yield* Effect.result(deploy(`setTimeout(() => {${HTTP_SOURCE}}, 75_000);\n`));
      const { latestDeployment } = yield* readLatestDeployment(
        created.fn.environmentId,
        created.fn.serviceId,
      );
      expect({
        updated: Result.isSuccess(updated) ? "deployed" : updated.failure._tag,
        latestIsNew: latestDeployment?.id !== created.fn.deploymentId,
        latestStatus: latestDeployment?.status,
      }).toEqual({ updated: "deployed", latestIsNew: true, latestStatus: "SUCCESS" });

      yield* stack.destroy();
      expect(yield* waitUntilGone(created.fn.serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 240_000,
  },
);

inPartition(
  "turning http off deletes only the domain the Function created",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (http: boolean) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const fn = yield* Railway.Function("DomainFn", {
            project,
            environment,
            source: HTTP_SOURCE,
            http,
          });
          return { fn };
        });

      const created = yield* stack.deploy(program(true));
      const where = {
        projectId: created.fn.projectId,
        environmentId: created.fn.environmentId,
        serviceId: created.fn.serviceId,
      };
      const ownDomainId = created.fn.domainId;
      assert(ownDomainId !== undefined);
      expect(yield* liveDomainIds(where)).toEqual([ownDomainId]);

      const foreign = yield* withEnvironmentConfigLock(
        where.environmentId,
        createServiceDomain({
          environmentId: where.environmentId,
          serviceId: where.serviceId,
        }),
      );
      const foreignDomainId = foreign.id;
      const withForeign = yield* liveDomainIds(where).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (ids) => ids.includes(foreignDomainId) && ids.length === 2,
          times: 10,
        }),
      );
      expect(withForeign.length).toEqual(2);

      const privateFn = yield* stack.deploy(program(false));
      expect(privateFn.fn.serviceId).toEqual(created.fn.serviceId);
      expect(privateFn.fn.domainId).toBeUndefined();
      expect(privateFn.fn.url).toBeUndefined();
      const afterOff = yield* liveDomainIds(where).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (ids) => !ids.includes(ownDomainId),
          times: 10,
        }),
      );
      expect(afterOff).toEqual([foreignDomainId]);

      const publicFn = yield* stack.deploy(program(true));
      expect(publicFn.fn.domainId).toEqual(expect.any(String));
      expect(publicFn.fn.domainId).not.toEqual(foreignDomainId);
      expect((yield* liveDomainIds(where)).sort()).toEqual(
        [foreignDomainId, publicFn.fn.domainId!].sort(),
      );

      // A refresh after the domain is deleted outside Alchemy reports no URL.
      const publicDomainId = publicFn.fn.domainId!;
      yield* withEnvironmentConfigLock(where.environmentId, serviceDomainDelete(publicDomainId));
      const afterDelete = yield* liveDomainIds(where).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (ids) => !ids.includes(publicDomainId),
          times: 10,
        }),
      );
      expect(afterDelete).not.toContain(publicDomainId);
      const detected = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      const refreshed = detected.resources.DomainFn?.attr;
      expect({
        domainId: refreshed?.domainId,
        domain: refreshed?.domain,
        url: refreshed?.url,
      }).toEqual({ domainId: publicDomainId, domain: undefined, url: undefined });

      yield* stack.destroy();
      expect(yield* waitUntilGone(created.fn.serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 420_000,
  },
);

test.provider(
  "a Function whose instance is deleted outside Alchemy reads missing and is recreated",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      // Railway keeps one service per project with an instance per environment.
      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const staging = yield* Railway.Environment("Staging", { project });
          const prod = yield* Railway.Function("JobProd", {
            project,
            environment,
            source: `console.log("tick");`,
            cronSchedule: "0 * * * *",
          });
          const stage = yield* Railway.Function("JobStaging", {
            project,
            environment: staging,
            name: prod.name,
            source: `console.log("tick");`,
            cronSchedule: "0 * * * *",
          });
          return { prod, stage };
        }),
      );
      expect(created.stage.serviceId).toEqual(created.prod.serviceId);
      expect(created.stage.environmentId).not.toEqual(created.prod.environmentId);

      yield* deleteService(created.stage.serviceId, created.stage.environmentId);
      expect(
        yield* waitUntilInstanceGone(created.stage.environmentId, created.stage.serviceId),
      ).toEqual("gone");

      const detected = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      // A cron Function's deploymentId can still populate asynchronously, so it may read drifted.
      expect(detected.resources.JobStaging?.action).toEqual("missing");
      expect(detected.resources.JobProd?.action).not.toEqual("missing");

      const repaired = yield* Drift.repair(stack).pipe(Effect.provide(stack.state));
      expect(repaired.resources.JobStaging?.action).toEqual("recreated");
      const recreated = yield* readServiceInstance(
        created.stage.environmentId,
        created.stage.serviceId,
      );
      expect(recreated.cronSchedule).toEqual("0 * * * *");

      yield* stack.destroy();
      expect(yield* waitUntilGone(created.prod.serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 300_000,
  },
);

const httpSource = (body: string) => `
Bun.serve({
  hostname: "0.0.0.0",
  port: Number(process.env.PORT ?? 3000),
  fetch() {
    return new Response(${JSON.stringify(body)});
  },
});
`;

const readInstanceSettings = Query.fn((environmentId: string, serviceId: string) => {
  const instance = RailwayApi.serviceInstance({ environmentId, serviceId });
  return {
    startCommand: instance.startCommand,
    cronSchedule: instance.cronSchedule,
    sleepApplication: instance.sleepApplication,
    numReplicas: instance.numReplicas,
  };
});

inPartition(
  "update a Function's source, name and sleep setting in place",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (input: {
        body: string;
        env: Record<string, string>;
        name?: string;
        sleepApplication?: boolean;
      }) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const fn = yield* Railway.Function("UpdateFn", {
            project,
            environment,
            source: httpSource(input.body),
            env: input.env,
            name: input.name,
            sleepApplication: input.sleepApplication,
          });
          return { fn };
        });

      const created = yield* stack.deploy(
        program({ body: "v1", env: { KEEP_ME: "1", DROP_ME: "2" } }),
      );
      const { projectId, environmentId, serviceId } = created.fn;
      expect(yield* expectServes(created.fn.url!, "v1")).toEqual("v1");
      const before = yield* readInstanceSettings(environmentId, serviceId);
      const varsBefore = yield* readServiceVariables(projectId, environmentId, serviceId);
      expect({ keep: varsBefore.KEEP_ME, drop: varsBefore.DROP_ME }).toEqual({
        keep: "1",
        drop: "2",
      });

      const name = `${created.fn.name.slice(0, 26)}-moved`;
      const updated = yield* stack.deploy(
        program({ body: "v2", env: { KEEP_ME: "1" }, name, sleepApplication: true }),
      );
      expect(updated.fn.serviceId).toEqual(created.fn.serviceId);
      expect(updated.fn.name).toEqual(name);
      expect(updated.fn.deploymentId).not.toEqual(created.fn.deploymentId);
      expect((yield* readService(updated.fn.serviceId)).name).toEqual(name);
      const after = yield* readInstanceSettings(updated.fn.environmentId, updated.fn.serviceId);
      expect(after.startCommand).not.toEqual(before.startCommand);
      expect(after.sleepApplication).toEqual(true);
      const varsAfter = yield* readServiceVariables(projectId, environmentId, serviceId);
      expect({ keep: varsAfter.KEEP_ME, drop: varsAfter.DROP_ME }).toEqual({
        keep: "1",
        drop: undefined,
      });
      expect(yield* expectServes(updated.fn.url!, "v2")).toEqual("v2");
      const latest = yield* readLatestDeploymentId(updated.fn.environmentId, updated.fn.serviceId);
      expect(updated.fn.deploymentId).toEqual(latest.id);

      yield* stack.destroy();
      expect(yield* waitUntilGone(created.fn.serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 150_000,
  },
);

inPartition(
  "removing a Function's schedule clears it",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (input: { source: string; cronSchedule?: string }) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const fn = yield* Railway.Function("ScheduledFn", {
            project,
            environment,
            source: input.source,
            cronSchedule: input.cronSchedule,
            http: false,
          });
          return { fn };
        });

      const created = yield* stack.deploy(
        program({ source: `console.log("tick");`, cronSchedule: "0 * * * *" }),
      );
      const { environmentId, serviceId } = created.fn;
      expect((yield* readInstanceSettings(environmentId, serviceId)).cronSchedule).toEqual(
        "0 * * * *",
      );

      yield* stack.deploy(program({ source: `setInterval(() => console.log("tock"), 60_000);` }));
      const after = yield* readInstanceSettings(environmentId, serviceId);
      expect(after.cronSchedule).toBeNull();

      yield* stack.destroy();
      expect(yield* waitUntilGone(serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 180_000,
  },
);

test.provider(
  "set IPv6 egress on a function, leave it alone when omitted, then turn it off",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (ipv6Egress: boolean | undefined) =>
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const ping = yield* Railway.Function("FnIpv6Egress", {
            project,
            environment,
            source: `console.log("tick");`,
            http: false,
            ipv6Egress,
          });
          return { ping };
        });
      const observed = (fn: { environmentId: string; projectId: string; serviceId: string }) =>
        readEnvironmentConfig(fn.environmentId, fn.projectId).pipe(
          Effect.flatMap((environment) => serviceIpv6Egress(environment.config, fn.serviceId)),
        );

      const enabled = program(true);
      const created = yield* stack.deploy(enabled);
      expect(created.ping.ipv6Egress).toEqual(true);
      expect(yield* observed(created.ping)).toEqual(Option.some(true));

      // Deploying the same setting again changes nothing.
      expect((yield* stack.plan(enabled)).resources.FnIpv6Egress?.action).toEqual("noop");

      // Omitted right after `true`, so resetting to the default would show.
      const left = yield* stack.deploy(program(undefined));
      expect(left.ping.serviceId).toEqual(created.ping.serviceId);
      expect(left.ping.ipv6Egress).toEqual(true);
      expect(yield* observed(left.ping)).toEqual(Option.some(true));

      const disabled = yield* stack.deploy(program(false));
      expect(disabled.ping.serviceId).toEqual(created.ping.serviceId);
      expect(disabled.ping.ipv6Egress).toEqual(false);
      expect(yield* observed(disabled.ping)).toEqual(Option.some(false));

      yield* stack.destroy();

      const gone = yield* waitUntilGone(created.ping.serviceId);
      expect(gone).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 180_000,
  },
);

test.provider(
  "set a function's replica count, with and without a region",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const deployReplicas = (props: {
        region?: string;
        replicas?: number;
        source?: string;
        volume?: boolean;
      }) =>
        stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* suitePartition;
            const { volume, ...rest } = props;
            const ping = yield* Railway.Function("FnReplicas", {
              project,
              environment,
              http: false,
              ...rest,
              source: props.source ?? `console.log("tick");`,
            });
            const data = volume
              ? yield* Railway.Volume("FnReplicasData", {
                  project,
                  environment,
                  mountPath: "/data",
                  service: ping,
                })
              : undefined;
            return { ping, data };
          }),
        );
      const placed = (fn: { environmentId: string; projectId: string; serviceId: string }) =>
        readEnvironmentConfig(fn.environmentId, fn.projectId).pipe(
          Effect.map((config) =>
            activeReplicaRegions(serviceRegionPlacement(config.config, fn.serviceId)),
          ),
        );

      // No `region`: the count runs in the region Railway placed the function in.
      const created = yield* deployReplicas({ replicas: 2 });
      expect(created.ping.replicas).toEqual(2);
      const createdPlacement = yield* placed(created.ping);
      expect(createdPlacement).toHaveLength(1);
      expect(createdPlacement[0]?.replicas).toEqual(2);

      // `region` alone: the replicas move there and keep their count.
      const region = "europe-west4-drams3a";
      const moved = yield* deployReplicas({ region });
      expect(moved.ping.serviceId).toEqual(created.ping.serviceId);
      expect(moved.ping.region).toEqual(region);
      expect(moved.ping.replicas).toEqual(2);
      expect(yield* placed(moved.ping)).toEqual([{ region, replicas: 2 }]);

      // `replicas` alone changes.
      const scaled = yield* deployReplicas({ region, replicas: 3 });
      expect(scaled.ping.serviceId).toEqual(created.ping.serviceId);
      expect(scaled.ping.replicas).toEqual(3);
      expect(yield* placed(scaled.ping)).toEqual([{ region, replicas: 3 }]);

      // New code with `replicas` omitted: the settings update keeps the count.
      const kept = yield* deployReplicas({ region, source: `console.log("tock");` });
      expect(kept.ping.code.hash).not.toEqual(scaled.ping.code.hash);
      expect(kept.ping.replicas).toEqual(3);
      expect(yield* placed(kept.ping)).toEqual([{ region, replicas: 3 }]);

      const refusedVolume = yield* deployReplicas({
        region,
        replicas: 3,
        source: `console.log("tock");`,
        volume: true,
      }).pipe(Effect.flip);
      expect(refusedVolume).toMatchObject({
        _tag: "Railway.VolumeWithReplicas",
        replicas: 3,
      });

      const invalidReplicas = yield* deployReplicas({ region, replicas: 0 }).pipe(Effect.flip);
      expect(invalidReplicas).toMatchObject({
        _tag: "Railway.ServiceReplicasInvalid",
        replicas: 0,
      });

      yield* stack.destroy();

      const gone = yield* waitUntilGone(created.ping.serviceId);
      expect(gone).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 240_000,
  },
);

const fetchText = (url: string) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    return yield* client.get(url).pipe(
      Effect.timeout("10 seconds"),
      Effect.flatMap((res) =>
        res.status === 200
          ? res.text
          : res.text.pipe(
              Effect.flatMap((text) =>
                Effect.fail(new NotServing({ status: res.status, body: text })),
              ),
            ),
      ),
    );
  });

// Retry until the new deployment answers: the previous one serves for a
// few seconds after the switch.
const expectServes = (url: string, expected: string) =>
  fetchText(url).pipe(
    Effect.flatMap((body) =>
      body === expected ? Effect.succeed(body) : Effect.fail(new NotServing({ status: 200, body })),
    ),
    Effect.retry({ schedule: Schedule.spaced("4 seconds"), times: 10 }),
  );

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

const deleteVariable = Query.fn(
  (input: { projectId: string; environmentId: string; serviceId: string; name: string }) =>
    RailwayApi.variableDelete({ input }),
);

// An Effect-native Function whose whole source lives in one file, so the
// case can edit its code between deploys.
const editedFunctionSource = (
  body: string,
) => `import { Function } from "@alchemy.run/railway/Function";
import * as Effect from "effect/Effect";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { ActivePartition, Site } from ${JSON.stringify(suiteEnvPath)};

export default class EditedFn extends Function<EditedFn>()(
  "EditedFn",
  { project: Site, environment: ActivePartition, main: import.meta.url },
  Effect.gen(function* () {
    return { fetch: Effect.succeed(HttpServerResponse.text(${JSON.stringify(body)})) };
  }),
) {}
`;

inPartition(
  "an edit to an Effect-native Function's code plans an update and redeploys it",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { environment } = yield* sharedPartition;

      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      yield* fs.makeDirectory(path.resolve(".tmp"), { recursive: true });
      const directory = yield* fs.makeTempDirectoryScoped({
        directory: path.resolve(".tmp"),
        prefix: "railway-edited-function-",
      });
      const main = path.join(directory, "edited.ts");
      yield* fs.writeFileString(main, editedFunctionSource("before"));
      const { default: EditedFn } = yield* importFixture<{ default: typeof Ping }>(main);
      const program = Effect.gen(function* () {
        const fn = yield* EditedFn;
        return { fn };
      }).pipe(Effect.provideService(SuiteEnvironment, environment));

      const created = yield* stack.deploy(program);
      expect(yield* expectServes(created.fn.url!, "before")).toEqual("before");

      yield* fs.writeFileString(main, editedFunctionSource("after"));
      const edited = yield* stack.plan(program);
      expect(edited.resources.EditedFn?.action).toEqual("update");
      const redeployed = yield* stack.deploy(program);
      expect(redeployed.fn.serviceId).toEqual(created.fn.serviceId);
      expect(redeployed.fn.code.hash).not.toEqual(created.fn.code.hash);
      expect(redeployed.fn.deploymentId).not.toEqual(created.fn.deploymentId);
      expect(yield* expectServes(redeployed.fn.url!, "after")).toEqual("after");

      // A variable-only change: the code hash stays, so only the variable sync calls for a deploy.
      const { projectId, environmentId, serviceId } = redeployed.fn;
      const before = yield* readServiceVariables(projectId, environmentId, serviceId);
      expect(before.ALCHEMY_STAGE).toEqual(expect.any(String));
      yield* deleteVariable({ projectId, environmentId, serviceId, name: "ALCHEMY_STAGE" });
      const resynced = yield* stack.deploy(program, { force: true });
      expect(resynced.fn.code.hash).toEqual(redeployed.fn.code.hash);
      expect(resynced.fn.deploymentId).not.toEqual(redeployed.fn.deploymentId);
      const after = yield* readServiceVariables(projectId, environmentId, serviceId);
      expect(after.ALCHEMY_STAGE).toEqual(before.ALCHEMY_STAGE);
      expect(yield* expectServes(resynced.fn.url!, "after")).toEqual("after");

      yield* stack.destroy();
      expect(yield* waitUntilGone(created.fn.serviceId)).toEqual("gone");
    }).pipe(Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 600_000,
  },
);

inPartition(
  "a Function switches between the start command and an upload",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { project, environment } = yield* sharedPartition;

      const small = Effect.gen(function* () {
        const ping = yield* Railway.Function("Ping", {
          project,
          environment,
          main: new URL("./fixtures/async-small.ts", import.meta.url).pathname,
        });
        return { ping };
      });
      const large = Effect.gen(function* () {
        const ping = yield* Ping;
        return { ping };
      }).pipe(Effect.provideService(PingEnvironment, environment));
      const startCommandOf = (out: { ping: { environmentId: string; serviceId: string } }) =>
        readServiceInstance(out.ping.environmentId, out.ping.serviceId).pipe(
          Effect.map((instance) => instance.startCommand ?? ""),
        );

      const first = yield* stack.deploy(small);
      const { serviceId } = first.ping;
      const inline = yield* startCommandOf(first);
      expect(yield* expectServes(first.ping.url!, "small")).toEqual("small");

      const uploaded = yield* stack.deploy(large);
      expect(uploaded.ping.serviceId).toEqual(serviceId);
      expect(uploaded.ping.code.hash).not.toEqual(first.ping.code.hash);
      const loader = yield* startCommandOf(uploaded);
      expect(loader).toEqual(expect.stringMatching(/^\.\/run\.sh /));
      expect(loader).not.toEqual(inline);
      expect(yield* expectServes(uploaded.ping.url!, "ok")).toEqual("ok");

      const back = yield* stack.deploy(small);
      expect(back.ping.serviceId).toEqual(serviceId);
      expect(yield* startCommandOf(back)).toEqual(inline);
      expect(yield* expectServes(back.ping.url!, "small")).toEqual("small");

      yield* stack.destroy();
      expect(yield* waitUntilGone(serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 600_000,
  },
);

inPartition(
  "removing a binding deletes the variables it injected into a Function",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { environment } = yield* sharedPartition;

      const bound = Effect.gen(function* () {
        const cache = yield* Cache;
        const fn = yield* BoundFn;
        return { cache, fn };
      }).pipe(Effect.provideService(SuiteEnvironment, environment));
      const unbound = Effect.gen(function* () {
        const cache = yield* Cache;
        const fn = yield* UnboundFn;
        return { cache, fn };
      }).pipe(Effect.provideService(SuiteEnvironment, environment));

      const created = yield* stack.deploy(bound);
      const { serviceId } = created.fn;
      const boundEnvKeys = created.fn.boundEnvKeys ?? [];
      expect(boundEnvKeys.length).toBeGreaterThan(0);
      const boundVars = yield* readServiceVariables(
        created.fn.projectId,
        created.fn.environmentId,
        serviceId,
      );
      for (const key of boundEnvKeys) {
        expect(boundVars[key]).toBeDefined();
      }
      expect(yield* expectServes(created.fn.url!, "bound")).toEqual("bound");

      const updated = yield* stack.deploy(unbound);
      expect(updated.fn.serviceId).toEqual(serviceId);
      expect(updated.fn.boundEnvKeys).toEqual([]);
      const unboundVars = yield* readServiceVariables(
        updated.fn.projectId,
        updated.fn.environmentId,
        serviceId,
      );
      for (const key of boundEnvKeys) {
        expect(unboundVars[key]).toBeUndefined();
      }
      expect(yield* expectServes(updated.fn.url!, "unbound")).toEqual("unbound");

      yield* stack.destroy();
      expect(yield* waitUntilGone(serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:redis",
      "provider:railway:service",
      "live",
    ],
    timeout: 600_000,
  },
);

const readTracingSwitches = Query.fn((environmentId: string, serviceId: string) => {
  const instance = RailwayApi.serviceInstance({ environmentId, serviceId });
  return {
    tracingEnabled: instance.tracingEnabled,
    autoInstrumentationEnabled: instance.autoInstrumentationEnabled,
  };
});

const readTracingStatus = Query.fn((environmentId: string) =>
  RailwayApi.tracingStatus({ environmentId }).pipe(
    Query.map((row) => ({ serviceId: row.serviceId, lastServiceSpanAt: row.lastServiceSpanAt })),
  ),
);

inPartition(
  "a traced Effect-native Function exports its spans to Railway",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { environment } = yield* sharedPartition;

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const fn = yield* TracedFn;
          return { fn };
        }).pipe(Effect.provideService(SuiteEnvironment, environment)),
      );
      const { environmentId, serviceId } = created.fn;
      expect((yield* readTracingSwitches(environmentId, serviceId)).tracingEnabled).toEqual(true);

      const client = yield* HttpClient.HttpClient;
      const get = client.get(created.fn.url!).pipe(
        Effect.timeout("10 seconds"),
        Effect.flatMap((res) =>
          res.status === 200
            ? res.text
            : res.text.pipe(
                Effect.flatMap((text) =>
                  Effect.fail(new NotServing({ status: res.status, body: text })),
                ),
              ),
        ),
      );
      const body = yield* get.pipe(
        // An uploaded Function installs its packages as it starts.
        Effect.retry({ schedule: Schedule.spaced("6 seconds"), times: 10 }),
        withDeploymentLogs(environmentId, serviceId),
      );
      expect(body).toEqual("traced");

      // Railway records when the app (not the edge) last exported a span.
      const status = yield* readTracingStatus(environmentId).pipe(
        Effect.map((rows) => rows.find((row) => row.serviceId === serviceId)),
        Effect.repeat({
          schedule: Schedule.spaced("5 seconds"),
          until: (row) => row?.lastServiceSpanAt != null,
          times: 10,
        }),
      );
      expect(status?.lastServiceSpanAt).toEqual(expect.any(String));

      yield* stack.destroy();
      expect(yield* waitUntilGone(serviceId)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:function",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 450_000,
  },
);

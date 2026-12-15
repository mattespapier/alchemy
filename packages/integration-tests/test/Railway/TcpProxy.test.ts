import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import { OwnedBySomeoneElse } from "alchemy/AdoptPolicy";
import * as Effect from "effect/Effect";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import { expectSettled } from "./expectSettled.ts";
import { makeRailwayPartitionTest } from "./railwayTest.ts";
import { deleteServiceAndWait, waitUntilGone as waitUntilServiceGone } from "./serviceQueries.ts";
import { suiteProject } from "./suiteProject.ts";

const {
  test,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest({ providers: Railway.providers() }, "TcpProxy");

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const readTcpProxies = Query.fn((environmentId: string, serviceId: string) =>
  RailwayApi.tcpProxies({ environmentId, serviceId }).pipe(
    Query.map((proxy) => ({
      id: proxy.id,
      domain: proxy.domain,
      proxyPort: proxy.proxyPort,
      applicationPort: proxy.applicationPort,
      deletedAt: proxy.deletedAt,
      syncStatus: proxy.syncStatus,
    })),
  ),
);

const createService = Query.fn(
  (input: { projectId: string; environmentId: string; image: string }) => ({
    id: RailwayApi.serviceCreate({
      input: {
        projectId: input.projectId,
        environmentId: input.environmentId,
        source: { image: input.image },
      },
    }).id,
  }),
);

const createEmptyService = Query.fn((input: { projectId: string; environmentId: string }) => ({
  id: RailwayApi.serviceCreate({ input }).id,
}));

const listLive = (environmentId: string, serviceId: string) =>
  readTcpProxies(environmentId, serviceId).pipe(
    Effect.map((items) =>
      items
        .filter((proxy) => proxy.deletedAt == null && proxy.syncStatus !== "DELETED")
        .map((proxy) => ({ ...proxy, domain: proxy.domain.replace(/\.+$/, "") })),
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([])),
  );

const waitUntilProxyGone = (environmentId: string, serviceId: string, id: string) =>
  listLive(environmentId, serviceId).pipe(
    Effect.map((items) =>
      items.some((proxy) => proxy.id === id) ? ("found" as const) : ("gone" as const),
    ),
    Effect.repeat({
      schedule: Schedule.spaced("1 second"),
      until: (status) => status === "gone",
      times: 10,
    }),
  );

// No stack destroy removes this out-of-band service, so the test's scope deletes it.
const createTargetService = (projectId: string, environmentId: string) =>
  Effect.acquireRelease(
    createService({ projectId, environmentId, image: "redis:7-alpine" }),
    (service) => deleteServiceAndWait(service.id, environmentId).pipe(Effect.orDie),
  );

inPartition(
  "create, redeploy, and delete a tcp proxy",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const { project, environment } = yield* sharedPartition;

      const service = yield* createTargetService(project.projectId, environment.environmentId);

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { project: site, environment } = yield* sharedPartition;
          const proxy = yield* Railway.TcpProxy("DbProxy", {
            service: { serviceId: service.id },
            environment,
            applicationPort: 6379,
          });
          return { project: site, environment, proxy };
        }),
      );

      expect(created.proxy.id).toEqual(expect.any(String));
      expect(created.proxy.id.length).toBeGreaterThan(0);
      expect(created.proxy.domain).toEqual(expect.any(String));
      expect(created.proxy.domain.length).toBeGreaterThan(0);
      expect(created.proxy.proxyPort).toEqual(expect.any(Number));
      expect(created.proxy.proxyPort).toBeGreaterThan(0);
      expect(created.proxy.applicationPort).toEqual(6379);
      expect(created.proxy.serviceId).toEqual(service.id);
      expect(created.proxy.environmentId).toEqual(environment.environmentId);
      expect(created.proxy.syncStatus).toEqual("ACTIVE");

      const listed = yield* listLive(environment.environmentId, service.id);
      const fetched = listed.find((proxy) => proxy.id === created.proxy.id);
      expect(fetched).toBeDefined();
      expect(fetched?.domain).toEqual(created.proxy.domain);
      expect(fetched?.proxyPort).toEqual(created.proxy.proxyPort);
      expect(fetched?.applicationPort).toEqual(6379);
      expect(fetched?.syncStatus).toEqual("ACTIVE");

      const redeployed = yield* stack.deploy(
        Effect.gen(function* () {
          const { project: site, environment } = yield* sharedPartition;
          const proxy = yield* Railway.TcpProxy("DbProxy", {
            service: { serviceId: service.id },
            environment,
            applicationPort: 6379,
          });
          return { project: site, environment, proxy };
        }),
      );

      expect(redeployed.proxy.id).toEqual(created.proxy.id);
      expect(redeployed.proxy.domain).toEqual(created.proxy.domain);
      expect(redeployed.proxy.proxyPort).toEqual(created.proxy.proxyPort);
      expect(redeployed.proxy.applicationPort).toEqual(6379);
      expect(redeployed.project.projectId).toEqual(project.projectId);

      yield* stack.destroy();

      const proxyGone = yield* waitUntilProxyGone(
        environment.environmentId,
        service.id,
        created.proxy.id,
      );
      expect(proxyGone).toEqual("gone");
    }).pipe(Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:tcpproxy",
      "live",
    ],
    timeout: 120_000,
  },
);

const deleteTcpProxy = Query.fn((id: string) => RailwayApi.tcpProxyDelete({ id }));

const deleteTcpProxyChecked = (id: string) =>
  deleteTcpProxy(id).pipe(
    Effect.retry({
      while: (e) => e._tag === "RailwayOperationInProgress",
      schedule: Schedule.spaced("3 seconds"),
      times: 10,
    }),
    Effect.catchTag("RailwayNotFound", () => Effect.void),
  );

inPartition(
  "a redeploy straight after an out-of-band delete makes a new proxy on the same port",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const { project, environment } = yield* sharedPartition;
      const service = yield* createTargetService(project.projectId, environment.environmentId);

      const program = Effect.gen(function* () {
        const { environment } = yield* sharedPartition;
        const proxy = yield* Railway.TcpProxy("DbProxy", {
          service: { serviceId: service.id },
          environment,
          applicationPort: 6379,
        });
        return { environment, proxy };
      });

      const created = yield* stack.deploy(program);
      yield* deleteTcpProxyChecked(created.proxy.id);

      const redeployed = yield* stack.deploy(program, { force: true });
      expect(redeployed.proxy.id).not.toEqual(created.proxy.id);
      expect(redeployed.proxy.applicationPort).toEqual(6379);
      expect(redeployed.proxy.syncStatus).toEqual("ACTIVE");

      const listed = yield* listLive(environment.environmentId, service.id);
      expect(listed.find((proxy) => proxy.id === redeployed.proxy.id)?.syncStatus).toEqual(
        "ACTIVE",
      );

      yield* deleteTcpProxyChecked(redeployed.proxy.id);
      expect(
        yield* waitUntilProxyGone(environment.environmentId, service.id, redeployed.proxy.id),
      ).toEqual("gone");

      yield* stack.destroy();
    }).pipe(Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:tcpproxy",
      "live",
    ],
    timeout: 120_000,
  },
);

inPartition(
  "replace when applicationPort or the target service changes",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const { project, environment } = yield* sharedPartition;

      const service = yield* createTargetService(project.projectId, environment.environmentId);

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { project: site, environment } = yield* sharedPartition;
          const proxy = yield* Railway.TcpProxy("DbProxy", {
            postgres: { serviceId: service.id },
            environment,
            applicationPort: 6379,
          });
          return { project: site, environment, proxy };
        }),
      );

      const replaced = yield* stack.deploy(
        Effect.gen(function* () {
          const { project: site, environment } = yield* sharedPartition;
          const proxy = yield* Railway.TcpProxy("DbProxy", {
            postgres: { serviceId: service.id },
            environment,
            applicationPort: 5432,
          });
          return { project: site, environment, proxy };
        }),
      );

      expect(replaced.proxy.applicationPort).toEqual(5432);
      expect(replaced.proxy.id).not.toEqual(created.proxy.id);
      expect(replaced.proxy.domain).toEqual(expect.any(String));
      expect(replaced.proxy.proxyPort).toEqual(expect.any(Number));

      const listed = yield* listLive(environment.environmentId, service.id);
      const next = listed.find((proxy) => proxy.id === replaced.proxy.id);
      expect(next).toBeDefined();
      expect(next?.applicationPort).toEqual(5432);
      // The replaced 6379 proxy was deleted, leaving only the new 5432 proxy.
      expect(listed.map((proxy) => proxy.id)).toEqual([replaced.proxy.id]);

      const other = yield* Effect.acquireRelease(
        createEmptyService({
          projectId: project.projectId,
          environmentId: environment.environmentId,
        }),
        (service) => deleteServiceAndWait(service.id, environment.environmentId).pipe(Effect.orDie),
      );
      const moved = yield* stack.deploy(
        Effect.gen(function* () {
          const { environment } = yield* sharedPartition;
          const proxy = yield* Railway.TcpProxy("DbProxy", {
            postgres: { serviceId: other.id },
            environment,
            applicationPort: 5432,
          });
          return { proxy };
        }),
      );
      expect(moved.proxy.id).not.toEqual(replaced.proxy.id);
      expect(moved.proxy.serviceId).toEqual(other.id);
      expect(
        yield* waitUntilProxyGone(environment.environmentId, service.id, replaced.proxy.id),
      ).toEqual("gone");

      yield* stack.destroy();

      expect(
        yield* waitUntilProxyGone(environment.environmentId, other.id, moved.proxy.id),
      ).toEqual("gone");
    }).pipe(Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:tcpproxy",
      "live",
    ],
    timeout: 120_000,
  },
);

test.provider(
  "a tcp proxy declared with Effect-valued service and environment deploys",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const project = yield* stack.deploy(suiteProject);
      const service = yield* Effect.acquireRelease(
        createEmptyService({ projectId: project.projectId, environmentId: project.environmentId }),
        (service) => deleteServiceAndWait(service.id, project.environmentId).pipe(Effect.orDie),
      );

      const proxy = yield* stack.deploy(
        Railway.TcpProxy("ModuleProxy", {
          service: Effect.succeed({ serviceId: service.id }),
          environment: suiteProject,
          applicationPort: 6379,
        }),
      );
      expect(proxy.serviceId).toEqual(service.id);
      expect(proxy.environmentId).toEqual(project.environmentId);
      const listed = yield* listLive(project.environmentId, service.id);
      expect(listed.map((item) => item.id)).toEqual([proxy.id]);

      yield* stack.destroy();
      expect(yield* waitUntilProxyGone(project.environmentId, service.id, proxy.id)).toEqual(
        "gone",
      );
    }).pipe(Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:service",
      "provider:railway:tcpproxy",
      "live",
    ],
    timeout: 90_000,
    exclusive: "railway:suite-primary",
  },
);

test.provider(
  "a tcp proxy on port 0 or with two targets is refused before anything is written",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const project = yield* stack.deploy(suiteProject);
      const service = yield* Effect.acquireRelease(
        createEmptyService({ projectId: project.projectId, environmentId: project.environmentId }),
        (service) => deleteServiceAndWait(service.id, project.environmentId).pipe(Effect.orDie),
      );

      const refused = yield* stack
        .deploy(
          Railway.TcpProxy("Refused", {
            service: { serviceId: service.id },
            environment: project,
            applicationPort: 0,
          }),
        )
        .pipe(Effect.flip);
      expect(refused).toMatchObject({ _tag: "Railway.TcpProxyInvalidPort", applicationPort: 0 });
      expect(refused.message).toContain("needs an application port from 1 to 65535, got 0");
      expect(yield* listLive(project.environmentId, service.id)).toEqual([]);

      const conflicting = yield* stack
        .deploy(
          Railway.TcpProxy("Refused", {
            service: { serviceId: service.id },
            postgres: { serviceId: service.id },
            environment: project,
            applicationPort: 6379,
          }),
        )
        .pipe(Effect.flip);
      expect(conflicting).toMatchObject({
        _tag: "Railway.TcpProxyTargetConflict",
        targets: ["service", "postgres"],
      });
      expect(yield* listLive(project.environmentId, service.id)).toEqual([]);

      yield* stack.destroy();
    }).pipe(Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:service",
      "provider:railway:tcpproxy",
      "live",
    ],
    timeout: 60_000,
    exclusive: "railway:suite-primary",
  },
);

const createProxyOutOfBand = Query.fn(
  (environmentId: string, serviceId: string, applicationPort: number) => ({
    id: RailwayApi.tcpProxyCreate({ input: { environmentId, serviceId, applicationPort } }).id,
  }),
);

inPartition(
  "a service with a proxy takes a second one on another port and refuses the same port",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const { project, environment } = yield* sharedPartition;
      // Railway reported an environment deleted with a proxy in it as gone, then brought it back, so the proxy goes first.
      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* createTargetService(project.projectId, environment.environmentId);
          const existing = yield* Effect.acquireRelease(
            createProxyOutOfBand(environment.environmentId, service.id, 6379),
            (proxy) => deleteTcpProxyChecked(proxy.id).pipe(Effect.orDie),
          );

          const second = yield* stack.deploy(
            Effect.gen(function* () {
              const { environment } = yield* sharedPartition;
              return yield* Railway.TcpProxy("SecondProxy", {
                service: { serviceId: service.id },
                environment,
                applicationPort: 8080,
              });
            }),
          );
          expect(second.applicationPort).toEqual(8080);
          expect(second.id).not.toEqual(existing.id);

          // On the same port, read finds the proxy without a recorded id and reports it as not ours.
          const samePort = yield* stack
            .deploy(
              Effect.gen(function* () {
                const { environment } = yield* sharedPartition;
                return yield* Railway.TcpProxy("SamePortProxy", {
                  service: { serviceId: service.id },
                  environment,
                  applicationPort: 6379,
                });
              }),
            )
            .pipe(Effect.flip);
          expect(samePort).toBeInstanceOf(OwnedBySomeoneElse);

          const both = yield* listLive(environment.environmentId, service.id);
          expect(both.map((proxy) => proxy.id).sort()).toEqual([existing.id, second.id].sort());
          expect(new Set(both.map((proxy) => proxy.proxyPort)).size).toEqual(2);

          yield* stack.destroy();
          yield* waitUntilProxyGone(environment.environmentId, service.id, second.id);
          const listed = yield* listLive(environment.environmentId, service.id);
          expect(listed.map((proxy) => proxy.id)).toEqual([existing.id]);
        }),
      );

      yield* stack.destroy();
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:tcpproxy",
      "live",
    ],
    timeout: 120_000,
  },
);

// A database with `public` unset owns no proxy, so its reconcile and read must leave this one alone.
const sharedPortProgram = (name?: string) =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const postgres = yield* Railway.Postgres("SharedPg", {
      project,
      environment,
      ...(name !== undefined ? { name } : {}),
    });
    const postgresProxy = yield* Railway.TcpProxy("SharedPgProxy", {
      postgres,
      environment,
      applicationPort: Railway.POSTGRES_PORT,
    });
    return { postgres, postgresProxy };
  });

interface SharedPort {
  postgres: Railway.Postgres["Attributes"];
  postgresProxy: Railway.TcpProxy["Attributes"];
}

const sharedPortExposure = (out: SharedPort) =>
  listLive(out.postgres.environmentId, out.postgres.serviceId).pipe(
    Effect.map((live) => ({
      tcpProxyId: out.postgres.tcpProxyId,
      live: live.map((proxy) => proxy.id),
    })),
  );

const expectedExposure = (out: SharedPort) => ({
  tcpProxyId: undefined,
  live: [out.postgresProxy.id],
});

inPartition(
  "a database without public keeps a separate tcp proxy on its port across redeploys",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(sharedPortProgram());
      expect(yield* sharedPortExposure(created)).toEqual(expectedExposure(created));

      // A rename runs the database's reconcile.
      const renamed =
        created.postgres.name.slice(0, -1) + (created.postgres.name.endsWith("z") ? "y" : "z");
      const updated = yield* stack.deploy(sharedPortProgram(renamed));
      expect(updated.postgres.name).toEqual(renamed);
      expect(updated.postgresProxy.id).toEqual(created.postgresProxy.id);
      expect(yield* sharedPortExposure(updated)).toEqual(expectedExposure(created));
      yield* expectSettled(stack, sharedPortProgram(renamed));

      yield* stack.destroy();
      expect(yield* waitUntilServiceGone(created.postgres.serviceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:postgres",
      "provider:railway:tcpproxy",
      "live",
    ],
    timeout: 240_000,
  },
);

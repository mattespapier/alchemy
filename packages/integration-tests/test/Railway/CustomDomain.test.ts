import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import { adopt, OwnedBySomeoneElse } from "alchemy/AdoptPolicy";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import { testName } from "../names.ts";
import { expectSettled } from "./expectSettled.ts";
import { makeRailwayPartitionTest } from "./railwayTest.ts";
import { deleteServiceAndWait } from "./serviceQueries.ts";
import { suiteProject } from "./suiteProject.ts";

const {
  test,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest({ providers: Railway.providers() }, "CustomDomain");

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const TEST_DOMAIN = process.env.RAILWAY_TEST_DOMAIN;

const readCustomDomains = Query.fn(
  (input: { environmentId: string; projectId: string; serviceId: string }) => ({
    customDomains: RailwayApi.domains(input).customDomains.pipe(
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

const readCustomDomainDeletion = Query.fn((id: string, projectId: string) => {
  const domain = RailwayApi.customDomain({ id, projectId });
  return { deletedAt: domain.deletedAt, syncStatus: domain.syncStatus };
});

const readCustomDomain = Query.fn((id: string, projectId: string) => {
  const domain = RailwayApi.customDomain({ id, projectId });
  return { id: domain.id, domain: domain.domain, targetPort: domain.targetPort };
});

const readCustomDomainVerification = Query.fn((id: string, projectId: string) => {
  const domain = RailwayApi.customDomain({ id, projectId });
  return { domain: domain.domain, status: { verified: domain.status.verified } };
});

const createCustomDomain = Query.fn(
  (input: { domain: string; environmentId: string; projectId: string; serviceId: string }) => ({
    id: RailwayApi.customDomainCreate({ input }).id,
  }),
);

const createEmptyService = Query.fn((input: { projectId: string; environmentId: string }) => ({
  id: RailwayApi.serviceCreate({ input }).id,
}));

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

const listLive = (environmentId: string, projectId: string, serviceId: string) =>
  readCustomDomains({ environmentId, projectId, serviceId }).pipe(
    Effect.map((result) =>
      result.customDomains.filter(
        (domain) => domain.deletedAt == null && domain.syncStatus !== "DELETED",
      ),
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([])),
  );

const waitUntilDomainGone = (customDomainId: string, projectId: string) =>
  readCustomDomainDeletion(customDomainId, projectId).pipe(
    Effect.map((domain) =>
      domain.deletedAt != null || domain.syncStatus === "DELETED"
        ? ("gone" as const)
        : ("found" as const),
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed("gone" as const)),
    Effect.repeat({
      schedule: Schedule.spaced("1 second"),
      until: (status) => status === "gone",
      times: 10,
    }),
  );

const rawCustomDomainDelete = Query.fn((id: string) => RailwayApi.customDomainDelete({ id }));

const deleteCustomDomain = (id: string) =>
  rawCustomDomainDelete(id).pipe(
    Effect.catchTag("RailwayNotFound", () => Effect.void),
    Effect.retry({
      while: (error) =>
        error._tag === "RailwayDomainDeleteFailed" || error._tag === "RailwayOperationInProgress",
      schedule: Schedule.spaced("3 seconds"),
      times: 10,
    }),
    Effect.asVoid,
  );

// No stack destroy removes this out-of-band service, so the test's scope deletes it.
const createTargetService = (projectId: string, environmentId: string) =>
  Effect.acquireRelease(
    createService({ projectId, environmentId, image: "hashicorp/http-echo" }),
    (service) => deleteServiceAndWait(service.id, environmentId).pipe(Effect.orDie),
  );

inPartition(
  "create, update and remove targetPort, and delete a custom domain",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const { project, environment } = yield* sharedPartition;

      const service = yield* createTargetService(project.projectId, environment.environmentId);

      // The suite project is shared. Derive the hostname from this test's
      // environment so another partition's domain cannot collide with it.
      const hostname = `graphql-${environment.environmentId.slice(0, 8)}.alchemy-test-2.us`;

      const program = (targetPort?: number) =>
        Effect.gen(function* () {
          const { project: site, environment } = yield* sharedPartition;
          const domain = yield* Railway.CustomDomain("Www", {
            service: { serviceId: service.id },
            environment,
            domain: hostname,
            ...(targetPort === undefined ? {} : { targetPort }),
          });
          return { project: site, domain };
        });

      const created = yield* stack.deploy(program(5678));
      yield* expectSettled(stack, program(5678));

      expect(created.domain.domain).toEqual(hostname);
      expect(created.domain.serviceId).toEqual(service.id);
      expect(created.domain.projectId).toEqual(project.projectId);
      expect(created.domain.environmentId).toEqual(environment.environmentId);
      expect(created.domain.targetPort).toEqual(5678);

      const listed = yield* listLive(environment.environmentId, project.projectId, service.id);
      const fetched = listed.find((item) => item.id === created.domain.customDomainId);
      expect(fetched).toBeDefined();
      expect(fetched?.domain).toEqual(hostname);
      expect(fetched?.targetPort).toEqual(5678);

      const outOfBand = yield* readCustomDomain(created.domain.customDomainId, project.projectId);
      expect(outOfBand.id).toEqual(created.domain.customDomainId);
      expect(outOfBand.domain).toEqual(hostname);
      expect(outOfBand.targetPort).toEqual(5678);

      const updated = yield* stack.deploy(program(8080));

      expect(updated.domain.customDomainId).toEqual(created.domain.customDomainId);
      expect(updated.domain.targetPort).toEqual(8080);
      expect(updated.domain.domain).toEqual(hostname);
      expect(updated.project.projectId).toEqual(project.projectId);

      const fetchedUpdate = yield* readCustomDomain(
        updated.domain.customDomainId,
        project.projectId,
      );
      expect(fetchedUpdate.targetPort).toEqual(8080);

      const cleared = yield* stack.deploy(program());
      expect(cleared.domain.customDomainId).toEqual(created.domain.customDomainId);
      expect(cleared.domain.targetPort).toBeUndefined();
      expect(
        (yield* readCustomDomain(created.domain.customDomainId, project.projectId)).targetPort ??
          null,
      ).toBeNull();

      yield* deleteCustomDomain(created.domain.customDomainId);
      expect(yield* waitUntilDomainGone(created.domain.customDomainId, project.projectId)).toEqual(
        "gone",
      );

      yield* stack.destroy();

      expect(yield* waitUntilDomainGone(created.domain.customDomainId, project.projectId)).toEqual(
        "gone",
      );
    }).pipe(Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:customdomain",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 120_000,
  },
);

inPartition.skipIf(!TEST_DOMAIN)(
  "a real hostname from RAILWAY_TEST_DOMAIN attaches and reports its verification status",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const hostname = TEST_DOMAIN!;

      const { project, environment } = yield* sharedPartition;

      const service = yield* createTargetService(project.projectId, environment.environmentId);

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { project: site, environment } = yield* sharedPartition;
          const domain = yield* Railway.CustomDomain("Www", {
            service: { serviceId: service.id },
            environment,
            domain: hostname,
          });
          return { project: site, domain };
        }),
      );

      expect(created.domain.domain).toEqual(hostname);
      expect(created.domain.customDomainId.length).toBeGreaterThan(0);

      const fetched = yield* readCustomDomainVerification(
        created.domain.customDomainId,
        project.projectId,
      );
      expect(fetched.domain).toEqual(hostname);
      expect(created.domain.verified).toEqual(fetched.status.verified);

      yield* stack.destroy();

      const domainGone = yield* waitUntilDomainGone(
        created.domain.customDomainId,
        project.projectId,
      );
      expect(domainGone).toEqual("gone");
    }).pipe(Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:customdomain",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 120_000,
  },
);

test.provider(
  "a custom domain with an empty hostname is refused before anything is written",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const refused = yield* stack
        .deploy(
          Railway.CustomDomain("EmptyWww", {
            service: { serviceId: "00000000-0000-0000-0000-000000000000" },
            environment: suiteProject,
            domain: "",
          }),
        )
        .pipe(Effect.flip);
      expect(refused).toMatchObject({
        _tag: "Railway.CustomDomainInputMissing",
        missing: "domain",
      });
      yield* stack.destroy();
    }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:customdomain", "live"],
    timeout: 60_000,
  },
);

const emptyService = (projectId: string, environmentId: string) =>
  Effect.acquireRelease(createEmptyService({ projectId, environmentId }), (service) =>
    deleteServiceAndWait(service.id, environmentId).pipe(Effect.orDie),
  );

test.provider(
  "a hostname change creates the new domain first and a service change replaces it",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const project = yield* stack.deploy(suiteProject);
      const first = yield* emptyService(project.projectId, project.environmentId);
      const second = yield* emptyService(project.projectId, project.environmentId);
      const hostname = (label: string) => `${testName(label)}.alchemy-test-2.us`;
      const deploy = (serviceId: string, domain: string) =>
        stack.deploy(
          Railway.CustomDomain("Www", {
            service: Effect.succeed({ serviceId }),
            environment: suiteProject,
            domain,
          }),
        );

      const created = yield* deploy(first.id, hostname("one"));
      expect(created.serviceId).toEqual(first.id);
      expect(created.environmentId).toEqual(project.environmentId);

      const renamed = yield* deploy(first.id, hostname("two"));
      expect(renamed.customDomainId).not.toEqual(created.customDomainId);
      expect(renamed.domain).toEqual(hostname("two"));
      expect(yield* waitUntilDomainGone(created.customDomainId, project.projectId)).toEqual("gone");

      const moved = yield* deploy(second.id, hostname("two"));
      expect(moved.customDomainId).not.toEqual(renamed.customDomainId);
      expect(moved.serviceId).toEqual(second.id);
      expect(yield* waitUntilDomainGone(renamed.customDomainId, project.projectId)).toEqual("gone");
      expect(
        (yield* listLive(project.environmentId, project.projectId, second.id)).map(
          (item) => item.id,
        ),
      ).toEqual([moved.customDomainId]);

      yield* stack.destroy();
      expect(yield* waitUntilDomainGone(moved.customDomainId, project.projectId)).toEqual("gone");
    }).pipe(Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:customdomain",
      "provider:railway:project",
      "provider:railway:service",
      "live",
    ],
    timeout: 240_000,
    exclusive: "railway:suite-primary",
  },
);

// Railway has no ownership marker on a custom domain, so an unrecorded hostname is taken only with adopt(true).
test.provider(
  "a hostname that already exists on the service is taken over only with adopt",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const project = yield* stack.deploy(suiteProject);
      const service = yield* emptyService(project.projectId, project.environmentId);
      const hostname = `${testName("adopt")}.alchemy-test-2.us`;
      const existing = yield* createCustomDomain({
        domain: hostname,
        environmentId: project.environmentId,
        projectId: project.projectId,
        serviceId: service.id,
      });
      const domain = Railway.CustomDomain("Www", {
        service: { serviceId: service.id },
        environment: project,
        domain: hostname,
      });

      const refused = yield* stack.deploy(domain).pipe(Effect.flip);
      expect(refused).toBeInstanceOf(OwnedBySomeoneElse);

      const adopted = yield* stack.deploy(domain.pipe(adopt(true)));
      expect(adopted.customDomainId).toEqual(existing.id);

      yield* stack.destroy();
      expect(yield* waitUntilDomainGone(existing.id, project.projectId)).toEqual("gone");
    }).pipe(Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:customdomain",
      "provider:railway:project",
      "provider:railway:service",
      "live",
    ],
    timeout: 90_000,
    exclusive: "railway:suite-primary",
  },
);

// `customDomainAvailable` refuses a hostname another service holds or Railway reserves before calling `customDomainCreate`.
test.provider(
  "a hostname another service holds or Railway reserves fails immediately with CustomDomainUnavailable",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const project = yield* stack.deploy(suiteProject);
      const holder = yield* emptyService(project.projectId, project.environmentId);
      const service = yield* emptyService(project.projectId, project.environmentId);
      const hostname = `${testName("taken")}.example.com`;
      yield* Effect.acquireRelease(
        createCustomDomain({
          domain: hostname,
          environmentId: project.environmentId,
          projectId: project.projectId,
          serviceId: holder.id,
        }),
        (existing) => deleteCustomDomain(existing.id).pipe(Effect.orDie),
      );

      const [elapsed, refused] = yield* stack
        .deploy(
          Railway.CustomDomain("Www", {
            service: { serviceId: service.id },
            environment: project,
            domain: hostname,
          }),
        )
        .pipe(Effect.flip, Effect.timed);
      expect(refused).toMatchObject({
        _tag: "Railway.CustomDomainUnavailable",
        domain: hostname,
        serviceId: service.id,
        reason: expect.stringContaining("in use"),
      });
      expect(Duration.toSeconds(elapsed)).toBeLessThan(10);
      expect(yield* listLive(project.environmentId, project.projectId, service.id)).toEqual([]);

      const reserved = yield* stack
        .deploy(
          Railway.CustomDomain("ReservedWww", {
            service: { serviceId: service.id },
            environment: project,
            domain: "railway.app",
          }),
        )
        .pipe(Effect.flip);
      expect(reserved).toMatchObject({
        _tag: "Railway.CustomDomainUnavailable",
        domain: "railway.app",
        serviceId: service.id,
        reason: expect.stringContaining("Railway Domains"),
      });

      yield* stack.destroy();
    }).pipe(Effect.scoped, logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:customdomain",
      "provider:railway:project",
      "provider:railway:service",
      "live",
    ],
    timeout: 90_000,
    exclusive: "railway:suite-primary",
  },
);

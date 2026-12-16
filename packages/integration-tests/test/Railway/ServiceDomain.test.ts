import * as Railway from "@alchemy.run/railway";
import { listServiceDomains } from "@alchemy.run/railway/ServiceDomain";
import { expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import { adopt, OwnedBySomeoneElse } from "alchemy/AdoptPolicy";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import { MinimumLogLevel } from "effect/References";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import { testName } from "../names.ts";
import { makeRailwayPartitionTest } from "./railwayTest.ts";

const createOutOfBandDomain = Query.fn((input: { environmentId: string; serviceId: string }) => {
  const created = RailwayApi.serviceDomainCreate({ input });
  return { id: created.id, domain: created.domain, suffix: created.suffix };
});

const updateOutOfBandDomain = Query.fn(
  (input: {
    domain: string;
    environmentId: string;
    serviceDomainId: string;
    serviceId: string;
    targetPort?: number;
  }) => RailwayApi.serviceDomainUpdate({ input }),
);

const updateOutOfBandDomainRetrying = Effect.fn(function* (input: {
  projectId: string;
  environmentId: string;
  serviceDomainId: string;
  serviceId: string;
  domain: string;
  targetPort: number;
}) {
  const maxResends = 5;
  for (let resends = 0; ; resends++) {
    const sent = yield* Effect.result(
      updateOutOfBandDomain({
        domain: input.domain,
        environmentId: input.environmentId,
        serviceDomainId: input.serviceDomainId,
        serviceId: input.serviceId,
        targetPort: input.targetPort,
      }),
    );
    if (Result.isSuccess(sent)) return;
    if (
      sent.failure._tag !== "RailwayRequestProcessingError" &&
      sent.failure._tag !== "RailwayOperationInProgress"
    ) {
      return yield* sent.failure;
    }
    if (resends < maxResends) {
      yield* Effect.sleep(Duration.seconds(Math.min(8, 2 * 2 ** resends)));
    }
    const observed = yield* Effect.result(
      listServiceDomains(input.projectId, input.environmentId, input.serviceId),
    );
    if (Result.isFailure(observed)) return yield* sent.failure;
    if (
      observed.success.some(
        (row) =>
          row.id === input.serviceDomainId &&
          row.domain === input.domain &&
          row.targetPort === input.targetPort,
      )
    ) {
      return;
    }
    if (resends >= maxResends) {
      return yield* sent.failure;
    }
  }
});

const rawServiceDomainDelete = Query.fn((id: string) => RailwayApi.serviceDomainDelete({ id }));

const deleteOutOfBandDomain = (id: string) =>
  rawServiceDomainDelete(id).pipe(
    Effect.catchTag("RailwayNotFound", () => Effect.void),
    Effect.retry({
      while: (error) =>
        error._tag === "RailwayDomainDeleteFailed" || error._tag === "RailwayOperationInProgress",
      schedule: Schedule.spaced("2 seconds"),
      times: 10,
    }),
    Effect.asVoid,
  );

const { partition: sharedPartition, inPartition } = makeRailwayPartitionTest(
  { providers: Railway.providers() },
  "ServiceDomain",
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

/** The Service, and a second generated domain on it when `domain` is given. */
const program = (domain?: { targetPort: number; subdomain: string }) =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const apiDecl = Railway.Service("DomainApi", {
      project,
      environment,
      image: "hashicorp/http-echo",
      port: 5678,
      healthcheckPath: "/health",
    });
    const extra =
      domain === undefined
        ? undefined
        : yield* Railway.ServiceDomain("Extra", { service: apiDecl, ...domain });
    const api = yield* apiDecl;
    return { api, extra };
  });

const moveProgram = (input: { target: "a" | "b"; subdomain: string; moveServiceBEnv?: boolean }) =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const serviceA = yield* Railway.Service("DomainSvcA", {
      project,
      environment,
      image: "hashicorp/http-echo",
      port: 5678,
      healthcheckPath: "/health",
    });
    const serviceB = yield* Railway.Service("DomainSvcB", {
      project,
      environment: input.moveServiceBEnv
        ? { environmentId: "00000000-0000-0000-0000-000000000000" }
        : environment,
      image: "hashicorp/http-echo",
      port: 5678,
      healthcheckPath: "/health",
    });
    const extra = yield* Railway.ServiceDomain("MovedExtra", {
      service: input.target === "a" ? serviceA : serviceB,
      targetPort: 5678,
      subdomain: input.subdomain,
    });
    return { serviceA, serviceB, extra };
  });

inPartition(
  "a second generated domain is created, retargeted in place, and deleted",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      // A label of the test's own: it is global across Railway.
      const subdomain = testName("alchemy-extra-domain");

      const created = yield* stack.deploy(program({ targetPort: 5678, subdomain }));
      const extra = created.extra!;
      expect(extra.url).toEqual(`https://${subdomain}.up.railway.app`);
      expect(extra.targetPort).toEqual(5678);
      // Beside the Service's own domain, not in place of it.
      expect(extra.domainId).not.toEqual(created.api.domainId);

      const live = () =>
        listServiceDomains(created.api.projectId, created.api.environmentId, created.api.serviceId);
      const listed = yield* live();
      expect(listed.map((row) => row.id)).toContain(created.api.domainId);
      expect(listed.find((row) => row.id === extra.domainId)?.domain).toEqual(
        `${subdomain}.up.railway.app`,
      );

      // The new domain reaches the Service's port; retry transient DNS/TLS while provisioning settles.
      const status = yield* HttpClient.get(extra.url).pipe(
        Effect.timeout("15 seconds"),
        Effect.map((response) => response.status),
        Effect.catchTag("HttpClientError", () => Effect.succeed(0)),
        Effect.catchTag("TimeoutError", () => Effect.succeed(0)),
        Effect.repeat({
          schedule: Schedule.spaced("5 seconds"),
          until: (code) => code === 200,
          times: 12,
        }),
      );
      expect(status).toEqual(200);

      // The port changes in place: the same domain, the same name.
      const retargeted = yield* stack.deploy(program({ targetPort: 9000, subdomain }));
      expect(retargeted.extra!.domainId).toEqual(extra.domainId);
      expect(retargeted.extra!.url).toEqual(extra.url);
      const retargetedRows = yield* live();
      expect(retargetedRows.find((row) => row.id === extra.domainId)?.targetPort).toEqual(9000);

      // Unchanged props plan nothing.
      const plan = yield* stack.plan(program({ targetPort: 9000, subdomain }));
      expect(plan.resources.Extra?.action).toEqual("noop");

      // Removing it leaves the Service's own domain.
      const removed = yield* stack.deploy(program());
      const remaining = yield* live().pipe(
        Effect.repeat({
          schedule: Schedule.spaced("1 second"),
          until: (rows) => !rows.some((row) => row.id === extra.domainId),
          times: 10,
        }),
      );
      expect(remaining.map((row) => row.id)).not.toContain(extra.domainId);
      expect(remaining.map((row) => row.id)).toContain(removed.api.domainId);

      yield* stack.destroy();
    }).pipe(logLevel),
  { timeout: 420_000, tags: ["provider:railway", "live"] },
);

inPartition(
  "moving a claimed subdomain deletes first and parent Service replace plans replace",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const subdomain = testName("alchemy-move-domain");

      const created = yield* stack.deploy(moveProgram({ target: "a", subdomain }));
      expect(created.extra.serviceId).toEqual(created.serviceA.serviceId);
      expect(created.extra.url).toEqual(`https://${subdomain}.up.railway.app`);

      const movePlan = yield* stack.plan(moveProgram({ target: "b", subdomain }));
      expect(movePlan.resources.MovedExtra?.action).toEqual("replace");
      if (movePlan.resources.MovedExtra?.action === "replace") {
        expect(movePlan.resources.MovedExtra.deleteFirst).toEqual(true);
      }

      const moved = yield* stack.deploy(moveProgram({ target: "b", subdomain }));
      expect(moved.extra.serviceId).toEqual(moved.serviceB.serviceId);
      expect(moved.extra.url).toEqual(created.extra.url);
      expect(moved.extra.domainId).not.toEqual(created.extra.domainId);

      const onA = yield* listServiceDomains(
        moved.serviceA.projectId,
        moved.serviceA.environmentId,
        moved.serviceA.serviceId,
      );
      expect(onA.map((row) => row.domain)).not.toContain(`${subdomain}.up.railway.app`);

      const onB = yield* listServiceDomains(
        moved.serviceB.projectId,
        moved.serviceB.environmentId,
        moved.serviceB.serviceId,
      );
      expect(onB.find((row) => row.id === moved.extra.domainId)?.domain).toEqual(
        `${subdomain}.up.railway.app`,
      );

      const parentReplacePlan = yield* stack.plan(
        moveProgram({
          target: "b",
          subdomain,
          moveServiceBEnv: true,
        }),
      );
      expect(parentReplacePlan.resources.DomainSvcB?.action).toEqual("replace");
      expect(parentReplacePlan.resources.MovedExtra?.action).toEqual("replace");
      if (parentReplacePlan.resources.MovedExtra?.action === "replace") {
        expect(parentReplacePlan.resources.MovedExtra.deleteFirst).toEqual(true);
      }

      yield* stack.destroy();
    }).pipe(logLevel),
  { timeout: 420_000, tags: ["provider:railway", "live"] },
);

const adoptProgram = (input: {
  includeDomain: boolean;
  subdomain: string;
  adoptExisting?: boolean;
}) =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const api = yield* Railway.Service("AdoptDomainApi", {
      project,
      environment,
      image: "hashicorp/http-echo",
      port: 5678,
      publicDomain: false,
    });
    if (!input.includeDomain) {
      return { api, extra: undefined };
    }
    const domain = Railway.ServiceDomain("AdoptedExtra", {
      service: api,
      targetPort: 5678,
      subdomain: input.subdomain,
    });
    const extra = yield* input.adoptExisting ? domain.pipe(adopt(true)) : domain;
    return { api, extra };
  });

inPartition(
  "an existing service domain with a matching subdomain requires adopt before takeover",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const subdomain = testName("alchemy-adopt-domain");
      const base = yield* stack.deploy(adoptProgram({ includeDomain: false, subdomain }));

      yield* Effect.scoped(
        Effect.gen(function* () {
          let destroyed = false;
          const created = yield* Effect.acquireRelease(
            createOutOfBandDomain({
              environmentId: base.api.environmentId,
              serviceId: base.api.serviceId,
            }).pipe(
              Effect.retry({
                while: (error) =>
                  error._tag === "RailwayServiceDomainCreateFailed" ||
                  error._tag === "RailwayServiceInstanceNotFound",
                schedule: Schedule.spaced("2 seconds"),
                times: 5,
              }),
            ),
            (d) => (destroyed ? Effect.void : deleteOutOfBandDomain(d.id).pipe(Effect.orDie)),
          );
          const suffix =
            created.suffix != null && created.suffix.length > 0
              ? created.suffix
              : created.domain.split(".").slice(1).join(".");
          const existing = { id: created.id, domain: `${subdomain}.${suffix}` };
          yield* updateOutOfBandDomainRetrying({
            projectId: base.api.projectId,
            environmentId: base.api.environmentId,
            serviceDomainId: existing.id,
            serviceId: base.api.serviceId,
            domain: existing.domain,
            targetPort: 5678,
          });
          const visible = yield* listServiceDomains(
            base.api.projectId,
            base.api.environmentId,
            base.api.serviceId,
          ).pipe(
            Effect.repeat({
              schedule: Schedule.spaced("1 second"),
              until: (rows) =>
                rows.some((row) => row.id === existing.id && row.domain === existing.domain),
              times: 10,
            }),
          );
          expect(
            visible.some((row) => row.id === existing.id && row.domain === existing.domain),
          ).toBe(true);

          const refused = yield* stack
            .deploy(adoptProgram({ includeDomain: true, subdomain }))
            .pipe(Effect.flip);
          expect(refused).toBeInstanceOf(OwnedBySomeoneElse);

          const adopted = yield* stack.deploy(
            adoptProgram({ includeDomain: true, subdomain, adoptExisting: true }),
          );
          expect(adopted.extra!.domainId).toEqual(existing.id);
          expect(adopted.extra!.domain).toEqual(existing.domain);

          yield* stack.destroy();
          destroyed = true;
          const remaining = yield* listServiceDomains(
            base.api.projectId,
            base.api.environmentId,
            base.api.serviceId,
          ).pipe(
            Effect.repeat({
              schedule: Schedule.spaced("1 second"),
              until: (rows) => !rows.some((row) => row.id === existing.id),
              times: 10,
            }),
          );
          expect(remaining.map((row) => row.id)).not.toContain(existing.id);
        }),
      );
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  { timeout: 420_000, tags: ["provider:railway", "live"] },
);

import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import { adopt, OwnedBySomeoneElse } from "alchemy/AdoptPolicy";
import * as Drift from "alchemy/Drift";
import * as Effect from "effect/Effect";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import { makeRailwayPartitionTest } from "../railwayTest.ts";
import { cdnCachingEnabled as cachingEnabled } from "./site.ts";

const { partition, inPartition } = makeRailwayPartitionTest(
  { providers: Railway.providers() },
  "Cdn",
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

// A public domain must exist before Railway can enable CDN caching.
const originService = (id: string) =>
  Effect.gen(function* () {
    const { project, environment } = yield* partition;
    return yield* Railway.Service(id, {
      project,
      environment,
      image: "nginx:alpine",
      port: 80,
      healthcheckPath: "/",
    });
  });

const origin = Effect.gen(function* () {
  const { project, environment } = yield* partition;
  const service = yield* originService("Origin");
  return { project, environment, service };
});

const origins = Effect.gen(function* () {
  const resources = yield* origin;
  const second = yield* originService("Origin2");
  return { ...resources, second };
});

const enableServiceCdn = Query.fn((serviceId: string, environmentId: string) => ({
  id: RailwayApi.enableServiceCdn({ input: { serviceId, environmentId } }).id,
}));

const updateEdgeConfig = Query.fn(
  (serviceId: string, environmentId: string, defaultTtlSeconds: number) => ({
    id: RailwayApi.updateServiceEdgeConfig({
      input: {
        serviceId,
        environmentId,
        config: { caching: { htmlCaching: "force", purgeOnDeploy: "ALL", defaultTtlSeconds } },
      },
    }).id,
  }),
);

const readConfig = Query.fn((serviceId: string, environmentId: string) => ({
  edgeConfig: RailwayApi.serviceInstance({
    serviceId,
    environmentId,
  }).edgeConfig.pipe(
    Query.map((config) => ({
      id: config.id,
      enabled: config.enabled,
      caching: config.caching.pipe(
        Query.map((caching) => ({
          mode: caching.mode,
          htmlCaching: caching.htmlCaching,
          purgeOnDeploy: caching.purgeOnDeploy,
          defaultTtlSeconds: caching.defaultTtlSeconds,
        })),
      ),
    })),
  ),
}));

inPartition.skipIf(!!process.env.FAST)(
  "enable, update, repair drift, move, and disable CDN while retaining its origins",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const resources = yield* origin;
          const cdn = yield* Railway.Website.Cdn("Cache", {
            service: resources.service,
            environment: resources.environment,
            htmlCaching: "AUTO",
            purgeOnDeploy: "HTML",
            defaultTtlSeconds: 60,
          });
          return { ...resources, cdn };
        }),
      );

      expect(created.service.domain).toEqual(expect.any(String));
      expect(created.cdn.enabled).toEqual(true);
      const initial = yield* readConfig(
        created.service.serviceId,
        created.environment.environmentId,
      );
      expect(initial.edgeConfig?.id).toEqual(created.cdn.edgeConfigId);
      expect(initial.edgeConfig?.enabled).toEqual(true);
      expect(initial.edgeConfig?.caching?.mode.toLowerCase()).not.toEqual("off");
      expect(initial.edgeConfig?.caching?.htmlCaching).toEqual("auto");
      expect(initial.edgeConfig?.caching?.purgeOnDeploy).toEqual("HTML");
      expect(initial.edgeConfig?.caching?.defaultTtlSeconds).toEqual(60);

      const updated = yield* stack.deploy(
        Effect.gen(function* () {
          const resources = yield* origin;
          const cdn = yield* Railway.Website.Cdn("Cache", {
            service: resources.service,
            environment: resources.environment,
            htmlCaching: "FORCE",
            purgeOnDeploy: "ALL",
            defaultTtlSeconds: 120,
          });
          return { ...resources, cdn };
        }),
      );

      expect(updated.service.serviceId).toEqual(created.service.serviceId);
      expect(updated.cdn.edgeConfigId).toEqual(created.cdn.edgeConfigId);
      expect(updated.cdn.enabled).toEqual(true);
      const changed = yield* readConfig(
        updated.service.serviceId,
        updated.environment.environmentId,
      );
      expect(changed.edgeConfig?.enabled).toEqual(true);
      expect(changed.edgeConfig?.caching?.mode.toLowerCase()).not.toEqual("off");
      expect(changed.edgeConfig?.caching?.htmlCaching).toEqual("force");
      expect(changed.edgeConfig?.caching?.purgeOnDeploy).toEqual("ALL");
      expect(changed.edgeConfig?.caching?.defaultTtlSeconds).toEqual(120);

      const { serviceId } = updated.service;
      const { environmentId } = updated.environment;
      yield* updateEdgeConfig(serviceId, environmentId, 300);
      const outOfBand = yield* readConfig(serviceId, environmentId).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("2 seconds"),
          until: (observed) => observed.edgeConfig?.caching?.defaultTtlSeconds === 300,
          times: 8,
        }),
      );
      expect(outOfBand.edgeConfig?.caching?.defaultTtlSeconds).toEqual(300);
      const detected = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(detected.resources.Cache?.action).toEqual("drifted");
      yield* Drift.repair(stack, { only: ["Cache"] }).pipe(Effect.provide(stack.state));
      const repaired = yield* readConfig(serviceId, environmentId);
      expect(repaired.edgeConfig?.caching?.defaultTtlSeconds).toEqual(120);

      // Origin stays deployed so the replacement does not also delete its old dependency.
      const moved = yield* stack.deploy(
        Effect.gen(function* () {
          const resources = yield* origins;
          const cdn = yield* Railway.Website.Cdn("Cache", {
            service: resources.second,
            environment: resources.environment,
            htmlCaching: "FORCE",
            purgeOnDeploy: "ALL",
            defaultTtlSeconds: 120,
          });
          return { ...resources, cdn };
        }),
      );
      expect(moved.cdn.serviceId).toEqual(moved.second.serviceId);
      const oldInstance = yield* cachingEnabled(serviceId, environmentId).pipe(
        Effect.repeat({ schedule: Schedule.spaced("3 seconds"), until: (on) => !on, times: 10 }),
      );
      const newInstance = yield* cachingEnabled(moved.second.serviceId, environmentId);
      expect({ oldInstance, newInstance }).toEqual({ oldInstance: false, newInstance: true });

      // Keep both dependencies deployed so this step tests CDN deletion alone.
      const retained = yield* stack.deploy(origins);
      expect(retained.service.serviceId).toEqual(created.service.serviceId);
      expect(retained.second.serviceId).toEqual(moved.second.serviceId);
      expect(retained.environment.environmentId).toEqual(created.environment.environmentId);

      const disabled = yield* cachingEnabled(retained.second.serviceId, environmentId).pipe(
        Effect.repeat({ schedule: Schedule.spaced("3 seconds"), until: (on) => !on, times: 10 }),
      );
      expect(disabled).toEqual(false);

      // Out-of-band CDN requires explicit adopt(true) before Alchemy takes it over.
      yield* enableServiceCdn(retained.service.serviceId, environmentId);
      const preExisting = yield* cachingEnabled(retained.service.serviceId, environmentId).pipe(
        Effect.repeat({ schedule: Schedule.spaced("2 seconds"), until: (on) => on, times: 10 }),
      );
      expect(preExisting).toEqual(true);

      const adoptStack = (allowAdopt: boolean) =>
        Effect.gen(function* () {
          const resources = yield* origins;
          const cdnEffect = Railway.Website.Cdn("AdoptedCache", {
            service: resources.service,
            environment: resources.environment,
            htmlCaching: "AUTO",
            purgeOnDeploy: "HTML",
            defaultTtlSeconds: 60,
          });
          const cdn = yield* allowAdopt ? cdnEffect.pipe(adopt(true)) : cdnEffect;
          return { ...resources, cdn };
        });

      const refused = yield* stack.deploy(adoptStack(false)).pipe(Effect.flip);
      expect(refused).toBeInstanceOf(OwnedBySomeoneElse);

      const adopted = yield* stack.deploy(adoptStack(true));
      expect(adopted.cdn.serviceId).toEqual(retained.service.serviceId);
      expect(adopted.cdn.enabled).toEqual(true);
      const adoptedConfig = yield* readConfig(retained.service.serviceId, environmentId);
      expect(adoptedConfig.edgeConfig?.enabled).toEqual(true);
      expect(adoptedConfig.edgeConfig?.caching?.defaultTtlSeconds).toEqual(60);

      yield* stack.destroy();
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:website",
      "live",
    ],
    timeout: 240_000,
  },
);

import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import * as Effect from "effect/Effect";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import { makeRailwayTest } from "./railwayTest.ts";
import { suitePartition } from "./suiteProject.ts";

const { test } = makeRailwayTest({ providers: Railway.providers() });

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

test.provider(
  "list workspace audit logs",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const types = yield* Railway.listAuditLogEventTypes();
      expect(types.length).toBeGreaterThan(0);
      for (const item of types) {
        expect(item.eventType.length).toBeGreaterThan(0);
        expect(item.description).toEqual(expect.any(String));
      }

      // Railway records the partition's environment create, so the project's log has at least that row.
      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          return { project, environment };
        }),
      );

      const projectLogs = yield* Railway.listAuditLogs({
        project: created.project,
        first: 10,
      }).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (rows) => rows.length > 0,
          times: 10,
        }),
      );
      expect(projectLogs.length).toBeGreaterThan(0);
      for (const log of projectLogs) {
        expect(log.projectId).toEqual(created.project.projectId);
        expect(log.id.length).toBeGreaterThan(0);
        expect(log.eventType.length).toBeGreaterThan(0);
        expect(log.createdAt).toEqual(expect.any(String));
      }

      const logs = yield* Railway.listAuditLogs({ first: 10 });
      expect(logs.length).toBeGreaterThan(0);

      const first = projectLogs[0]!;
      const fetched = yield* Railway.getAuditLog({ id: first.id });
      expect(fetched.id).toEqual(first.id);
      expect(fetched.eventType).toEqual(first.eventType);

      yield* stack.destroy();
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

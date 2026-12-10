import * as Railway from "@alchemy.run/railway";
import { describe, expect } from "@alchemy.run/test";
import * as Effect from "effect/Effect";
import { MinimumLogLevel } from "effect/References";
import {
  effectUIFixture,
  effectUIMemo,
  effectUIModes,
  verifyEffectUIRendering,
} from "../../Website/EffectUI.ts";
import { makeRailwayPartitionTest } from "../railwayTest.ts";
import { readServiceDeletedAt, waitUntilGone } from "../serviceQueries.ts";
import { suiteProject } from "../suiteProject.ts";

const { partition, inPartition } = makeRailwayPartitionTest(
  { providers: Railway.providers() },
  "EffectUI",
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

describe.sequential(
  "Railway EffectUI rendering modes",
  { tags: ["provider:railway", "provider:railway:website", "live"] },
  () => {
    for (const mode of effectUIModes) {
      inPartition.skipIf(mode !== "spa" && !!process.env.FAST)(
        `${mode}: renders every route and cleans up`,
        (stack) =>
          Effect.gen(function* () {
            yield* stack.destroy();
            const rootDir = yield* effectUIFixture(mode);
            const site = yield* stack.deploy(
              Effect.gen(function* () {
                const { environment } = yield* partition;
                const project = yield* suiteProject;
                return yield* Railway.Website.EffectUI("Web", {
                  rootDir,
                  memo: effectUIMemo,
                  project,
                  environment,
                });
              }),
            );
            expect(site.url).toBeDefined();
            expect(site.service).toBeDefined();
            const serviceId = site.service!.serviceId;
            expect((yield* readServiceDeletedAt(serviceId)).deletedAt == null).toBe(true);
            yield* verifyEffectUIRendering(site.url!, mode, { runtime: /Node\.js/ });

            yield* stack.destroy();
            expect(yield* waitUntilGone(serviceId)).toEqual("gone");
          }).pipe(logLevel),
        { timeout: 180_000 },
      );
    }
  },
);

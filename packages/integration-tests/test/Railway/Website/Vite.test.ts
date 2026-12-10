import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import * as Effect from "effect/Effect";
import { MinimumLogLevel } from "effect/References";
import * as pathe from "pathe";
import { cloneFixture } from "../../Cloudflare/Utils/Fixture.ts";
import { expectUrlContains } from "../../Cloudflare/Utils/Http.ts";
import { makeRailwayPartitionTest } from "../railwayTest.ts";
import { waitUntilGone } from "../serviceQueries.ts";
import { suiteProject } from "../suiteProject.ts";
import { cdnCacheHeader, cdnCachingEnabled, expectHealthy } from "./site.ts";

const { partition: sharedPartition, inPartition } = makeRailwayPartitionTest(
  { providers: Railway.providers() },
  "Vite",
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const fixtureDir = pathe.resolve(import.meta.dirname, "../../Cloudflare/Website/vite-spa-fixture");
const tempRoot = pathe.resolve(import.meta.dirname, "../../../.tmp");
const fixtureEntries = ["index.html", "package.json", "src"];

inPartition.skipIf(!!process.env.FAST)(
  "Vite SPA: deploy behind the CDN, GET /, destroy, gone",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const rootDir = yield* cloneFixture(fixtureDir, {
        prefix: "alchemy-vite-railway-",
        tempRoot,
        entries: fixtureEntries,
      });

      const deployed = yield* stack.deploy(
        Effect.gen(function* () {
          const { environment } = yield* sharedPartition;
          const project = yield* suiteProject;
          const site = yield* Railway.Website.Vite("Web", {
            project,
            environment,
            rootDir,
            memo: { include: ["index.html", "src/**", "package.json"] },
          });
          return { site };
        }),
      );

      const url = deployed.site.url;
      expect(url).toBeDefined();
      expect(url).toMatch(/^https:\/\//);
      expect(deployed.site.service).toBeDefined();
      expect(deployed.site.service!.serviceId.length).toBeGreaterThan(0);
      expect(deployed.site.project).toBeDefined();
      const { serviceId, environmentId } = deployed.site.service!;

      yield* expectUrlContains(`${url!}/`, "Vite SPA fixture", {
        timeout: "90 seconds",
        label: "vite spa index",
      });
      yield* expectUrlContains(`${url!}/missing-client-route`, "Vite SPA fixture", {
        timeout: "15 seconds",
        label: "vite spa fallback",
      });
      expect(yield* expectHealthy(url!)).toContain("ok");
      expect(yield* cdnCachingEnabled(serviceId, environmentId)).toBe(true);
      expect(yield* cdnCacheHeader(`${url!}/`)).toMatch(/^(HIT|STALE|MISS|DYNAMIC)$/);

      // `name` renames the site's Service in place.
      const generated = deployed.site.service!.name;
      const name = generated.slice(0, -1) + (generated.endsWith("z") ? "y" : "z");
      const renamed = yield* stack.deploy(
        Effect.gen(function* () {
          const { environment } = yield* sharedPartition;
          const project = yield* suiteProject;
          const site = yield* Railway.Website.Vite("Web", {
            project,
            environment,
            rootDir,
            name,
            memo: { include: ["index.html", "src/**", "package.json"] },
          });
          return { site };
        }),
      );
      expect(renamed.site.service!.serviceId).toEqual(deployed.site.service!.serviceId);
      expect(renamed.site.service!.name).toEqual(name);

      yield* stack.destroy();
      expect(yield* waitUntilGone(serviceId)).toEqual("gone");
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
    timeout: 200_000,
  },
);

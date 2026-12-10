import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { MinimumLogLevel } from "effect/References";
import * as pathe from "pathe";
import { cloneFixture } from "../../Cloudflare/Utils/Fixture.ts";
import { expectUrlContains } from "../../Cloudflare/Utils/Http.ts";
import { makeRailwayPartitionTest } from "../railwayTest.ts";
import { waitUntilGone } from "../serviceQueries.ts";
import { suiteProject } from "../suiteProject.ts";

const { partition, inPartition } = makeRailwayPartitionTest(
  { providers: Railway.providers() },
  "Octane",
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const fixtureDir = pathe.resolve(import.meta.dirname, "../../AWS/Website/fixtures/octane-app");
const tempRoot = pathe.resolve(import.meta.dirname, "../../../.tmp");
const fixtureEntries = [
  ".gitignore",
  "package.json",
  "octane.config.ts",
  "vite.config.ts",
  "index.html",
  "src",
  "public",
];

inPartition.skipIf(!!process.env.FAST)(
  "Octane: deploy, GET /, destroy, gone",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const rootDir = yield* cloneFixture(fixtureDir, {
        prefix: "alchemy-octane-railway-",
        tempRoot,
        entries: fixtureEntries,
      });

      const fs = yield* FileSystem.FileSystem;
      const pathMod = yield* Path.Path;
      const configPath = pathMod.join(rootDir, "octane.config.ts");
      const raw = yield* fs.readFileString(configPath);
      expect(raw).not.toContain("adapter:");
      expect(raw).not.toContain("@alchemy.run/frontend-frameworks");

      const deployed = yield* stack.deploy(
        Effect.gen(function* () {
          const { environment } = yield* partition;
          const project = yield* suiteProject;
          const site = yield* Railway.Website.Octane("Web", {
            project,
            environment,
            rootDir,
            memo: {
              include: [
                "src/**",
                "public/**",
                "package.json",
                "octane.config.ts",
                "vite.config.ts",
                "index.html",
              ],
            },
          });
          return { site };
        }),
      );

      expect(yield* fs.readFileString(configPath)).toBe(raw);
      const url = deployed.site.url;
      expect(url).toBeDefined();
      expect(url).toMatch(/^https:\/\//);
      expect(deployed.site.service).toBeDefined();
      expect(deployed.site.project).toBeDefined();

      yield* expectUrlContains(`${url!}/`, "OCTANE_AWS_PAGE_MARKER", {
        timeout: "90 seconds",
        label: "home page",
      });
      yield* expectUrlContains(`${url!}/api/hello?echo=roundtrip`, "OCTANE_AWS_API_MARKER", {
        timeout: "30 seconds",
        label: "api route",
      });

      const serviceId = deployed.site.service!.serviceId;
      yield* stack.destroy();
      const gone = yield* waitUntilGone(serviceId);
      expect(gone).toEqual("gone");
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

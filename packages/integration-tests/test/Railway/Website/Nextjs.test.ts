import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import * as Effect from "effect/Effect";
import { MinimumLogLevel } from "effect/References";
import * as pathe from "pathe";
import { cloneFixture } from "../../Cloudflare/Utils/Fixture.ts";
import { expectUrlContains } from "../../Cloudflare/Utils/Http.ts";
import { prepareNextjsFixture } from "../../Cloudflare/Website/TypeScriptCompat.ts";
import { makeRailwayPartitionTest } from "../railwayTest.ts";
import { waitUntilGone } from "../serviceQueries.ts";
import { suiteProject } from "../suiteProject.ts";

const { partition, inPartition } = makeRailwayPartitionTest(
  { providers: Railway.providers() },
  "Nextjs",
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const fixtureDir = pathe.resolve(import.meta.dirname, "../../AWS/Website/fixtures/nextjs-app");
const fixtureEntries = [
  ".gitignore",
  "package.json",
  "next.config.ts",
  "tsconfig.json",
  "app",
  "public",
];

inPartition.skipIf(!!process.env.FAST)(
  "Nextjs: deploy, GET /, destroy, gone",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      // Clone OUTSIDE the repo (OS temp dir): an in-workspace clone makes
      // Next treat the alchemy monorepo as the workspace root and look up
      // the root's typescript (catalog:build = tsgo, which has no JS compiler).
      const rootDir = yield* cloneFixture(fixtureDir, {
        prefix: "alchemy-nextjs-railway-",
        entries: fixtureEntries,
      });
      yield* prepareNextjsFixture(rootDir);

      const deployed = yield* stack.deploy(
        Effect.gen(function* () {
          const { environment } = yield* partition;
          const project = yield* suiteProject;
          const site = yield* Railway.Website.Nextjs("Web", {
            project,
            environment,
            rootDir,
            memo: {
              include: ["app/**", "public/**", "package.json", "next.config.ts", "tsconfig.json"],
            },
          });
          return { site };
        }),
      );

      const url = deployed.site.url;
      expect(url).toBeDefined();
      expect(url).toMatch(/^https:\/\//);
      expect(deployed.site.service).toBeDefined();
      expect(deployed.site.project).toBeDefined();

      yield* expectUrlContains(`${url!}/`, "NEXTJS_AWS_PAGE_MARKER", {
        timeout: "90 seconds",
        label: "home page",
      });
      yield* expectUrlContains(`${url!}/api/hello?echo=roundtrip`, "NEXTJS_AWS_API_MARKER", {
        timeout: "30 seconds",
        label: "api route",
      });
      yield* expectUrlContains(`${url!}/static`, "NEXTJS_AWS_STATIC_MARKER", {
        timeout: "30 seconds",
        label: "extra route",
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

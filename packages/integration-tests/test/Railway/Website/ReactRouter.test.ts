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

const { partition, inPartition } = makeRailwayPartitionTest(
  { providers: Railway.providers() },
  "ReactRouter",
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const fixtureDir = pathe.resolve(
  import.meta.dirname,
  "../../AWS/Website/fixtures/react-router-app",
);
const tempRoot = pathe.resolve(import.meta.dirname, "../../../.tmp");
const fixtureEntries = [
  ".gitignore",
  "package.json",
  "react-router.config.ts",
  "vite.config.ts",
  "app",
  "public",
];

inPartition.skipIf(!!process.env.FAST)(
  "ReactRouter: deploy, GET /, destroy, gone",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const rootDir = yield* cloneFixture(fixtureDir, {
        prefix: "alchemy-react-router-railway-",
        tempRoot,
        entries: fixtureEntries,
      });

      const deployed = yield* stack.deploy(
        Effect.gen(function* () {
          const { environment } = yield* partition;
          const project = yield* suiteProject;
          const site = yield* Railway.Website.ReactRouter("Web", {
            project,
            environment,
            rootDir,
            memo: {
              include: [
                "app/**",
                "public/**",
                "package.json",
                "react-router.config.ts",
                "vite.config.ts",
              ],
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

      yield* expectUrlContains(`${url!}/`, "REACT_ROUTER_AWS_PAGE_MARKER", {
        timeout: "60 seconds",
        label: "home page",
      });
      yield* expectUrlContains(`${url!}/api/hello?echo=roundtrip`, "REACT_ROUTER_AWS_API_MARKER", {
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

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
import { expectHealthy } from "./site.ts";

const { partition, inPartition } = makeRailwayPartitionTest(
  { providers: Railway.providers() },
  "Astro",
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const fixtureDir = pathe.resolve(import.meta.dirname, "../../AWS/Website/fixtures/astro-app");
const tempRoot = pathe.resolve(import.meta.dirname, "../../../.tmp");
const fixtureEntries = [".gitignore", "package.json", "astro.config.mjs", "src", "public"];

inPartition.skipIf(!!process.env.FAST)(
  "Astro SSR: GET / and a dynamic API route",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const rootDir = yield* cloneFixture(fixtureDir, {
        prefix: "alchemy-astro-railway-",
        tempRoot,
        entries: fixtureEntries,
      });

      const deployed = yield* stack.deploy(
        Effect.gen(function* () {
          const { environment } = yield* partition;
          const project = yield* suiteProject;
          const site = yield* Railway.Website.Astro("Web", {
            project,
            environment,
            rootDir,
            memo: { include: ["src/**", "public/**", "package.json", "astro.config.mjs"] },
          });
          return { site };
        }),
      );

      const url = deployed.site.url;
      expect(url).toBeDefined();
      expect(url).toMatch(/^https:\/\//);
      expect(deployed.site.service).toBeDefined();

      yield* expectUrlContains(`${url!}/`, "ASTRO_AWS_PAGE_MARKER", {
        timeout: "90 seconds",
        label: "astro ssr home",
      });
      yield* expectUrlContains(`${url!}/api/hello?echo=roundtrip`, "ASTRO_AWS_API_MARKER", {
        timeout: "30 seconds",
        label: "astro api route",
      });

      expect(yield* expectHealthy(url!)).toContain("ok");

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

import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import { adopt } from "alchemy/AdoptPolicy";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { MinimumLogLevel } from "effect/References";
import { cloneFixture } from "../../Cloudflare/Utils/Fixture.ts";
import { expectResponse, expectUrlContains } from "../../Cloudflare/Utils/Http.ts";
import { testName } from "../../names.ts";
import { makeRailwayPartitionTest } from "../railwayTest.ts";
import { deleteService, waitUntilGone } from "../serviceQueries.ts";
import { suiteProject } from "../suiteProject.ts";
import { cdnCacheHeader, cdnCachingEnabled, expectHealthy } from "./site.ts";

const { partition: sharedPartition, inPartition } = makeRailwayPartitionTest(
  { providers: Railway.providers() },
  "StaticSite",
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const NOT_FOUND_MARKER = "STATICSITE_NOT_FOUND_PAGE";

const cloneStaticSite = (prefix: string) =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    return yield* cloneFixture(path.join(import.meta.dirname, "fixtures", "staticsite"), {
      prefix,
      tempRoot: path.join(import.meta.dirname, "..", "..", "..", ".tmp"),
      entries: ["src", "build.sh"],
    });
  });

inPartition.skipIf(!!process.env.FAST)(
  "StaticSite: build, serve the errorPage behind the CDN, redeploy changed content",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const cwd = yield* cloneStaticSite("alchemy-staticsite-railway-");
      yield* fs.writeFileString(
        path.join(cwd, "src", "not-found.html"),
        `<!doctype html><html><body><h1>${NOT_FOUND_MARKER}</h1></body></html>\n`,
      );

      const program = Effect.gen(function* () {
        const { environment } = yield* sharedPartition;
        const project = yield* suiteProject;
        const site = yield* Railway.Website.StaticSite("Blog", {
          project,
          environment,
          cwd,
          command: "bash build.sh",
          shell: true,
          outdir: "dist",
          errorPage: "not-found.html",
          edgeRules: [
            {
              description: "Block /blocked",
              priority: 10,
              if: { attr: "http.path", op: "matches", value: "/blocked*" },
              then: { action: "block", params: { status: 403, body: "site-edge-blocked" } },
            },
          ],
        });
        return { site };
      });

      const deployed = yield* stack.deploy(program);
      const url = deployed.site.url;
      expect(url).toBeDefined();
      expect(url).toMatch(/^https:\/\//);
      expect(deployed.site.service).toBeDefined();
      const { serviceId, environmentId } = deployed.site.service!;

      yield* expectUrlContains(`${url!}/`, "Railway StaticSite fixture", {
        timeout: "90 seconds",
        label: "staticsite index",
      });
      expect(yield* expectHealthy(url!)).toContain("ok");

      yield* expectResponse(
        `${url!}/blocked`,
        ({ status, body }) =>
          status !== 403
            ? `status ${status}`
            : body.includes("site-edge-blocked")
              ? undefined
              : "missing edge rule body",
        { timeout: "60 seconds", label: "staticsite forwarded edgeRules" },
      );

      yield* expectResponse(
        `${url!}/no-such-page`,
        ({ status, body }) =>
          status !== 404
            ? `status ${status}`
            : body.includes(NOT_FOUND_MARKER)
              ? undefined
              : "not the errorPage",
        { timeout: "20 seconds", label: "staticsite errorPage" },
      );
      expect(yield* cdnCachingEnabled(serviceId, environmentId)).toBe(true);
      expect(yield* cdnCacheHeader(`${url!}/`)).toMatch(/^(HIT|STALE|MISS|DYNAMIC)$/);

      const indexPath = path.join(cwd, "src", "index.html");
      const index = yield* fs.readFileString(indexPath);
      yield* fs.writeFileString(
        indexPath,
        index.replaceAll("Railway StaticSite fixture", "Railway StaticSite fixture v2"),
      );
      const redeployed = yield* stack.deploy(program);
      yield* expectUrlContains(`${url!}/`, "Railway StaticSite fixture v2", {
        timeout: "30 seconds",
        label: "staticsite index v2",
      });
      expect(redeployed.site.service?.serviceId).toEqual(serviceId);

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
    // Covers two consecutive Railway builds plus destroy.
    timeout: 240_000,
  },
);

const createService = Query.fn(
  (input: { projectId: string; environmentId: string; name: string }) => ({
    id: RailwayApi.serviceCreate({
      input: {
        projectId: input.projectId,
        environmentId: input.environmentId,
        name: input.name,
        source: { image: "hashicorp/http-echo" },
      },
    }).id,
  }),
);

const setStartCommand = Query.fn(
  (input: { environmentId: string; serviceId: string; startCommand: string }) =>
    RailwayApi.serviceInstanceUpdate({
      environmentId: input.environmentId,
      serviceId: input.serviceId,
      input: { startCommand: input.startCommand },
    }),
);

const readStartCommand = Query.fn((environmentId: string, serviceId: string) => ({
  startCommand: RailwayApi.serviceInstance({ environmentId, serviceId }).startCommand,
}));

inPartition.skipIf(!!process.env.FAST)(
  "StaticSite takes over a service and clears its start command",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const cwd = yield* cloneStaticSite("alchemy-staticsite-takeover-");

      // A service the site takes over, still starting a command of its own.
      const { environment } = yield* sharedPartition;
      const name = testName("site-takeover");
      const existing = yield* createService({
        projectId: environment.projectId,
        environmentId: environment.environmentId,
        name,
      });

      let destroyed = false;
      yield* Effect.gen(function* () {
        yield* setStartCommand({
          environmentId: environment.environmentId,
          serviceId: existing.id,
          startCommand: "/http-echo -text=stale",
        });

        const deployed = yield* stack.deploy(
          Effect.gen(function* () {
            const { environment } = yield* sharedPartition;
            const project = yield* suiteProject;
            return yield* Railway.Website.StaticSite("Blog", {
              project,
              environment,
              name,
              cwd,
              command: "bash build.sh",
              shell: true,
              outdir: "dist",
            });
          }).pipe(adopt(true)),
        );

        expect(deployed.service!.serviceId).toEqual(existing.id);
        const instance = yield* readStartCommand(environment.environmentId, existing.id);
        expect(instance.startCommand ?? "").toEqual("");
        yield* expectUrlContains(`${deployed.url!}/`, "Railway StaticSite fixture", {
          timeout: "2 minutes",
        });

        yield* stack.destroy();
        destroyed = true;
        expect(yield* waitUntilGone(existing.id)).toEqual("gone");
      }).pipe(
        Effect.ensuring(
          Effect.suspend(() =>
            destroyed ? Effect.void : deleteService(existing.id).pipe(Effect.ignore),
          ),
        ),
      );
    }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:service", "provider:railway:website", "live"],
    timeout: 300_000,
  },
);

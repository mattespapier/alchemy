import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { MinimumLogLevel } from "effect/References";
import {
  expectResponse,
  expectUrlContains,
  expectUrlRedirect,
} from "../../Cloudflare/Utils/Http.ts";
import { makeRailwayPartitionTest } from "../railwayTest.ts";
import { waitUntilGone } from "../serviceQueries.ts";
import { suiteProject } from "../suiteProject.ts";

const { partition: sharedPartition, inPartition } = makeRailwayPartitionTest(
  { providers: Railway.providers() },
  "ServiceWebsite",
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const readServiceKindAndDomains = Query.fn(
  (projectId: string, environmentId: string, serviceId: string) => {
    const service = RailwayApi.service({ id: serviceId });
    const instance = RailwayApi.serviceInstance({ environmentId, serviceId });
    return {
      kind: service.kind,
      domains: RailwayApi.domains({ projectId, environmentId, serviceId }).serviceDomains.pipe(
        Query.map((domain) => ({
          id: domain.id,
          domain: domain.domain,
          deletedAt: domain.deletedAt,
          syncStatus: domain.syncStatus,
        })),
      ),
      latestDeployment: instance.latestDeployment.pipe(
        Query.map((deployment) => ({
          id: deployment.id,
          status: deployment.status,
          meta: deployment.meta,
          instances: deployment.instances.pipe(Query.map((row) => ({ status: row.status }))),
        })),
      ),
    };
  },
);

const makeStaticWebsiteFixture = Effect.fn(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const tempRoot = path.join(import.meta.dirname, "..", "..", "..", ".tmp");
  yield* fs.makeDirectory(tempRoot, { recursive: true });
  const dir = yield* fs.makeTempDirectoryScoped({
    directory: tempRoot,
    prefix: "alchemy-service-website-",
  });
  const distDir = path.join(dir, "dist");
  yield* fs.makeDirectory(distDir, { recursive: true });
  yield* fs.writeFileString(
    path.join(dir, "railpack.json"),
    `${JSON.stringify(
      {
        steps: { build: { commands: ["echo ready"] } },
        deploy: { inputs: [{ local: true, include: ["dist"] }] },
      },
      null,
      2,
    )}\n`,
  );
  yield* fs.writeFileString(
    path.join(distDir, "index.html"),
    "<!doctype html><html><body><h1>WEBSITE_HOME</h1></body></html>\n",
  );
  yield* fs.writeFileString(
    path.join(distDir, "about.html"),
    "<!doctype html><html><body><h1>WEBSITE_ABOUT</h1></body></html>\n",
  );
  yield* fs.writeFileString(
    path.join(distDir, "404.html"),
    "<!doctype html><html><body><h1>WEBSITE_CUSTOM_404</h1></body></html>\n",
  );
  yield* fs.writeFileString(path.join(distDir, "_headers"), "/*\n  x-site-header: ok\n");
  yield* fs.writeFileString(path.join(distDir, "_redirects"), "/old /about 301\n");
  return dir;
});

// Slow: runs two Railpack static website builds plus live edge routing assertions.
inPartition.skipIf(!!process.env.FAST)(
  "Service website: deploy static release with 0 containers, serve _headers/_redirects/fallback, then clear fallback",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const context = yield* makeStaticWebsiteFixture();

      const program = (website: Railway.ServiceWebsiteConfig | null) =>
        Effect.gen(function* () {
          const { environment } = yield* sharedPartition;
          const project = yield* suiteProject;
          const site = yield* Railway.Service("Site", {
            project,
            environment,
            context,
            website,
          });
          return { site };
        });

      const deployed = yield* stack.deploy(program({ static: "dist", fallback: "index.html" }));
      const { serviceId, projectId, environmentId, url, domainId } = deployed.site;
      expect(url).toMatch(/^https:\/\//);
      expect(domainId).toBeDefined();
      expect(deployed.site.website).toEqual({
        static: "dist",
        fallback: "index.html",
      });

      const live = yield* readServiceKindAndDomains(projectId, environmentId, serviceId);
      expect(live.kind).toEqual("WEBSITE");
      const liveDomains = live.domains.filter(
        (row) => row.deletedAt == null && row.syncStatus !== "DELETED",
      );
      expect(liveDomains.length).toEqual(1);
      expect(liveDomains[0]?.id).toEqual(domainId);
      expect(live.latestDeployment?.status).toEqual("SUCCESS");
      expect(live.latestDeployment?.instances).toEqual([]);
      expect(live.latestDeployment?.meta).toMatchObject({
        website: { runtime: "static" },
      });

      yield* expectResponse(
        `${url!}/`,
        ({ status, headers, body }) =>
          status !== 200
            ? `status ${status}`
            : headers.get("x-site-header") !== "ok"
              ? `header ${headers.get("x-site-header")}`
              : body.includes("WEBSITE_HOME")
                ? undefined
                : "missing home marker",
        { timeout: "60 seconds", label: "website root + _headers" },
      );

      yield* expectUrlContains(`${url!}/about`, "WEBSITE_ABOUT", {
        timeout: "30 seconds",
        label: "website /about",
      });

      yield* expectUrlRedirect(`${url!}/old`, "/about", {
        status: 301,
        timeout: "30 seconds",
        label: "website _redirects /old -> /about",
      });

      yield* expectResponse(
        `${url!}/missing-spa-route`,
        ({ status, body }) =>
          status !== 200
            ? `status ${status}`
            : body.includes("WEBSITE_HOME")
              ? undefined
              : "missing spa fallback body",
        { timeout: "30 seconds", label: "website spa fallback" },
      );

      const cleared = yield* stack.deploy(program({ static: "dist", fallback: null }));
      expect(cleared.site.serviceId).toEqual(serviceId);
      expect(cleared.site.domainId).toEqual(domainId);
      expect(cleared.site.website).toEqual({ static: "dist" });
      expect(cleared.site.deploymentId).not.toEqual(deployed.site.deploymentId);

      yield* expectResponse(
        `${url!}/missing-spa-route`,
        ({ status, body }) =>
          status !== 404
            ? `status ${status}`
            : body.includes("WEBSITE_CUSTOM_404")
              ? undefined
              : "missing 404.html body",
        { timeout: "60 seconds", label: "website 404 after clearing fallback" },
      );

      yield* stack.destroy();
      expect(yield* waitUntilGone(serviceId)).toEqual("gone");
    }).pipe(Effect.scoped, logLevel),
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

const makeServerWebsiteFixture = Effect.fn(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const tempRoot = path.join(import.meta.dirname, "..", "..", "..", ".tmp");
  yield* fs.makeDirectory(tempRoot, { recursive: true });
  const dir = yield* fs.makeTempDirectoryScoped({
    directory: tempRoot,
    prefix: "alchemy-service-website-upgrade-",
  });
  yield* fs.writeFileString(path.join(dir, "Dockerfile"), "FROM hashicorp/http-echo\n");
  return dir;
});

// Slow: runs three sequential deploys to verify image-to-website one-way upgrade and website config clearing.
inPartition.skipIf(!!process.env.FAST)(
  "Service website: one-way upgrade preserves serviceId and ServiceDomain, and website: null clears config",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const context = yield* makeServerWebsiteFixture();

      const initialProgram = Effect.gen(function* () {
        const { environment } = yield* sharedPartition;
        const project = yield* suiteProject;
        const api = yield* Railway.Service("Upgrade", {
          project,
          environment,
          image: "hashicorp/http-echo",
          port: 5678,
        });
        return { api };
      });

      const websiteProgram = (website: Railway.ServiceWebsiteConfig | null) =>
        Effect.gen(function* () {
          const { environment } = yield* sharedPartition;
          const project = yield* suiteProject;
          const api = yield* Railway.Service("Upgrade", {
            project,
            environment,
            context,
            port: 5678,
            website,
          });
          return { api };
        });

      const initial = yield* stack.deploy(initialProgram);
      const { serviceId, projectId, environmentId, domainId, domain } = initial.api;
      expect(domainId).toBeDefined();
      expect(domain).toBeDefined();
      expect(initial.api.website).toBeUndefined();
      const before = yield* readServiceKindAndDomains(projectId, environmentId, serviceId);
      expect(before.kind).toBeNull();

      const upgraded = yield* stack.deploy(websiteProgram({ static: false }));
      expect(upgraded.api.serviceId).toEqual(serviceId);
      expect(upgraded.api.domainId).toEqual(domainId);
      expect(upgraded.api.domain).toEqual(domain);
      expect(upgraded.api.website).toEqual({ static: false });
      const afterUpgrade = yield* readServiceKindAndDomains(projectId, environmentId, serviceId);
      expect(afterUpgrade.kind).toEqual("WEBSITE");

      const cleared = yield* stack.deploy(websiteProgram(null));
      expect(cleared.api.serviceId).toEqual(serviceId);
      expect(cleared.api.domainId).toEqual(domainId);
      expect(cleared.api.domain).toEqual(domain);
      expect(cleared.api.website).toBeUndefined();
      const afterClear = yield* readServiceKindAndDomains(projectId, environmentId, serviceId);
      expect(afterClear.kind).toEqual("WEBSITE");

      yield* stack.destroy();
      expect(yield* waitUntilGone(serviceId)).toEqual("gone");
    }).pipe(Effect.scoped, logLevel),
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

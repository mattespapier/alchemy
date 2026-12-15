import * as net from "node:net";
import * as Railway from "@alchemy.run/railway";
import { RAILWAY_AUTH_PROVIDER_NAME, RailwayAuth } from "@alchemy.run/railway/AuthProvider";
import type {
  RailwayAuthConfig,
  RailwayResolvedCredentials,
} from "@alchemy.run/railway/AuthProvider";
import {
  createRailwayFunctionRuntimeContext,
  createRailwayFunctionSupport,
  createRailwayHostedSupport,
} from "@alchemy.run/railway/hosted";
import {
  isTransientRevertPrimaryElectionError,
  observeCluster,
  splitResumedHighAvailabilityChanges,
} from "@alchemy.run/railway/internal/databaseCluster";
import {
  hasStagedPatchContent,
  splitStagedChanges,
} from "@alchemy.run/railway/internal/databaseDelete";
import {
  matchesAlchemyEnvironmentName,
  matchesAlchemyPhysicalName,
} from "@alchemy.run/railway/Metadata";
import { stagePartialName } from "@alchemy.run/railway/Ownership";
import { queuedUploadOf, uploadMessage } from "@alchemy.run/railway/Up";
import { describe, expect, it } from "@alchemy.run/test";
import { ConfigError } from "@distilled.cloud/core/errors";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { AuthProviders, getAuthProvider } from "alchemy/Auth/AuthProvider";
import * as Bundle from "alchemy/Bundle";
import * as Interaction from "alchemy/Interaction";
import * as Stack from "alchemy/Stack";
import { Stage } from "alchemy/Stage";
import * as ConfigProvider from "effect/ConfigProvider";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import { ChildProcess } from "effect/process";
import { ChildProcessSpawner } from "effect/process/ChildProcessSpawner";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";

const unitTags = ["unit", "provider:railway", "local"];

describe("Railway physical-name ownership", { tags: unitTags }, () => {
  it("rejects names a person chose that look like generated ones", () => {
    const handMade = [
      "my-production",
      "billing-database",
      "acme-frontend",
      "mycompanyproductionbackups",
      "alchsuite-testlive",
      "zealous-blessing",
      "sincere-perception",
      "billing-database-production-bkup",
      "postgres",
    ];
    expect(handMade.filter((name) => matchesAlchemyPhysicalName(name))).toEqual([]);
  });

  it("still takes extra environments named before createRailwayEnvironmentName", () => {
    expect(matchesAlchemyEnvironmentName("app-preview-dev-lbgiglj3f7rp2zng")).toBe(true);
    expect(matchesAlchemyEnvironmentName("my-production")).toBe(false);
  });
});

const authLayer = (env: Record<string, string>) =>
  RailwayAuth.pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        NodeServices.layer,
        SecureRandom.layerWebCrypto,
        Layer.succeed(AuthProviders, {}),
        ConfigProvider.layer(ConfigProvider.fromUnknown(env)),
        Interaction.layerNonInteractive(),
      ),
    ),
  );

const fromEnvironment = (env: Record<string, string>) =>
  Effect.gen(function* () {
    const auth = yield* getAuthProvider<RailwayAuthConfig, RailwayResolvedCredentials>(
      RAILWAY_AUTH_PROVIDER_NAME,
    );
    if (auth.readEnvironment === undefined) {
      return yield* Effect.die("Railway does not expose CI environment credentials");
    }
    const credentials = yield* auth.readEnvironment;
    return {
      token: Redacted.value(credentials.token),
      tokenKind: credentials.tokenKind,
      source: credentials.source.details,
    };
  }).pipe(Effect.provide(authLayer(env)));

describe("Railway token variables", { tags: unitTags }, () => {
  it.effect("each variable gives its token kind and names itself as the source", () =>
    Effect.gen(function* () {
      expect(yield* fromEnvironment({ RAILWAY_API_TOKEN: "account" })).toEqual({
        token: "account",
        tokenKind: "account",
        source: "RAILWAY_API_TOKEN",
      });
      expect(yield* fromEnvironment({ RAILWAY_TOKEN: "project" })).toEqual({
        token: "project",
        tokenKind: "project",
        source: "RAILWAY_TOKEN",
      });
    }),
  );

  it.effect(
    "RAILWAY_TOKEN wins over RAILWAY_API_TOKEN and RAILWAY_PROJECT_TOKEN without RAILWAY_TOKEN fails",
    () =>
      Effect.gen(function* () {
        expect(
          yield* fromEnvironment({ RAILWAY_API_TOKEN: "account", RAILWAY_TOKEN: "project" }),
        ).toEqual({
          token: "project",
          tokenKind: "project",
          source: "RAILWAY_TOKEN",
        });
        const error = yield* Effect.flip(
          fromEnvironment({ RAILWAY_PROJECT_TOKEN: "legacy", RAILWAY_API_TOKEN: "account" }),
        );
        expect(error._tag).toBe("AuthError");
        expect(error.cause).toBeInstanceOf(ConfigError);
        expect(error.message).toContain("RAILWAY_PROJECT_TOKEN");
      }),
  );
});

describe("Railway /up upload helpers", { tags: unitTags }, () => {
  it("matches only in-flight or built uploads carrying the exact uploadMessage", () => {
    const message = uploadMessage("web", "abc123");
    expect(message).toBe("alchemy web abc123");
    expect(
      queuedUploadOf({ id: "dep-1", status: "BUILDING", meta: { cliMessage: message } }, message),
    ).toBe("dep-1");
    expect(
      queuedUploadOf({ id: "dep-2", status: "SUCCESS", meta: { cliMessage: message } }, message),
    ).toBe("dep-2");
    expect(
      queuedUploadOf({ id: "dep-3", status: "FAILED", meta: { cliMessage: message } }, message),
    ).toBeUndefined();
    expect(
      queuedUploadOf({ id: "dep-4", status: "BUILDING", meta: { cliMessage: "other" } }, message),
    ).toBeUndefined();
    expect(
      queuedUploadOf({ id: "dep-5", status: "BUILDING", meta: null }, message),
    ).toBeUndefined();
    expect(queuedUploadOf(undefined, message)).toBeUndefined();
  });
});

const partialOf = (name: string, stage: string) => stagePartialName(name, stage);

describe("Railway ownership partial names", { tags: unitTags }, () => {
  it("gives look-alike stacks and stages their own partials", () => {
    const lookAlikes: ReadonlyArray<ReadonlyArray<readonly [string, string]>> = [
      [
        ["my app", "prod"],
        ["my-app", "prod"],
      ],
      [
        ["app", "feat/x"],
        ["app", "feat-x"],
      ],
      [
        ["a-b", "c"],
        ["a", "b-c"],
      ],
    ];
    expect(
      lookAlikes.filter(([first, second]) => partialOf(...first!) === partialOf(...second!)),
    ).toEqual([]);
  });

  it("names a partial as Railway allows, the same on every call", () => {
    const shapes: ReadonlyArray<readonly [string, string]> = [
      ["my-app", "prod"],
      ["my app", "feat/x"],
      ["a".repeat(80), "b".repeat(80)],
    ];
    expect(
      shapes.filter(([stack, stage]) => {
        const name = partialOf(stack, stage);
        return (
          !/^alchemy-[a-zA-Z0-9._-]+-[0-9a-f]{8}$/.test(name) ||
          name.length > 64 ||
          name !== partialOf(stack, stage)
        );
      }),
    ).toEqual([]);
    expect(partialOf("my-app", "prod")).toEqual("alchemy-my-app-prod-4e306ef8");
  });
});

describe("Railway hosted build errors", { tags: unitTags }, () => {
  it.effect("fails with ExtraFileMissing when writeContext cannot find a declared extraFile", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const virtualEntryPlugin = yield* Bundle.virtualEntryPlugin;
      const root = yield* fs.makeTempDirectoryScoped({ prefix: "alchemy-railway-extra-file-" });
      const entry = path.join(root, "server.mjs");
      const missing = path.join(root, "does-not-exist.txt");
      yield* fs.writeFileString(entry, "export default () => new Response('ok');\n");

      const hosted = createRailwayHostedSupport({
        stackName: "railway-unit",
        stage: "unit",
        virtualEntryPlugin,
        dotAlchemy: path.join(root, ".alchemy"),
      });

      const error = yield* hosted
        .writeContext({
          id: "Api",
          props: {
            main: entry,
            isExternal: true,
            extraFiles: [{ source: missing, dest: "assets/missing.txt" }],
          },
          hashed: {
            bundled: { files: [] },
            dockerfile: "FROM scratch\n",
            packageJson: undefined,
          },
        })
        .pipe(Effect.flip);

      expect(error).toBeInstanceOf(Railway.ExtraFileMissing);
      expect(error).toMatchObject({
        _tag: "Railway.ExtraFileMissing",
        source: missing,
        dest: "assets/missing.txt",
      });
    }).pipe(
      Effect.scoped,
      Effect.provide(NodeServices.layer),
      Effect.provideService(Stage, "unit"),
      Effect.provideService(Stack.Stack, {
        name: "railway-unit",
        stage: "unit",
        resources: {},
        bindings: {},
        actions: {},
      }),
    ),
  );

  it.effect(
    "fails with FunctionBundleNotSingleFile when a Function bundle emits multiple output files",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const virtualEntryPlugin = yield* Bundle.virtualEntryPlugin;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "alchemy-railway-fn-bundle-" });
        const entry = path.join(root, "handler.ts");
        yield* fs.writeFileString(
          entry,
          "export default async function handler() { return new Response('ok'); }\n",
        );

        const hosted = createRailwayFunctionSupport({
          stackName: "railway-unit",
          stage: "unit",
          virtualEntryPlugin,
        });

        const error = yield* hosted
          .bundleToSource({
            main: entry,
            isExternal: true,
            build: {
              output: { sourcemap: true },
            },
          })
          .pipe(Effect.flip);

        expect(error).toBeInstanceOf(Railway.FunctionBundleNotSingleFile);
        expect(error._tag).toBe("Railway.FunctionBundleNotSingleFile");
        if (error instanceof Railway.FunctionBundleNotSingleFile) {
          expect(error.files.length).toBeGreaterThan(1);
          expect(error.files).toContain("index.mjs");
        }
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect("resolves Function package pin versions from the user project directory first", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const virtualEntryPlugin = yield* Bundle.virtualEntryPlugin;
      const root = yield* fs.makeTempDirectoryScoped({ prefix: "alchemy-railway-fn-pin-" });
      const pkgDir = path.join(root, "node_modules", "user-pin-example");
      yield* fs.makeDirectory(pkgDir, { recursive: true });
      yield* fs.writeFileString(
        path.join(root, "package.json"),
        JSON.stringify({ name: "user-project", private: true }),
      );
      yield* fs.writeFileString(
        path.join(pkgDir, "package.json"),
        JSON.stringify({ name: "user-pin-example", version: "2.3.4", main: "index.js" }),
      );
      yield* fs.writeFileString(path.join(pkgDir, "index.js"), "export const tag = 'ok';\n");
      const entry = path.join(root, "handler.ts");
      yield* fs.writeFileString(
        entry,
        `import { tag } from "user-pin-example";\nexport default async function handler() { return new Response(tag); }\n`,
      );

      const hosted = createRailwayFunctionSupport({
        stackName: "railway-unit",
        stage: "unit",
        virtualEntryPlugin,
      });

      const result = yield* hosted.bundleToSource({
        main: entry,
        isExternal: true,
        build: { install: ["user-pin-example"] },
      });

      expect(result.source).toContain('import "user-pin-example@2.3.4";');
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.live(
    "redacts HTTP 500 error bodies in both createRailwayFunctionRuntimeContext and async canvas wrapper",
    () =>
      Effect.gen(function* () {
        const secret = "top-secret-500-redaction-token";

        const runtimeGlobals = globalThis as typeof globalThis & {
          __aFF?: (request: Request) => Promise<Response>;
        };
        yield* Effect.acquireRelease(
          Effect.sync(() => {
            const prevRuntime = globalThis.__ALCHEMY_RUNTIME__;
            const prevHandler = runtimeGlobals.__aFF;
            globalThis.__ALCHEMY_RUNTIME__ = true;
            return { prevRuntime, prevHandler };
          }),
          ({ prevRuntime, prevHandler }) =>
            Effect.sync(() => {
              globalThis.__ALCHEMY_RUNTIME__ = prevRuntime;
              runtimeGlobals.__aFF = prevHandler;
            }),
        );
        const rc = createRailwayFunctionRuntimeContext("Railway.Function")("RedactedFn");
        yield* rc.serve(
          Effect.succeed(
            HttpServerResponse.text("ok", {
              headers: { [`x-bad\r\n${secret}`]: "1" },
            }),
          ),
        );
        const registered = runtimeGlobals.__aFF;
        expect(registered).toBeDefined();
        const effectResponse = yield* Effect.tryPromise(() =>
          registered!(new Request("http://127.0.0.1/")),
        );
        const effectBody = yield* Effect.tryPromise(() => effectResponse.text());
        expect(effectResponse.status).toBe(500);
        expect(effectBody).toBe("Internal Server Error");
        expect(effectBody).not.toContain(secret);

        yield* rc.serve(Effect.die(new Error(`handler-boom:${secret}`)));
        const handlerFailure = yield* Effect.tryPromise(() =>
          runtimeGlobals.__aFF!(new Request("http://127.0.0.1/")),
        );
        const handlerBody = yield* Effect.tryPromise(() => handlerFailure.text());
        expect(handlerFailure.status).toBe(500);
        expect(handlerBody).not.toContain(secret);
        expect(handlerBody).not.toContain("handler-boom");

        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const spawner = yield* ChildProcessSpawner;
        const virtualEntryPlugin = yield* Bundle.virtualEntryPlugin;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "alchemy-railway-fn-500-" });
        const entry = path.join(root, "handler.ts");
        yield* fs.writeFileString(
          entry,
          `export default async function handler() {\n  throw new Error(${JSON.stringify(`async-boom:${secret}`)});\n}\n`,
        );

        const hosted = createRailwayFunctionSupport({
          stackName: "railway-unit",
          stage: "unit",
          virtualEntryPlugin,
        });
        const bundled = yield* hosted.bundleToSource({
          main: entry,
          isExternal: true,
        });
        const wrapperPath = path.join(root, "wrapper.mjs");
        yield* fs.writeFileString(wrapperPath, bundled.source);

        const port = yield* Effect.tryPromise(
          () =>
            new Promise<number>((resolve, reject) => {
              const server = net.createServer();
              server.unref();
              server.on("error", reject);
              server.listen(0, "127.0.0.1", () => {
                const address = server.address();
                if (address === null || typeof address === "string") {
                  server.close(() => reject(new Error("failed to allocate loopback port")));
                  return;
                }
                const assigned = address.port;
                server.close((err) => (err ? reject(err) : resolve(assigned)));
              });
            }),
        );

        yield* spawner.spawn(
          ChildProcess.make("bun", [wrapperPath], {
            env: { PORT: String(port) },
            extendEnv: true,
            stdout: "ignore",
            stderr: "ignore",
          }),
        );

        const asyncResponse = yield* Effect.tryPromise(() =>
          fetch(`http://127.0.0.1:${port}/`, { headers: { connection: "close" } }),
        ).pipe(
          Effect.retry({
            schedule: Schedule.spaced("50 millis"),
            times: 60,
          }),
        );
        const asyncBody = yield* Effect.tryPromise(() => asyncResponse.text());
        expect(asyncResponse.status).toBe(500);
        expect(asyncBody).toBe("Internal Server Error");
        expect(asyncBody).not.toContain(secret);
        expect(asyncBody).not.toContain("async-boom");
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
    { exclusive: true },
  );
});

describe("Railway database HA staged patch splitting", { tags: unitTags }, () => {
  it("claims Mongo HA staged entries when the root sits in a user group alongside a new Mongo HA group", () => {
    const existingGroupIds = new Set(["grp-backend"]);
    const existingServiceIds = new Set(["svc-mongo-root"]);
    const volumesBefore = new Set(["vol-mongo-root"]);
    const patch = {
      services: {
        "svc-mongo-root": {
          clusterRole: "root" as const,
          groupId: "grp-backend",
          volumeMounts: { "vol-mongo-root": { mountPath: "/data/db" } },
        },
        "svc-mongo-replica": {
          isCreated: true,
          parentServiceId: "svc-mongo-root",
          groupId: "grp-backend",
          volumeMounts: { "vol-mongo-replica": { mountPath: "/data/db" } },
        },
        "svc-mongo-haproxy": {
          isCreated: true,
          clusterRole: "edge" as const,
          groupId: "grp-mongo-ha",
        },
      },
      volumes: {
        "vol-mongo-replica": { isCreated: true },
      },
      groups: {
        "grp-backend": { name: "Backend" },
        "grp-mongo-ha": { name: "Mongo HA", isCreated: true },
      },
    };
    const stagedNewServiceIds = Object.keys(patch.services).filter(
      (id) => !existingServiceIds.has(id),
    );
    const stagedNewVolumeIds = Object.keys(patch.volumes).filter((id) => !volumesBefore.has(id));
    const stagedGroupIds = Object.keys(patch.groups).filter((id) => !existingGroupIds.has(id));
    const parts = splitStagedChanges(patch, "svc-mongo-root", {
      groupName: "MongoCluster",
      extraServiceIds: stagedNewServiceIds,
      extraVolumeIds: stagedNewVolumeIds,
      extraGroupIds: stagedGroupIds,
      ownsGroup: (groupId) => !existingGroupIds.has(groupId),
    });

    expect(hasStagedPatchContent(parts.rest)).toBe(false);
    expect(parts.serviceIds.sort()).toEqual([
      "svc-mongo-haproxy",
      "svc-mongo-replica",
      "svc-mongo-root",
    ]);
    expect(parts.volumeIds).toEqual(["vol-mongo-replica"]);
    expect(parts.groupIds.filter((id) => !existingGroupIds.has(id))).toEqual(["grp-mongo-ha"]);
    expect(parts.createdGroupIds).toEqual(["grp-mongo-ha"]);
  });

  it("never includes pre-existing user groups or deleted groups in createdGroupIds", () => {
    const patch = {
      services: {
        "svc-db-root": {
          clusterRole: "root" as const,
          groupId: "grp-backend",
          volumeMounts: { "vol-db-root": { mountPath: "/data/db" } },
        },
        "svc-db-replica": {
          isCreated: true,
          parentServiceId: "svc-db-root",
          groupId: "grp-ha-created",
          volumeMounts: { "vol-db-replica": { mountPath: "/data/db" } },
        },
      },
      volumes: {
        "vol-db-replica": { isCreated: true },
      },
      groups: {
        "grp-backend": { name: "Backend" },
        "grp-ha-created": { name: "Database HA", isCreated: true },
        "grp-ha-named": { name: "DbCluster" },
        "grp-ha-deleted": { name: "DbCluster", isCreated: true, isDeleted: true },
      },
    };
    const parts = splitStagedChanges(patch, "svc-db-root", {
      groupName: "DbCluster",
    });

    expect(hasStagedPatchContent(parts.rest)).toBe(false);
    expect(parts.groupIds.sort()).toEqual([
      "grp-backend",
      "grp-ha-created",
      "grp-ha-deleted",
      "grp-ha-named",
    ]);
    expect(parts.createdGroupIds.sort()).toEqual(["grp-ha-created", "grp-ha-named"]);
  });

  it("claims Postgres and Redis HA staged groups and proxy/etcd services without parentServiceId", () => {
    const existingGroupIds = new Set<string>();
    const existingServiceIds = new Set(["svc-pg-root"]);
    const volumesBefore = new Set(["vol-pg-root"]);
    const patch = {
      services: {
        "svc-pg-root": { clusterRole: "root" as const, groupId: "grp-pg-ha" },
        "svc-pg-replica": {
          isCreated: true,
          parentServiceId: "svc-pg-root",
          groupId: "grp-pg-ha",
          volumeMounts: { "vol-pg-replica": { mountPath: "/var/lib/postgresql/data" } },
        },
        "svc-pg-haproxy": { isCreated: true, clusterRole: "edge" as const, groupId: "grp-pg-ha" },
        "svc-pg-etcd": { isCreated: true, clusterRole: "internal" as const, groupId: "grp-pg-ha" },
      },
      volumes: {
        "vol-pg-replica": { isCreated: true },
        "vol-pg-etcd": { isCreated: true },
      },
      groups: {
        "grp-pg-ha": { name: "PostgreSQL HA", isCreated: true },
      },
    };
    const parts = splitStagedChanges(patch, "svc-pg-root", {
      groupName: "PgCluster",
      extraServiceIds: Object.keys(patch.services).filter((id) => !existingServiceIds.has(id)),
      extraVolumeIds: Object.keys(patch.volumes).filter((id) => !volumesBefore.has(id)),
      extraGroupIds: Object.keys(patch.groups).filter((id) => !existingGroupIds.has(id)),
      ownsGroup: (groupId) => !existingGroupIds.has(groupId),
    });

    expect(hasStagedPatchContent(parts.rest)).toBe(false);
    expect(parts.serviceIds.sort()).toEqual([
      "svc-pg-etcd",
      "svc-pg-haproxy",
      "svc-pg-replica",
      "svc-pg-root",
    ]);
    expect(parts.volumeIds.sort()).toEqual(["vol-pg-etcd", "vol-pg-replica"]);
    expect(parts.groupIds).toEqual(["grp-pg-ha"]);
  });

  it("leaves a pre-existing foreign service modification in rest", () => {
    const existingGroupIds = new Set(["grp-backend"]);
    const existingServiceIds = new Set(["svc-redis-root", "svc-foreign-api"]);
    const patch = {
      services: {
        "svc-redis-root": { clusterRole: "root" as const, groupId: "grp-redis-ha" },
        "svc-redis-haproxy": {
          isCreated: true,
          clusterRole: "edge" as const,
          groupId: "grp-redis-ha",
        },
        "svc-foreign-api": {
          groupId: "grp-backend",
          variables: { LOG_LEVEL: { value: "debug" } },
        },
      },
      groups: {
        "grp-redis-ha": { name: "Redis HA", isCreated: true },
      },
    };
    const parts = splitStagedChanges(patch, "svc-redis-root", {
      groupName: "RedisCluster",
      extraServiceIds: Object.keys(patch.services).filter((id) => !existingServiceIds.has(id)),
      extraVolumeIds: [],
      extraGroupIds: Object.keys(patch.groups).filter((id) => !existingGroupIds.has(id)),
      ownsGroup: (groupId) => !existingGroupIds.has(groupId),
    });

    expect(hasStagedPatchContent(parts.rest)).toBe(true);
    expect(Object.keys(parts.rest.services ?? {})).toEqual(["svc-foreign-api"]);
  });

  it("leaves foreign newly created service, volume, and group in rest when resuming HA", () => {
    const patch = {
      services: {
        "svc-pg-root": { clusterRole: "root" as const, groupId: "grp-pg-ha" },
        "svc-pg-replica": {
          isCreated: true,
          parentServiceId: "svc-pg-root",
          groupId: "grp-pg-ha",
          volumeMounts: { "vol-pg-replica": { mountPath: "/var/lib/postgresql/data" } },
        },
        "svc-pg-haproxy": { isCreated: true, clusterRole: "edge" as const, groupId: "grp-pg-ha" },
        "svc-foreign-new": {
          isCreated: true,
          groupId: "grp-foreign-new",
          volumeMounts: { "vol-foreign-new": { mountPath: "/data" } },
        },
      },
      volumes: {
        "vol-pg-replica": { isCreated: true },
        "vol-foreign-new": { isCreated: true },
      },
      groups: {
        "grp-pg-ha": { name: "PostgreSQL HA", isCreated: true },
        "grp-foreign-new": { name: "Foreign App", isCreated: true },
      },
    };
    const parts = splitResumedHighAvailabilityChanges(patch, {
      engine: "Postgres",
      serviceId: "svc-pg-root",
      groupName: "PgCluster",
      configGroupIds: new Set<string>(),
    });

    expect(hasStagedPatchContent(parts.rest)).toBe(true);
    expect(parts.serviceIds.sort()).toEqual(["svc-pg-haproxy", "svc-pg-replica", "svc-pg-root"]);
    expect(parts.volumeIds).toEqual(["vol-pg-replica"]);
    expect(parts.groupIds).toEqual(["grp-pg-ha"]);
    expect(Object.keys(parts.rest.services ?? {})).toEqual(["svc-foreign-new"]);
    expect(Object.keys(parts.rest.volumes ?? {})).toEqual(["vol-foreign-new"]);
    expect(Object.keys(parts.rest.groups ?? {})).toEqual(["grp-foreign-new"]);
  });

  it("claims Mongo HA template group on resume while leaving foreign creates in root's existing group in rest", () => {
    const patch = {
      services: {
        "svc-mongo-root": { clusterRole: "root" as const, groupId: "grp-backend" },
        "svc-mongo-replica": {
          isCreated: true,
          parentServiceId: "svc-mongo-root",
          groupId: "grp-backend",
          volumeMounts: { "vol-mongo-replica": { mountPath: "/data/db" } },
        },
        "svc-mongo-haproxy": {
          isCreated: true,
          clusterRole: "edge" as const,
          groupId: "grp-mongo-ha",
        },
        "svc-foreign-worker": {
          isCreated: true,
          groupId: "grp-backend",
        },
      },
      volumes: {
        "vol-mongo-replica": { isCreated: true },
      },
      groups: {
        "grp-backend": { name: "Backend" },
        "grp-mongo-ha": { name: "Mongo HA", isCreated: true },
      },
    };
    const parts = splitResumedHighAvailabilityChanges(patch, {
      engine: "Mongo",
      serviceId: "svc-mongo-root",
      groupName: "MongoCluster",
      configGroupIds: new Set(["grp-backend"]),
    });

    expect(hasStagedPatchContent(parts.rest)).toBe(true);
    expect(parts.serviceIds.sort()).toEqual([
      "svc-mongo-haproxy",
      "svc-mongo-replica",
      "svc-mongo-root",
    ]);
    expect(parts.groupIds.sort()).toEqual(["grp-backend", "grp-mongo-ha"]);
    expect(Object.keys(parts.rest.services ?? {})).toEqual(["svc-foreign-worker"]);

    const { "svc-foreign-worker": _, ...cleanServices } = patch.services;
    const cleanParts = splitResumedHighAvailabilityChanges(
      { ...patch, services: cleanServices },
      {
        engine: "Mongo",
        serviceId: "svc-mongo-root",
        groupName: "MongoCluster",
        configGroupIds: new Set(["grp-backend"]),
      },
    );
    expect(hasStagedPatchContent(cleanParts.rest)).toBe(false);
  });
});

describe("Railway HA revert transient primary-election retry matcher", { tags: unitTags }, () => {
  it("matches Railway's primary-election refusal across all four database workflow errors", () => {
    const wireError =
      "Railway couldn't confirm which node is the primary of \"railway-xidfcge2qtqudkopl5xs6qbg\", so HA wasn't removed. Removing HA keeps this service and deletes the others, which could delete the current primary. Try again once all nodes are running.";
    for (const tag of [
      "Railway.PostgresWorkflowFailed",
      "Railway.MySQLWorkflowFailed",
      "Railway.RedisWorkflowFailed",
      "Railway.MongoWorkflowFailed",
    ] as const) {
      expect(isTransientRevertPrimaryElectionError({ _tag: tag, error: wireError })).toBe(true);
      expect(
        isTransientRevertPrimaryElectionError({
          _tag: tag,
          error: "Railway couldn’t confirm which node is the primary of cluster-1",
        }),
      ).toBe(true);
      expect(
        isTransientRevertPrimaryElectionError({
          _tag: tag,
          error: "Try again once all nodes are running.",
        }),
      ).toBe(true);
    }
  });

  it("rejects non-transient workflow failures and unrelated error types", () => {
    expect(
      isTransientRevertPrimaryElectionError({
        _tag: "Railway.RedisWorkflowFailed",
        error: 'Invalid service name: "bad-name"',
      }),
    ).toBe(false);
    expect(
      isTransientRevertPrimaryElectionError({
        _tag: "Railway.PostgresWorkflowFailed",
        error: "still Running after six minutes",
      }),
    ).toBe(false);
    expect(
      isTransientRevertPrimaryElectionError({
        _tag: "Railway.RedisStagedChangesPending",
        message: "Try again once all nodes are running.",
      }),
    ).toBe(false);
    expect(
      isTransientRevertPrimaryElectionError(new Error("Try again once all nodes are running.")),
    ).toBe(false);
    expect(isTransientRevertPrimaryElectionError(null)).toBe(false);
  });
});

describe("Railway observeCluster", { tags: unitTags }, () => {
  it("ignores replicas and proxies parented to another root in the same user group", () => {
    const services = {
      "root-a": { groupId: "grp-shared" },
      "root-b": { groupId: "grp-shared" },
      "replica-b": {
        parentServiceId: "root-b",
        groupId: "grp-shared",
        clusterRole: "replica" as const,
        volumeMounts: { "vol-b": { mountPath: "/data" } },
      },
      "proxy-b": {
        parentServiceId: "root-b",
        groupId: "grp-shared",
        clusterRole: "edge" as const,
      },
    };
    expect(observeCluster(services, "root-a")).toBeUndefined();
    expect(observeCluster(services, "root-b")).toEqual({
      groupId: "grp-shared",
      proxyServiceId: "proxy-b",
      proxies: 1,
      proxyRegions: {},
      replicaServiceIds: ["replica-b"],
      memberVolumeIds: ["vol-b"],
    });
  });

  it("includes unparented cluster members in the root's group without picking up foreign-parented ones", () => {
    const services = {
      "root-a": { groupId: "grp-a" },
      "replica-a-unparented": {
        groupId: "grp-a",
        clusterRole: "replica" as const,
        volumeMounts: { "vol-a": { mountPath: "/data" } },
      },
      "proxy-a-unparented": {
        groupId: "grp-a",
        clusterRole: "edge" as const,
      },
      "replica-other": {
        parentServiceId: "root-b",
        groupId: "grp-a",
        clusterRole: "replica" as const,
        volumeMounts: { "vol-other": { mountPath: "/data" } },
      },
    };
    expect(observeCluster(services, "root-a")).toEqual({
      groupId: "grp-a",
      proxyServiceId: "proxy-a-unparented",
      proxies: 1,
      proxyRegions: {},
      replicaServiceIds: ["replica-a-unparented"],
      memberVolumeIds: ["vol-a"],
    });
  });
});

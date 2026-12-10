import * as Railway from "@alchemy.run/railway";
import { RAILWAY_AUTH_PROVIDER_NAME, RailwayAuth } from "@alchemy.run/railway/AuthProvider";
import type {
  RailwayAuthConfig,
  RailwayResolvedCredentials,
} from "@alchemy.run/railway/AuthProvider";
import { createRailwayHostedSupport } from "@alchemy.run/railway/hosted";
import {
  matchesAlchemyEnvironmentName,
  matchesAlchemyPhysicalName,
} from "@alchemy.run/railway/Metadata";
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
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Redacted from "effect/Redacted";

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
});

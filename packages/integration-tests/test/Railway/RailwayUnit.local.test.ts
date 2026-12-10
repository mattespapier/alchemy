import { RAILWAY_AUTH_PROVIDER_NAME, RailwayAuth } from "@alchemy.run/railway/AuthProvider";
import type {
  RailwayAuthConfig,
  RailwayResolvedCredentials,
} from "@alchemy.run/railway/AuthProvider";
import {
  matchesAlchemyEnvironmentName,
  matchesAlchemyPhysicalName,
} from "@alchemy.run/railway/Metadata";
import { queuedUploadOf, uploadMessage } from "@alchemy.run/railway/Up";
import { describe, expect, it } from "@alchemy.run/test";
import { ConfigError } from "@distilled.cloud/core/errors";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { AuthProviders, getAuthProvider } from "alchemy/Auth/AuthProvider";
import * as Interaction from "alchemy/Interaction";
import * as ConfigProvider from "effect/ConfigProvider";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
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

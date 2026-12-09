import {
  ServiceRegistryCredentialsInvalid,
  hasStoredRegistryCredentials,
  maskedRegistryCredentials,
  registryCredentialsDigest,
  registryCredentialsToSend,
  validateRegistryCredentials,
} from "@alchemy.run/railway/ServiceRegistryCredentials";
import { describe, expect, it } from "@alchemy.run/test";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";

const serviceId = "svc-1";
const credentials = { username: "deploy-bot", password: Redacted.make("ghp_example") };

describe(
  "Railway service registry credentials",
  { tags: ["unit", "provider:railway", "provider:railway:service", "local"] },
  () => {
    it.effect(
      "sends credentials that were never written and records a Redacted salted digest",
      () =>
        Effect.gen(function* () {
          const plan = yield* registryCredentialsToSend(serviceId, credentials, undefined);
          expect(plan.send).toEqual({
            username: "deploy-bot",
            password: "ghp_example",
          });
          expect(Redacted.isRedacted(plan.digest)).toBe(true);
          expect(Redacted.value(plan.digest!)).toMatch(/^[0-9a-f]{64}$/);
        }),
    );

    it.effect("salts the fingerprint by serviceId", () =>
      Effect.gen(function* () {
        const first = yield* registryCredentialsDigest("svc-1", credentials);
        const second = yield* registryCredentialsDigest("svc-2", credentials);
        expect(Redacted.value(first)).not.toEqual(Redacted.value(second));
      }),
    );

    it.effect("skips credentials whose salted fingerprint was already recorded", () =>
      Effect.gen(function* () {
        const recorded = yield* registryCredentialsDigest(serviceId, credentials);
        const plan = yield* registryCredentialsToSend(serviceId, credentials, recorded);
        expect(plan.send).toBeUndefined();
        expect(Redacted.value(plan.digest!)).toEqual(Redacted.value(recorded));
      }),
    );

    it.effect("sends a rotated password or a changed username", () =>
      Effect.gen(function* () {
        const recorded = yield* registryCredentialsDigest(serviceId, credentials);
        const rotated = yield* registryCredentialsToSend(
          serviceId,
          { ...credentials, password: Redacted.make("ghp_rotated") },
          recorded,
        );
        expect(rotated.send).toEqual({ username: "deploy-bot", password: "ghp_rotated" });
        expect(Redacted.value(rotated.digest!)).not.toEqual(Redacted.value(recorded));

        const renamed = yield* registryCredentialsToSend(
          serviceId,
          { ...credentials, username: "other" },
          recorded,
        );
        expect(renamed.send).toEqual({ username: "other", password: "ghp_example" });
      }),
    );

    it.effect("keeps recorded fingerprint when omitted and clears when null", () =>
      Effect.gen(function* () {
        const recorded = yield* registryCredentialsDigest(serviceId, credentials);
        const omitted = yield* registryCredentialsToSend(serviceId, undefined, recorded);
        expect(omitted.send).toBeUndefined();
        expect(Redacted.value(omitted.digest!)).toEqual(Redacted.value(recorded));

        const cleared = yield* registryCredentialsToSend(serviceId, null, recorded);
        expect(cleared.send).toBeUndefined();
        expect(cleared.digest).toBeUndefined();
      }),
    );

    it.effect("reads masked deploy.registryCredentials from environment.config", () =>
      Effect.gen(function* () {
        const present = {
          services: {
            api: {
              deploy: { registryCredentials: { username: "*****", password: "*****" } },
            },
          },
        };
        expect(yield* hasStoredRegistryCredentials(present, "api")).toBe(true);
        expect(yield* maskedRegistryCredentials(present, "api")).toEqual({
          username: "*****",
          password: "*****",
        });

        const cleared = { services: { api: { deploy: { registryCredentials: null } } } };
        expect(yield* hasStoredRegistryCredentials(cleared, "api")).toBe(false);
        expect(yield* maskedRegistryCredentials(cleared, "api")).toBeUndefined();

        expect(yield* hasStoredRegistryCredentials(null, "api")).toBe(false);
        expect(yield* maskedRegistryCredentials(null, "api")).toBeUndefined();
        expect(yield* hasStoredRegistryCredentials(undefined, "api")).toBe(false);
        expect(yield* maskedRegistryCredentials(undefined, "api")).toBeUndefined();
      }),
    );

    it.effect("ignores malformed sibling services in the same environment", () =>
      Effect.gen(function* () {
        const config = {
          services: {
            api: {
              deploy: { registryCredentials: { username: "*****", password: "*****" } },
            },
            other: { deploy: { registryCredentials: "invalid" } },
          },
        };
        expect(yield* hasStoredRegistryCredentials(config, "api")).toBe(true);
        expect(yield* maskedRegistryCredentials(config, "api")).toEqual({
          username: "*****",
          password: "*****",
        });
      }),
    );

    it.effect("rejects empty username or empty Redacted password", () =>
      Effect.gen(function* () {
        for (const invalid of [
          { username: "   ", password: Redacted.make("ghp_example") },
          { username: "deploy-bot", password: Redacted.make("") },
        ]) {
          const error = yield* validateRegistryCredentials(invalid).pipe(Effect.flip);
          expect(error).toBeInstanceOf(ServiceRegistryCredentialsInvalid);
        }
      }),
    );
  },
);

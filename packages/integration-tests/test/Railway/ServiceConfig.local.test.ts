import { managedTracingEnv } from "@alchemy.run/railway/internal/serviceInstance";
import {
  ServiceRegistryCredentialsInvalid,
  hasStoredRegistryCredentials,
  registryCredentialsDigest,
  registryCredentialsToSend,
  validateRegistryCredentials,
} from "@alchemy.run/railway/internal/serviceRegistryCredentials";
import {
  ServiceWebsiteInvalid,
  isStaticWebsiteMeta,
  serviceWebsite,
  validateServiceWebsite,
  websitePatch,
} from "@alchemy.run/railway/internal/serviceWebsite";
import {
  ServiceLimitsInvalid,
  limitsPatch,
  serviceLimits,
  validateServiceLimits,
} from "@alchemy.run/railway/ServiceLimits";
import { describe, expect, it } from "@alchemy.run/test";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";

const tags = ["unit", "provider:railway", "local"];

describe("Railway service resource limits", { tags }, () => {
  it.effect("reads deploy.limitOverride.containers into { cpu, memoryBytes }", () =>
    Effect.gen(function* () {
      const both = {
        services: {
          api: {
            deploy: {
              limitOverride: { containers: { cpu: 1, memoryBytes: 4_000_000_000 } },
            },
          },
        },
      };
      expect(yield* serviceLimits(both, "api")).toEqual({ cpu: 1, memoryBytes: 4_000_000_000 });
      const withMalformedSibling = {
        services: {
          ...both.services,
          other: { deploy: { limitOverride: { containers: { cpu: "not-a-number" } } } },
        },
      };
      expect(yield* serviceLimits(withMalformedSibling, "api")).toEqual({
        cpu: 1,
        memoryBytes: 4_000_000_000,
      });
      expect(
        yield* serviceLimits(
          {
            services: {
              api: {
                deploy: {
                  limitOverride: { containers: { cpu: 0, memoryBytes: 2_500_000_000 } },
                },
              },
            },
          },
          "api",
        ),
      ).toEqual({ memoryBytes: 2_500_000_000 });
      expect(
        yield* serviceLimits(
          {
            services: {
              api: {
                deploy: {
                  limitOverride: { containers: { cpu: 0.5, memoryBytes: 0 } },
                },
              },
            },
          },
          "api",
        ),
      ).toEqual({ cpu: 0.5 });
    }),
  );

  it.effect("reports undefined when the override is absent, cleared, or non-positive", () =>
    Effect.gen(function* () {
      for (const config of [
        null,
        {},
        { services: { api: { deploy: {} } } },
        { services: { api: { deploy: { limitOverride: null } } } },
        {
          services: {
            api: { deploy: { limitOverride: { containers: { cpu: null, memoryBytes: null } } } },
          },
        },
        {
          services: {
            api: { deploy: { limitOverride: { containers: { cpu: 0, memoryBytes: 0 } } } },
          },
        },
        {
          services: {
            api: { deploy: { limitOverride: { containers: { cpu: -1, memoryBytes: 0.4 } } } },
          },
        },
      ]) {
        expect(yield* serviceLimits(config, "api")).toBeUndefined();
      }
    }),
  );

  it("patches changed cpu and memoryBytes fields and keeps omitted fields", () => {
    expect(
      limitsPatch({ cpu: 2, memoryBytes: 4_000_000_000 }, { cpu: 1, memoryBytes: 4_000_000_000 }),
    ).toEqual({
      containers: { cpu: 2 },
    });
    expect(limitsPatch({ memoryBytes: 500_000_000 }, undefined)).toEqual({
      containers: { memoryBytes: 500_000_000 },
    });
    expect(limitsPatch({ memoryBytes: 1_100_000_000 }, undefined)).toEqual({
      containers: { memoryBytes: 1_100_000_000 },
    });
    expect(limitsPatch({ cpu: 1 }, { cpu: 1, memoryBytes: 4_000_000_000 })).toBeUndefined();
  });

  it("clears limits by sending null containers or explicit null container fields", () => {
    expect(limitsPatch(null, { cpu: 1, memoryBytes: 2_000_000_000 })).toEqual({
      containers: null,
    });
    expect(limitsPatch({ cpu: null }, { cpu: 1, memoryBytes: 2_000_000_000 })).toEqual({
      containers: { cpu: null },
    });
    expect(limitsPatch({ memoryBytes: null }, { cpu: 1 })).toBeUndefined();
    expect(limitsPatch(null, { cpu: 1 })).toEqual({
      containers: null,
    });
    expect(limitsPatch(null, { cpu: 0, memoryBytes: 0 })).toBeUndefined();
    expect(limitsPatch(null, undefined)).toBeUndefined();
  });

  it.effect("rejects non-positive, fractional, or non-finite cpu or memoryBytes", () =>
    Effect.gen(function* () {
      expect(yield* validateServiceLimits({ cpu: 0.5, memoryBytes: 500_000_000 })).toEqual({
        cpu: 0.5,
        memoryBytes: 500_000_000,
      });
      expect(yield* validateServiceLimits(null)).toBeNull();
      expect(yield* validateServiceLimits(undefined)).toBeUndefined();
      for (const invalid of [
        { cpu: 0 },
        { cpu: -1 },
        { cpu: Number.NaN },
        { memoryBytes: 0 },
        { memoryBytes: 0.5 },
        { memoryBytes: -2 },
        { memoryBytes: Number.NaN },
        { memoryBytes: Number.POSITIVE_INFINITY },
      ]) {
        const error = yield* validateServiceLimits(invalid).pipe(Effect.flip);
        expect(error).toBeInstanceOf(ServiceLimitsInvalid);
      }
    }),
  );
});

describe("Railway service registry credentials", { tags }, () => {
  const serviceId = "svc-1";
  const credentials = { username: "deploy-bot", password: Redacted.make("ghp_example") };

  it.effect("sends credentials that were never written and records a Redacted salted digest", () =>
    Effect.gen(function* () {
      const plan = yield* registryCredentialsToSend(serviceId, credentials, undefined);
      expect(plan.send?.username).toBe("deploy-bot");
      expect(Redacted.isRedacted(plan.send?.password)).toBe(true);
      expect(Redacted.value(plan.send!.password)).toBe("ghp_example");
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
      expect(rotated.send?.username).toBe("deploy-bot");
      expect(Redacted.isRedacted(rotated.send?.password)).toBe(true);
      expect(Redacted.value(rotated.send!.password)).toBe("ghp_rotated");
      expect(Redacted.value(rotated.digest!)).not.toEqual(Redacted.value(recorded));

      const renamed = yield* registryCredentialsToSend(
        serviceId,
        { ...credentials, username: "other" },
        recorded,
      );
      expect(renamed.send?.username).toBe("other");
      expect(Redacted.isRedacted(renamed.send?.password)).toBe(true);
      expect(Redacted.value(renamed.send!.password)).toBe("ghp_example");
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

  it.effect("detects stored deploy.registryCredentials in environment.config", () =>
    Effect.gen(function* () {
      const present = {
        services: {
          api: {
            deploy: { registryCredentials: { username: "*****", password: "*****" } },
          },
        },
      };
      expect(yield* hasStoredRegistryCredentials(present, "api")).toBe(true);

      const cleared = { services: { api: { deploy: { registryCredentials: null } } } };
      expect(yield* hasStoredRegistryCredentials(cleared, "api")).toBe(false);

      const withBrokenSibling = {
        services: {
          api: { deploy: { registryCredentials: { username: "*****", password: "*****" } } },
          sibling: { deploy: { registryCredentials: "malformed" } },
        },
      };
      expect(yield* hasStoredRegistryCredentials(withBrokenSibling, "api")).toBe(true);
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
});

describe("Railway service OpenTelemetry tracing env", { tags }, () => {
  it("never injects or clears OTEL exporter vars when tracing is unset in both old and new props", () => {
    expect(managedTracingEnv({ next: undefined, previous: undefined, observed: true })).toEqual({
      desired: {},
      previous: {},
    });
    expect(managedTracingEnv({ next: undefined, previous: undefined, observed: false })).toEqual({
      desired: {},
      previous: {},
    });
    expect(managedTracingEnv({ next: undefined, previous: false, observed: true })).toEqual({
      desired: {},
      previous: {},
    });
  });

  it("sets OTEL exporter vars when tracing is enabled and removes them when disabled", () => {
    expect(managedTracingEnv({ next: true, previous: undefined, observed: false })).toEqual({
      desired: { OTEL_METRICS_EXPORTER: "none", OTEL_LOGS_EXPORTER: "none" },
      previous: {},
    });
    expect(managedTracingEnv({ next: undefined, previous: true, observed: true })).toEqual({
      desired: { OTEL_METRICS_EXPORTER: "none", OTEL_LOGS_EXPORTER: "none" },
      previous: { OTEL_METRICS_EXPORTER: "none", OTEL_LOGS_EXPORTER: "none" },
    });
    expect(managedTracingEnv({ next: false, previous: true, observed: true })).toEqual({
      desired: {},
      previous: { OTEL_METRICS_EXPORTER: "none", OTEL_LOGS_EXPORTER: "none" },
    });
  });
});

describe("Railway service website configuration", { tags }, () => {
  it.effect("reads services[id].website and ignores malformed sibling services", () =>
    Effect.gen(function* () {
      const config = {
        services: {
          spa: { website: { static: "dist", fallback: "index.html" } },
          rel: { website: { static: "./dist" } },
          server: { website: { static: false } },
          other: { website: { static: true } },
        },
      };
      expect(yield* serviceWebsite(config, "spa")).toEqual({
        static: "dist",
        fallback: "index.html",
      });
      expect(yield* serviceWebsite(config, "rel")).toEqual({ static: "./dist" });
      expect(yield* serviceWebsite(config, "server")).toEqual({ static: false });
      expect(yield* serviceWebsite(config, "missing")).toBeUndefined();
    }),
  );

  it.effect("reports undefined when website is absent or cleared", () =>
    Effect.gen(function* () {
      for (const config of [
        null,
        undefined,
        {},
        { services: null },
        { services: { site: null } },
        { services: { site: {} } },
        { services: { site: { website: null } } },
        { services: { site: { website: {} } } },
        { services: { site: { website: { static: null, fallback: null } } } },
      ]) {
        expect(yield* serviceWebsite(config, "site")).toBeUndefined();
      }
    }),
  );

  it.effect("fails with SchemaError on an unexpected website shape", () =>
    Effect.gen(function* () {
      for (const config of [
        { services: { site: { website: { static: true } } } },
        { services: { site: { website: { static: 42 } } } },
        { services: { site: { website: { fallback: 42 } } } },
      ]) {
        const error = yield* serviceWebsite(config, "site").pipe(Effect.flip);
        expect(error._tag).toEqual("SchemaError");
      }
    }),
  );

  it("patches changed fields, leaves omitted fields alone, and clears on null", () => {
    expect(websitePatch({ static: "dist", fallback: "index.html" }, undefined)).toEqual({
      website: { static: "dist", fallback: "index.html" },
    });
    expect(
      websitePatch(
        { static: "dist", fallback: "index.html" },
        { static: "dist", fallback: "index.html" },
      ),
    ).toBeUndefined();
    expect(
      websitePatch({ static: "dist", fallback: null }, { static: "dist", fallback: "index.html" }),
    ).toEqual({
      website: { fallback: null },
    });
    expect(
      websitePatch({ static: "dist" }, { static: "dist", fallback: "index.html" }),
    ).toBeUndefined();
    expect(websitePatch({ fallback: null }, { static: "dist" })).toBeUndefined();
    expect(websitePatch({ static: false }, { static: "dist" })).toEqual({
      website: { static: false },
    });
    expect(websitePatch({ static: false }, { static: false })).toBeUndefined();
    expect(websitePatch({ static: null }, { static: false })).toEqual({
      website: { static: null },
    });
    expect(websitePatch({}, { static: "dist" })).toBeUndefined();
    expect(websitePatch({}, undefined)).toBeUndefined();
    expect(websitePatch(null, { static: "dist" })).toEqual({ website: null });
    expect(websitePatch(null, undefined)).toBeUndefined();
  });

  it.effect("accepts valid website paths and rejects invalid static or fallback paths", () =>
    Effect.gen(function* () {
      const validConfigs: ReadonlyArray<Parameters<typeof validateServiceWebsite>[0]> = [
        undefined,
        null,
        {},
        { static: "dist", fallback: "index.html" },
        { static: "./dist" },
        { static: "build/client", fallback: "app/index.html" },
        { static: false },
        { static: null, fallback: null },
      ];
      for (const valid of validConfigs) {
        expect(yield* validateServiceWebsite(valid)).toEqual(valid);
      }
      for (const invalid of [
        { static: "" },
        { static: "   " },
        { static: "." },
        { static: "./" },
        { static: "./." },
        { static: "dist/.." },
        { static: "/dist" },
        { static: "\\dist" },
        { static: ".." },
        { static: "../dist" },
        { static: "dist", fallback: "" },
        { static: "dist", fallback: "   " },
        { static: "dist", fallback: "/index.html" },
        { static: "dist", fallback: "." },
        { static: "dist", fallback: "../index.html" },
      ]) {
        const error = yield* validateServiceWebsite(invalid).pipe(Effect.flip);
        expect(error).toBeInstanceOf(ServiceWebsiteInvalid);
      }
      expect(yield* validateServiceWebsite(undefined, { imageSource: true })).toBeUndefined();
      expect(yield* validateServiceWebsite(null, { imageSource: true })).toBeNull();
      for (const withImage of [{}, { static: "dist" }, { static: false }] as ReadonlyArray<
        Parameters<typeof validateServiceWebsite>[0]
      >) {
        const error = yield* validateServiceWebsite(withImage, { imageSource: true }).pipe(
          Effect.flip,
        );
        expect(error).toBeInstanceOf(ServiceWebsiteInvalid);
      }
    }),
  );

  it("identifies static website deployment metadata", () => {
    expect(isStaticWebsiteMeta({ website: { runtime: "static", releaseId: "abc" } })).toBe(true);
    expect(isStaticWebsiteMeta({ website: { runtime: "server" } })).toBe(false);
    expect(isStaticWebsiteMeta({ website: null })).toBe(false);
    expect(isStaticWebsiteMeta({})).toBe(false);
    expect(isStaticWebsiteMeta(null)).toBe(false);
    expect(isStaticWebsiteMeta(undefined)).toBe(false);
  });
});

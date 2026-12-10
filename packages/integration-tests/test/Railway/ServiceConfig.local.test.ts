import {
  ServiceLimitsInvalid,
  limitsPatch,
  serviceLimits,
  validateServiceLimits,
} from "@alchemy.run/railway/ServiceLimits";
import { describe, expect, it } from "@alchemy.run/test";
import * as Effect from "effect/Effect";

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

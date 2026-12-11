import {
  activeReplicaRegions,
  assertReplicaCount,
  observedRegion,
  observedReplicas,
  PlacementTarget,
  placementTarget,
  regionPlacementPatch,
  ServiceReplicasInvalid,
  serviceRegionPlacement,
} from "@alchemy.run/railway/ServiceRegion";
import { assert, describe, expect, it } from "@alchemy.run/test";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

describe(
  "Railway service region placement",
  { tags: ["unit", "provider:railway", "provider:railway:service", "local"] },
  () => {
    it("reads deploy.multiRegionConfig and ignores the legacy region field", () => {
      const placement = serviceRegionPlacement(
        {
          services: {
            api: {
              deploy: {
                region: "us-west2",
                multiRegionConfig: {
                  "asia-southeast1-eqsg3a": { numReplicas: 1 },
                  "europe-west4-drams3a": null,
                },
              },
            },
          },
        },
        "api",
      );

      expect(activeReplicaRegions(placement)).toEqual([
        { region: "asia-southeast1-eqsg3a", replicas: 1 },
      ]);
      expect(observedRegion(placement, null)).toEqual("asia-southeast1-eqsg3a");
      expect(observedReplicas(placement)).toEqual(Option.some(1));
    });

    it("treats missing, null, or malformed placement slices as empty", () => {
      expect(serviceRegionPlacement(null, "api")).toEqual({});
      expect(serviceRegionPlacement({ services: { api: null } }, "api")).toEqual({});
      expect(observedReplicas({})).toEqual(Option.none());
      expect(
        serviceRegionPlacement(
          {
            services: {
              api: {
                deploy: {
                  multiRegionConfig: {
                    "us-west2": { numReplicas: "2" },
                  },
                },
              },
            },
          },
          "api",
        ),
      ).toEqual({});
    });

    it("moves the workspace default onto the requested region", () => {
      const placement = {
        "asia-southeast1-eqsg3a": { numReplicas: 1 },
      };

      expect(regionPlacementPatch("europe-west4-drams3a", placement)).toEqual({
        "europe-west4-drams3a": { numReplicas: 1 },
        "asia-southeast1-eqsg3a": null,
      });
    });

    it("keeps an existing replica count on the target region", () => {
      expect(
        regionPlacementPatch("us-west2", {
          "us-west2": { numReplicas: 3 },
          "us-east4-eqdc4a": { numReplicas: 1 },
        }),
      ).toEqual({
        "us-west2": { numReplicas: 3 },
        "us-east4-eqdc4a": null,
      });
    });

    it("scales replicas in place and skips a no-op patch", () => {
      expect(
        regionPlacementPatch("us-west2", { "us-west2": { numReplicas: 1 } }, undefined, 3),
      ).toEqual({
        "us-west2": { numReplicas: 3 },
      });
      expect(
        regionPlacementPatch("us-west2", { "us-west2": { numReplicas: 3 } }, undefined, 3),
      ).toBeUndefined();
    });

    it("leaves a service that is already only in the requested region", () => {
      expect(
        regionPlacementPatch("us-west2", {
          "us-west2": { numReplicas: 2 },
          "europe-west4-drams3a": null,
        }),
      ).toBeUndefined();
    });

    it("uses the legacy replica count when placement is empty", () => {
      expect(regionPlacementPatch("us-west2", {}, 4)).toEqual({
        "us-west2": { numReplicas: 4 },
      });
    });

    it("chooses Region or Unknown targets", () => {
      expect(
        placementTarget({
          region: undefined,
          placement: { "us-west2": { numReplicas: 2 } },
        }),
      ).toEqual(PlacementTarget.Region({ region: "us-west2" }));
      expect(
        placementTarget({
          region: undefined,
          placement: {},
        }),
      ).toEqual(PlacementTarget.Unknown({ regions: [] }));
      expect(
        placementTarget({
          region: undefined,
          placement: {
            "us-west2": { numReplicas: 1 },
            "europe-west4-drams3a": { numReplicas: 1 },
          },
        }),
      ).toEqual(
        PlacementTarget.Unknown({
          regions: ["us-west2", "europe-west4-drams3a"],
        }),
      );
    });

    it.effect("rejects non-positive or fractional replica counts before create", () =>
      Effect.gen(function* () {
        yield* assertReplicaCount({ name: "api", replicas: 2 });
        const zero = yield* assertReplicaCount({ name: "api", replicas: 0 }).pipe(Effect.flip);
        assert(zero instanceof ServiceReplicasInvalid);
        expect(zero).toMatchObject({ resourceName: "api", replicas: 0 });
        const fractional = yield* assertReplicaCount({ name: "api", replicas: 1.5 }).pipe(
          Effect.flip,
        );
        assert(fractional instanceof ServiceReplicasInvalid);
        expect(fractional).toMatchObject({ resourceName: "api", replicas: 1.5 });
      }),
    );
  },
);

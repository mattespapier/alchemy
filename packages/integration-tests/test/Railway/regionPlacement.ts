import { activeReplicaRegions, serviceRegionPlacement } from "@alchemy.run/railway/ServiceRegion";
import { Query } from "@distilled.cloud/core/query";
import { Railway } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";

const readEnvironmentConfig = Query.fn((id: string, projectId: string) => ({
  config: Railway.environment({ id, projectId }).config,
}));

const readVolumeInstance = Query.fn((id: string) => ({
  region: Railway.volumeInstance({ id }).region,
}));

/** Regions with replicas in the service's `deploy.multiRegionConfig`. */
export const placedRegions = (service: {
  environmentId: string;
  projectId: string;
  serviceId: string;
}) =>
  readEnvironmentConfig(service.environmentId, service.projectId).pipe(
    Effect.map(({ config }) =>
      activeReplicaRegions(serviceRegionPlacement(config, service.serviceId)).map(
        (row) => row.region,
      ),
    ),
  );

/** Region Railway reports for a volume instance. */
export const volumeRegion = (volumeInstanceId: string) =>
  readVolumeInstance(volumeInstanceId).pipe(Effect.map((volume) => volume.region));

/** Replica count per region in the service's `deploy.multiRegionConfig`. */
export const placedReplicas = (service: {
  environmentId: string;
  projectId: string;
  serviceId: string;
}) =>
  readEnvironmentConfig(service.environmentId, service.projectId).pipe(
    Effect.map(({ config }) =>
      Object.fromEntries(
        activeReplicaRegions(serviceRegionPlacement(config, service.serviceId)).map((row) => [
          row.region,
          row.replicas,
        ]),
      ),
    ),
  );

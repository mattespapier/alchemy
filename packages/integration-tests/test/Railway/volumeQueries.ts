import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import { waitUntilVolumeGone } from "./waitUntilVolumeGone.ts";

export const readVolumeInstance = Query.fn((id: string) => {
  const instance = RailwayApi.volumeInstance({ id });
  return {
    id: instance.id,
    volumeId: instance.volumeId,
    mountPath: instance.mountPath,
    environmentId: instance.environmentId,
    volume: { name: instance.volume.name, projectId: instance.volume.projectId },
    serviceId: instance.serviceId,
    region: instance.region,
    state: instance.state,
    sizeMB: instance.sizeMB,
  };
});

export const deleteVolume = Query.fn((volumeId: string) => RailwayApi.volumeDelete({ volumeId }));

// Railway's volumeDelete can answer true and do nothing, so resend once if the instance stays live.
export const deleteVolumeAndWait = (volumeId: string, volumeInstanceId: string) =>
  deleteVolume(volumeId).pipe(
    Effect.andThen(waitUntilVolumeGone(volumeInstanceId)),
    Effect.flatMap((status) =>
      status === "gone"
        ? Effect.succeed("gone" as const)
        : deleteVolume(volumeId).pipe(Effect.andThen(waitUntilVolumeGone(volumeInstanceId))),
    ),
  );

const readVolumeStates = Query.fn((environmentId: string, projectId: string) =>
  RailwayApi.environment({ id: environmentId, projectId })
    .volumeInstances({ first: 50 })
    .pipe(
      Query.map((instance) => ({
        volumeId: instance.volumeId,
        state: instance.state,
        deletedAt: instance.deletedAt,
      })),
    ),
);

// Railway can answer a delete of a volume already gone with Not Authorized, so look first.
export const deleteVolumeIfExists = (volume: {
  volumeId: string;
  environmentId: string;
  projectId: string;
}) =>
  readVolumeStates(volume.environmentId, volume.projectId).pipe(
    Effect.map((rows) =>
      rows.some(
        (row) =>
          row.volumeId === volume.volumeId &&
          row.deletedAt == null &&
          row.state !== "DELETED" &&
          row.state !== "DELETING",
      ),
    ),
    Effect.flatMap((live) => (live ? deleteVolume(volume.volumeId) : Effect.void)),
  );

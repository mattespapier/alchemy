import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";

export const readTemplateId = Query.fn((code: string) => ({
  id: RailwayApi.template({ code }).id,
}));

export const readBackupKinds = Query.fn((volumeInstanceId: string) =>
  RailwayApi.volumeInstanceBackupScheduleList({ volumeInstanceId }).pipe(
    Query.map((schedule) => schedule.kind),
  ),
);

const readEnvironmentConfig = Query.fn((id: string) => ({
  config: RailwayApi.environment({ id }).config,
}));

/** The live services Railway parents to the database, the volumes they mount, and the live groups those services sit in. */
export const childrenOf = (environmentId: string, rootId: string) =>
  readEnvironmentConfig(environmentId).pipe(
    Effect.map(({ config }) => {
      const children = Object.entries(config.services ?? {}).filter(
        ([, service]) => service?.parentServiceId === rootId && service.isDeleted !== true,
      );
      const memberGroups = children.flatMap(([, service]) =>
        service?.groupId != null ? [service.groupId] : [],
      );
      return {
        ids: children.map(([id]) => id),
        roles: children.map(([, service]) => service?.clusterRole ?? undefined),
        volumeIds: children.flatMap(([, service]) => Object.keys(service?.volumeMounts ?? {})),
        groupIds: Object.entries(config.groups ?? {})
          .filter(([id, group]) => group.isDeleted !== true && memberGroups.includes(id))
          .map(([id]) => id),
      };
    }),
  );

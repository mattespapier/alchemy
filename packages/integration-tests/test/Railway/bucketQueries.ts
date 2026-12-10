import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";

export const readEnvironmentConfig = Query.fn((id: string, projectId: string) => ({
  config: RailwayApi.environment({ id, projectId }).config,
}));

export const waitUntilBucketGone = (environmentId: string, projectId: string, bucketId: string) =>
  readEnvironmentConfig(environmentId, projectId).pipe(
    Effect.map((env) => {
      const buckets =
        env.config !== null && typeof env.config === "object" && !Array.isArray(env.config)
          ? (env.config as { buckets?: Record<string, { isDeleted?: boolean | null } | null> })
              .buckets
          : undefined;
      const row = buckets?.[bucketId];
      return row == null || row.isDeleted === true ? ("gone" as const) : ("found" as const);
    }),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed("gone" as const)),
    Effect.repeat({
      schedule: Schedule.spaced("2 seconds"),
      until: (status) => status === "gone",
      times: 10,
    }),
  );

export const createBucket = Query.fn((projectId: string, name: string) => ({
  id: RailwayApi.bucketCreate({ input: { projectId, name } }).id,
}));

export const commitBucketPatch = Query.fn(
  (
    environmentId: string,
    bucketId: string,
    row: { region?: string; isCreated?: boolean; isDeleted?: boolean },
  ) =>
    RailwayApi.environmentPatchCommit({
      environmentId,
      commitMessage: "Alchemy test: hand-made bucket",
      patch: { buckets: { [bucketId]: row } },
    }),
);

export const removeHandMade = (bucket: { environmentId: string; projectId: string; id: string }) =>
  commitBucketPatch(bucket.environmentId, bucket.id, { isDeleted: true }).pipe(
    Effect.flatMap(() => waitUntilBucketGone(bucket.environmentId, bucket.projectId, bucket.id)),
  );

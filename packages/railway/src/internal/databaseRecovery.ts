import { Query } from "@distilled.cloud/core/query";
import {
  Railway,
  type BucketS3CompatibleCredentials,
  type EnvironmentConfig,
} from "@distilled.cloud/railway";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import {
  environmentPatchCommit,
  projectBuckets,
  readEnvironmentConfig,
  waitUntilDeleted,
} from "../GraphQL.ts";
import { withEnvironmentConfigLock } from "../transient.ts";
import { namedGroupIdsIn, readOptionalEnvironmentConfig } from "./databaseService.ts";
import { parseEnvironmentConfig } from "./environmentPatch.ts";

const RECOVERY_BUCKET_REF =
  /\$\{\{\s*([^.{}\r\n]+?)\.(?:BUCKET|ACCESS_KEY_ID|SECRET_ACCESS_KEY|ENDPOINT|REGION)\s*\}\}/;

export const recoveryBucketRef = (raw: string | null | undefined): string | undefined => {
  if (typeof raw !== "string" || raw.length === 0) return undefined;
  const refName = RECOVERY_BUCKET_REF.exec(raw)?.[1]?.trim();
  return refName !== undefined && refName.length > 0 ? refName : undefined;
};

export const liveBucketIds = (config: EnvironmentConfig | undefined): ReadonlyArray<string> =>
  Object.entries(config?.buckets ?? {})
    .filter(([, bucket]) => bucket != null && bucket.isDeleted !== true)
    .map(([id]) => id);

const recoveryBucketCredentialsFields = <E>(
  credentials: Query<BucketS3CompatibleCredentials, E>,
) => ({
  accessKeyId: credentials.accessKeyId,
  bucketName: credentials.bucketName,
});

const readRecoveryBucketCredentials = Query.fn(
  (input: { bucketId: string; environmentId: string; projectId: string }) =>
    Railway.bucketS3Credentials(input).pipe(Query.map(recoveryBucketCredentialsFields)),
);

/**
 * Resolves the point-in-time recovery archive bucket id deterministically by
 * matching the database's archive variables (`${{<BucketName>.BUCKET}}` or S3
 * credentials) against live buckets in `config.buckets` and `projectBuckets`.
 */
export const resolveRecoveryBucketId = <E = never, R = never>(input: {
  readonly projectId: string;
  readonly environmentId: string;
  readonly config: EnvironmentConfig | undefined;
  readonly candidateUnrenderedVars: ReadonlyArray<Readonly<Record<string, string>>>;
  readonly renderedVars?:
    | Readonly<Record<string, string>>
    | Effect.Effect<Readonly<Record<string, string>>, E, R>;
  readonly archivePrefix: "WAL" | "BINLOG";
}) =>
  Effect.gen(function* () {
    const liveIds = new Set(liveBucketIds(input.config));
    if (liveIds.size === 0) return undefined;

    const archiveBucketVar = `${input.archivePrefix}_ARCHIVE_BUCKET`;
    const archiveKeyVar = `${input.archivePrefix}_ARCHIVE_KEY`;
    const refNames: string[] = [];
    for (const vars of input.candidateUnrenderedVars) {
      for (const key of [archiveBucketVar, archiveKeyVar] as const) {
        const refName = recoveryBucketRef(vars[key]);
        if (refName !== undefined) refNames.push(refName);
      }
    }
    const readRenderedInfo = (rendered: Readonly<Record<string, string>> | undefined) => {
      const s3Bucket = rendered?.[archiveBucketVar];
      const accessKeyId = rendered?.[archiveKeyVar];
      const hasRenderedBucket =
        typeof s3Bucket === "string" && s3Bucket.length > 0 && !s3Bucket.includes("${{");
      const hasRenderedKey =
        typeof accessKeyId === "string" && accessKeyId.length > 0 && !accessKeyId.includes("${{");
      return { s3Bucket, accessKeyId, hasRenderedBucket, hasRenderedKey };
    };
    const lazyRendered = Effect.isEffect(input.renderedVars) ? input.renderedVars : undefined;
    const eagerRendered =
      input.renderedVars !== undefined && !Effect.isEffect(input.renderedVars)
        ? readRenderedInfo(input.renderedVars)
        : undefined;
    if (
      refNames.length === 0 &&
      lazyRendered === undefined &&
      !(eagerRendered?.hasRenderedBucket || eagerRendered?.hasRenderedKey)
    ) {
      return undefined;
    }

    const buckets = yield* projectBuckets(input.projectId, (bucket) => ({
      id: bucket.id,
      name: bucket.name,
    })).pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed([])));
    const liveBuckets = buckets.filter((bucket) => liveIds.has(bucket.id));
    if (liveBuckets.length === 0) return undefined;

    for (const refName of refNames) {
      const byName = liveBuckets.find((bucket) => bucket.name === refName);
      if (byName !== undefined) return byName.id;
    }

    let rendered = eagerRendered;
    if (rendered === undefined && lazyRendered !== undefined) {
      const lazyVars = yield* lazyRendered;
      rendered = readRenderedInfo(lazyVars);
    }
    if (rendered !== undefined && (rendered.hasRenderedBucket || rendered.hasRenderedKey)) {
      const { s3Bucket, accessKeyId, hasRenderedBucket, hasRenderedKey } = rendered;
      const matched = yield* Effect.forEach(
        liveBuckets,
        (bucket) =>
          readRecoveryBucketCredentials({
            projectId: input.projectId,
            environmentId: input.environmentId,
            bucketId: bucket.id,
          }).pipe(
            Effect.map((list) =>
              list.some(
                (cred) =>
                  (hasRenderedBucket && cred.bucketName === s3Bucket) ||
                  (hasRenderedKey && cred.accessKeyId === accessKeyId),
              )
                ? bucket.id
                : undefined,
            ),
            Effect.catchTags({
              RailwayNotFound: () => Effect.undefined,
              RailwayForbidden: () => Effect.undefined,
              RailwayBucketCredentialsNotReady: () => Effect.undefined,
            }),
          ),
        { concurrency: 4 },
      );
      return matched.find((id): id is string => id !== undefined);
    }

    return undefined;
  });

/**
 * Deletes a point-in-time recovery archive bucket from the environment config
 * and waits until Railway reports it gone. Set `skipPresentCheck: true` when
 * rolling back a staged-only `isCreated: true` bucket confirmed in
 * `projectBuckets` that does not yet appear in committed `environment.config`.
 */
export const deleteRecoveryBucket = Effect.fn(function* (input: {
  readonly projectId: string;
  readonly environmentId: string;
  readonly bucketId: string;
  readonly commitMessage: string;
  readonly skipPresentCheck?: boolean;
}) {
  const { projectId, environmentId, bucketId } = input;
  if (bucketId.length === 0 || environmentId.length === 0) return;

  const isBucketGone = () =>
    input.skipPresentCheck === true && projectId.length > 0
      ? projectBuckets(projectId, (bucket) => bucket.id).pipe(
          Effect.map((ids) => !ids.includes(bucketId)),
          Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
        )
      : readEnvironmentConfig({ id: environmentId, projectId }).pipe(
          Effect.map((env) => {
            const config = parseEnvironmentConfig(env.config);
            const entry = config.buckets?.[bucketId];
            return entry == null || entry.isDeleted === true;
          }),
          Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
        );

  if (input.skipPresentCheck !== true && (yield* isBucketGone())) return;

  yield* withEnvironmentConfigLock(
    environmentId,
    environmentPatchCommit({
      environmentId,
      commitMessage: input.commitMessage,
      patch: { buckets: { [bucketId]: { isDeleted: true } } },
      skipDeploys: true,
    }),
  ).pipe(Effect.catchTag("RailwayNotFound", () => Effect.void));

  yield* waitUntilDeleted("Bucket", bucketId, isBucketGone());
});

export const enableClusterRecovery = Query.fn(
  (input: { environmentId: string; projectId: string; rootServiceId: string }) => ({
    workflowId: Railway.enablePitrForHaCluster({ input }).workflowId,
  }),
);

export const disableClusterRecovery = Query.fn(
  (input: { environmentId: string; projectId: string; rootServiceId: string }) => ({
    workflowId: Railway.disablePitrForHaCluster({ input }).workflowId,
  }),
);

const readRecoveryWorkflowProgress = Query.fn((environmentId: string, rootServiceId: string) =>
  Railway.pitrHaWorkflowProgress({ environmentId, rootServiceId }).pipe(
    Query.map((progress) => ({
      phase: progress.phase,
      failedAtPhase: progress.failedAtPhase,
      errorMessage: progress.errorMessage,
    })),
  ),
);

/** Polls Railway's HA cluster PITR rollout workflow until completion or failure. */
export const awaitRecoveryWorkflow = <E>(input: {
  readonly environmentId: string;
  readonly rootServiceId: string;
  readonly times: number;
  readonly interval: Duration.Input;
  readonly allowNullDone?: boolean;
  readonly onFailed: (
    progress: {
      readonly phase: string | null;
      readonly failedAtPhase: string | null;
      readonly errorMessage: string | null;
    } | null,
  ) => E;
}) =>
  readRecoveryWorkflowProgress(input.environmentId, input.rootServiceId).pipe(
    Effect.repeat({
      until: (progress) =>
        (input.allowNullDone === true && progress === null) ||
        progress?.phase === "DONE" ||
        progress?.phase === "FAILED",
      times: input.times,
      schedule: Schedule.spaced(input.interval),
    }),
    Effect.filterOrFail(
      (progress) =>
        (input.allowNullDone === true && progress === null) || progress?.phase === "DONE",
      input.onFailed,
    ),
    Effect.asVoid,
  );

const readProjectBucketGroups = (projectId: string) =>
  projectId.length === 0
    ? Effect.succeed([] as ReadonlyArray<{ readonly id: string; readonly groupId: string | null }>)
    : projectBuckets(projectId, (bucket) => ({ id: bucket.id, groupId: bucket.groupId })).pipe(
        Effect.catchTag("RailwayNotFound", () => Effect.succeed([])),
      );

/**
 * Finds live PITR groups named `groupName` associated with `serviceId` or its
 * archive `bucketId`.
 */
export const recoveryGroupIds = Effect.fn(function* (input: {
  readonly projectId: string;
  readonly config: EnvironmentConfig | undefined;
  readonly serviceId: string;
  readonly bucketId: string | undefined;
  readonly groupName: string;
}) {
  const liveGroups = namedGroupIdsIn(input.config, input.groupName);
  if (liveGroups.length === 0) return [] as ReadonlyArray<string>;
  const candidates = new Set<string>();
  const serviceGroup = input.config?.services?.[input.serviceId]?.groupId ?? undefined;
  if (serviceGroup !== undefined) candidates.add(serviceGroup);
  if (input.bucketId !== undefined) {
    const buckets = yield* readProjectBucketGroups(input.projectId);
    const bucketGroup =
      buckets.find((bucket) => bucket.id === input.bucketId)?.groupId ?? undefined;
    if (bucketGroup !== undefined) candidates.add(bucketGroup);
  }
  return liveGroups.filter((id) => candidates.has(id));
});

/**
 * Finds live PITR groups named `groupName` that are either in `knownGroupIds`
 * or no longer occupied by any live service or live bucket.
 */
export const unusedRecoveryGroupIds = Effect.fn(function* (input: {
  readonly projectId: string;
  readonly environmentId: string;
  readonly groupName: string;
  readonly knownGroupIds: ReadonlyArray<string>;
}) {
  const config = yield* readOptionalEnvironmentConfig(input.environmentId);
  const liveGroups = namedGroupIdsIn(config, input.groupName);
  if (liveGroups.length === 0) return [] as ReadonlyArray<string>;
  const occupied = new Set<string>();
  for (const service of Object.values(config?.services ?? {})) {
    if (service != null && service.isDeleted !== true && service.groupId != null) {
      occupied.add(service.groupId);
    }
  }
  const liveBuckets = new Set(liveBucketIds(config));
  const projectBucketRows =
    liveBuckets.size > 0 ? yield* readProjectBucketGroups(input.projectId) : [];
  for (const bucket of projectBucketRows) {
    if (liveBuckets.has(bucket.id) && bucket.groupId != null) occupied.add(bucket.groupId);
  }
  return liveGroups.filter((id) => input.knownGroupIds.includes(id) || !occupied.has(id));
});

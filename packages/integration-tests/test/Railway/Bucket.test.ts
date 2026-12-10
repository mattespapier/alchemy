import * as Railway from "@alchemy.run/railway";
import { projectBuckets } from "@alchemy.run/railway/GraphQL";
import { expect } from "@alchemy.run/test";
import { fromCredentials } from "@distilled.cloud/aws/Credentials";
import * as AwsEndpoint from "@distilled.cloud/aws/Endpoint";
import type { RegionName } from "@distilled.cloud/aws/Region";
import * as S3 from "@distilled.cloud/aws/s3";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import { adopt } from "alchemy/AdoptPolicy";
import * as Drift from "alchemy/Drift";
import * as Provider from "alchemy/Provider";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import { stageSuffix, testName } from "../names.ts";
import {
  commitBucketPatch,
  createBucket,
  readEnvironmentConfig,
  removeHandMade,
  waitUntilBucketGone,
} from "./bucketQueries.ts";
import { expectSettled } from "./expectSettled.ts";
import { expectFound } from "./lookup.ts";
import { environmentCreate, makeRailwayPartitionTest } from "./railwayTest.ts";

const {
  test,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest({ providers: Railway.providers() }, "Bucket", { ownProject: true });

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const OBJECT_KEY = "alchemy-marker.txt";
const OBJECT_BODY = "hello-from-railway";

const readBucketCredentials = Query.fn(
  (bucketId: string, environmentId: string, projectId: string) =>
    RailwayApi.bucketS3Credentials({ bucketId, environmentId, projectId }).pipe(
      Query.map((creds) => ({
        bucketName: creds.bucketName,
        endpoint: creds.endpoint,
        accessKeyId: creds.accessKeyId,
        secretAccessKey: creds.secretAccessKey,
        region: creds.region,
      })),
    ),
);

const listProjectBuckets = (projectId: string) =>
  projectBuckets(projectId, (bucket) => ({
    id: bucket.id,
    name: bucket.name,
    projectId: bucket.projectId,
  })).pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed([])));

const findBucket = (projectId: string, bucketId: string, name: string) =>
  listProjectBuckets(projectId).pipe(
    Effect.map(
      (buckets) =>
        buckets.find((bucket) => bucket.id === bucketId) ??
        buckets.find((bucket) => bucket.name === name),
    ),
  );

class CredentialsPending extends Data.TaggedError("CredentialsPending")<{}> {}

const firstCredentials = (bucketId: string, environmentId: string, projectId: string) =>
  readBucketCredentials(bucketId, environmentId, projectId).pipe(
    Effect.flatMap((items) => {
      const first = items[0];
      return first !== undefined ? Effect.succeed(first) : Effect.fail(new CredentialsPending());
    }),
    Effect.retry({
      while: (e) => e._tag === "CredentialsPending",
      schedule: Schedule.spaced("2 seconds"),
      times: 8,
    }),
  );

const withBucketS3 = <A, E, R>(
  creds: {
    accessKeyId: string;
    secretAccessKey: Redacted.Redacted<string>;
    endpoint: string;
    region: string;
  },
  operation: Effect.Effect<A, E, R>,
) =>
  operation.pipe(
    Effect.provide(
      Layer.mergeAll(
        fromCredentials(
          {
            accessKeyId: Redacted.make(creds.accessKeyId),
            secretAccessKey: creds.secretAccessKey,
          },
          creds.region as RegionName,
        ),
        AwsEndpoint.of(creds.endpoint),
      ),
    ),
  );

inPartition(
  "create, update, list, put/get/delete objects, and delete a bucket",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const v1 = Effect.gen(function* () {
        const { project, environment } = yield* sharedPartition;
        const bucket = yield* Railway.Bucket("Data", { project, environment });
        return { project, environment, bucket };
      });
      const created = yield* stack.deploy(v1);
      yield* expectSettled(stack, v1);
      yield* expectFound(
        Railway.Bucket.lookup({
          projectId: created.bucket.projectId,
          environmentId: created.bucket.environmentId,
          bucketId: created.bucket.bucketId,
        }),
        created.bucket,
      );

      expect(created.bucket.bucketId).toEqual(expect.any(String));
      expect(created.bucket.bucketId.length).toBeGreaterThan(0);
      expect(created.bucket.projectId).toEqual(created.project.projectId);
      expect(created.bucket.environmentId).toEqual(created.environment.environmentId);
      expect(created.bucket.name).toEqual(expect.any(String));
      expect(created.bucket.name.length).toBeGreaterThan(0);
      expect(created.bucket.name.length).toBeLessThanOrEqual(32);
      expect(created.bucket.name).toMatch(/^[a-z][a-z0-9-]*$/);
      expect(created.bucket.region).toEqual("sjc");
      expect(created.bucket.s3BucketName).toEqual(expect.any(String));
      expect((created.bucket.s3BucketName ?? "").length).toBeGreaterThan(0);
      expect(created.bucket.endpoint).toEqual(expect.any(String));
      expect(created.bucket.createdAt).toEqual(expect.any(String));

      const fetched = yield* findBucket(
        created.project.projectId,
        created.bucket.bucketId,
        created.bucket.name,
      );
      expect(fetched).toBeDefined();
      expect(fetched?.id).toEqual(created.bucket.bucketId);
      expect(fetched?.name).toEqual(created.bucket.name);
      expect(fetched?.projectId).toEqual(created.project.projectId);

      const provider = yield* Provider.findProvider(Railway.Bucket);
      const listed = yield* provider.list();
      const found = listed.find((bucket) => bucket.bucketId === created.bucket.bucketId);
      expect(found).toBeDefined();
      expect(found?.name).toEqual(created.bucket.name);
      expect(found?.projectId).toEqual(created.project.projectId);
      expect(found?.environmentId).toEqual(created.bucket.environmentId);

      const creds = yield* firstCredentials(
        created.bucket.bucketId,
        created.bucket.environmentId,
        created.project.projectId,
      );
      expect(creds.bucketName.length).toBeGreaterThan(0);
      expect(creds.endpoint.length).toBeGreaterThan(0);
      expect(creds.accessKeyId.length).toBeGreaterThan(0);
      expect(Redacted.value(creds.secretAccessKey).length).toBeGreaterThan(0);

      yield* withBucketS3(
        creds,
        S3.putObject({
          Bucket: creds.bucketName,
          Key: OBJECT_KEY,
          Body: OBJECT_BODY,
          ContentType: "text/plain",
        }),
      );

      const got = yield* withBucketS3(
        creds,
        S3.getObject({ Bucket: creds.bucketName, Key: OBJECT_KEY }),
      );
      const text =
        got.Body === undefined ? "" : yield* Stream.mkString(Stream.decodeText(got.Body));
      expect(text).toEqual(OBJECT_BODY);

      const listedObjects = yield* withBucketS3(
        creds,
        S3.listObjectsV2({ Bucket: creds.bucketName, Prefix: OBJECT_KEY }),
      );
      expect((listedObjects.Contents ?? []).some((item) => item.Key === OBJECT_KEY)).toEqual(true);

      const nextName =
        created.bucket.name.slice(0, -1) + (created.bucket.name.endsWith("z") ? "y" : "z");

      const v2 = Effect.gen(function* () {
        const { project, environment } = yield* sharedPartition;
        const bucket = yield* Railway.Bucket("Data", { project, environment, name: nextName });
        return { project, environment, bucket };
      });
      const updated = yield* stack.deploy(v2);

      expect(updated.bucket.bucketId).toEqual(created.bucket.bucketId);
      expect(updated.bucket.name).toEqual(nextName);
      expect(updated.bucket.projectId).toEqual(created.project.projectId);
      expect(updated.bucket.environmentId).toEqual(created.bucket.environmentId);

      const fetchedUpdate = yield* findBucket(
        updated.project.projectId,
        updated.bucket.bucketId,
        updated.bucket.name,
      );
      expect(fetchedUpdate).toBeDefined();
      expect(fetchedUpdate?.id).toEqual(created.bucket.bucketId);
      expect(fetchedUpdate?.name).toEqual(nextName);

      const renamedCreds = yield* firstCredentials(
        updated.bucket.bucketId,
        updated.bucket.environmentId,
        updated.project.projectId,
      );
      expect(updated.bucket.s3BucketName).toEqual(renamedCreds.bucketName);
      const kept = yield* withBucketS3(
        renamedCreds,
        S3.getObject({ Bucket: renamedCreds.bucketName, Key: OBJECT_KEY }),
      );
      const keptText =
        kept.Body === undefined ? "" : yield* Stream.mkString(Stream.decodeText(kept.Body));
      expect(keptText).toEqual(OBJECT_BODY);
      yield* withBucketS3(
        renamedCreds,
        S3.deleteObject({ Bucket: renamedCreds.bucketName, Key: OBJECT_KEY }),
      );

      const relocated = (environment: "primary" | "omitted") =>
        Effect.gen(function* () {
          const { project } = yield* sharedPartition;
          const bucket = yield* Railway.Bucket("Data", {
            project,
            ...(environment === "primary" ? { environment: project } : {}),
            name: nextName,
          });
          return { project, bucket };
        });
      const explicit = yield* stack.plan(relocated("primary"));
      const fallback = yield* stack.plan(relocated("omitted"));
      expect({
        explicit: explicit.resources.Data?.action,
        fallback: fallback.resources.Data?.action,
      }).toEqual({ explicit: "replace", fallback: "replace" });

      // Railway cannot move a Bucket, and a replace would delete its objects.
      const moved = yield* stack
        .plan(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const bucket = yield* Railway.Bucket("Data", {
              project,
              environment,
              name: nextName,
              region: "iad",
            });
            return { project, environment, bucket };
          }),
        )
        .pipe(Effect.flip);
      expect(moved).toMatchObject({
        _tag: "Railway.BucketRegionImmutable",
        bucketId: created.bucket.bucketId,
        region: "sjc",
        requested: "iad",
      });

      yield* stack.destroy();

      const gone = yield* waitUntilBucketGone(
        created.bucket.environmentId,
        created.project.projectId,
        created.bucket.bucketId,
      );
      expect(gone).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:aws",
      "provider:aws:s3",
      "provider:railway",
      "provider:railway:bucket",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 120_000,
  },
);

// Railway keeps a destroyed Bucket's project row, so the same explicit name must deploy a fresh instance from it.
test.provider(
  "a Bucket with an explicit name deploys again after a destroy",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const name = testName("named");
      const program = Effect.gen(function* () {
        const { project } = yield* sharedPartition;
        const environment = yield* Railway.Environment("Partition", { project });
        const bucket = yield* Railway.Bucket("Named", { project, environment, name });
        return { project, environment, bucket };
      });

      const first = yield* stack.deploy(program);
      yield* stack.destroy();
      expect(
        yield* waitUntilBucketGone(
          first.bucket.environmentId,
          first.project.projectId,
          first.bucket.bucketId,
        ),
      ).toEqual("gone");

      const again = yield* stack.deploy(program);
      expect(again.bucket.bucketId).toEqual(first.bucket.bucketId);
      expect(again.bucket.name).toEqual(name);
      const creds = yield* firstCredentials(
        again.bucket.bucketId,
        again.bucket.environmentId,
        again.project.projectId,
      );
      expect(again.bucket.s3BucketName).toEqual(creds.bucketName);

      yield* stack.destroy();
      expect(
        yield* waitUntilBucketGone(
          again.bucket.environmentId,
          again.project.projectId,
          again.bucket.bucketId,
        ),
      ).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:bucket",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 240_000,
  },
);

inPartition(
  "a Bucket deleted outside alchemy reads missing and a forced redeploy makes a new one under the same name",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = Effect.gen(function* () {
        const { project, environment } = yield* sharedPartition;
        const bucket = yield* Railway.Bucket("Gone", { project, environment });
        return { bucket };
      });
      const created = yield* stack.deploy(program);
      const { bucketId, environmentId, projectId } = created.bucket;

      expect(yield* removeHandMade({ environmentId, projectId, id: bucketId })).toEqual("gone");
      const detected = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(detected.resources.Gone?.action).toEqual("missing");

      const redeployed = yield* stack.deploy(program, { force: true });
      expect(redeployed.bucket.bucketId).not.toEqual(bucketId);
      expect(redeployed.bucket.name).toEqual(created.bucket.name);
      const live = yield* readEnvironmentConfig(environmentId, projectId).pipe(
        Effect.map((env) => {
          const buckets =
            env.config !== null && typeof env.config === "object" && !Array.isArray(env.config)
              ? (env.config as { buckets?: Record<string, { isDeleted?: boolean | null } | null> })
                  .buckets
              : undefined;
          const row = buckets?.[redeployed.bucket.bucketId];
          return row != null && row.isDeleted !== true;
        }),
      );
      expect(live).toBe(true);

      yield* stack.destroy();
      expect(
        yield* waitUntilBucketGone(environmentId, projectId, redeployed.bucket.bucketId),
      ).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:bucket",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 180_000,
  },
);

const moveProgram = (target: "partition" | "created") =>
  Effect.gen(function* () {
    const { project, environment: partition } = yield* sharedPartition;
    const created =
      target === "created" ? yield* Railway.Environment("MovedTo", { project }) : undefined;
    const bucket = yield* Railway.Bucket("Moved", {
      project,
      environment: created ?? partition,
    });
    return { created, bucket };
  });

inPartition(
  "a Bucket moved to an environment created in the same deploy leaves the old environment",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const staged = yield* stack.deploy(moveProgram("partition"));
      const moved = yield* stack.deploy(moveProgram("created"));
      expect(moved.bucket.environmentId).toEqual(moved.created?.environmentId);
      const creds = yield* firstCredentials(
        moved.bucket.bucketId,
        moved.bucket.environmentId,
        moved.bucket.projectId,
      );
      expect(moved.bucket.s3BucketName).toEqual(creds.bucketName);
      expect(
        yield* waitUntilBucketGone(
          staged.bucket.environmentId,
          staged.bucket.projectId,
          staged.bucket.bucketId,
        ),
      ).toEqual("gone");

      yield* stack.destroy();
      expect(
        yield* waitUntilBucketGone(
          moved.bucket.environmentId,
          moved.bucket.projectId,
          moved.bucket.bucketId,
        ),
      ).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:bucket",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 240_000,
    exclusive: environmentCreate,
  },
);

// A name a person would pick, which the looser matcher used to take for Alchemy's.
inPartition(
  "list leaves out a bucket a person named",
  (stack) => {
    let person: { environmentId: string; projectId: string; id: string } | undefined;
    return Effect.gen(function* () {
      yield* stack.destroy();
      const { project, environment, bucket } = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const bucket = yield* Railway.Bucket("Listed", { project, environment });
          return { project, environment, bucket };
        }),
      );
      const { id } = yield* createBucket(project.projectId, `${stageSuffix()}-attachments`);
      person = { environmentId: environment.environmentId, projectId: project.projectId, id };
      yield* commitBucketPatch(environment.environmentId, id, {
        region: bucket.region ?? "sjc",
        isCreated: true,
      });

      const provider = yield* Provider.findProvider(Railway.Bucket);
      const listed = (yield* provider.list()).map((row) => row.bucketId);
      expect({
        stackBucket: listed.includes(bucket.bucketId),
        person: listed.includes(id),
      }).toEqual({ stackBucket: true, person: false });

      expect(yield* removeHandMade(person)).toEqual("gone");
      person = undefined;
      yield* stack.destroy();
    }).pipe(
      Effect.ensuring(
        Effect.suspend(() => (person === undefined ? Effect.void : removeHandMade(person))).pipe(
          Effect.ignore,
        ),
      ),
      Effect.ensuring(stack.destroy().pipe(Effect.ignore)),
      logLevel,
    );
  },
  {
    tags: [
      "provider:railway",
      "provider:railway:bucket",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 120_000,
  },
);

inPartition(
  "adopting a non-default-region bucket with region omitted keeps its observed region",
  (stack) => {
    let handMade: { environmentId: string; projectId: string; id: string } | undefined;
    return Effect.gen(function* () {
      yield* stack.destroy();
      const { project, environment } = yield* sharedPartition;
      const name = testName("iad-adopt");
      const { id } = yield* createBucket(project.projectId, name);
      handMade = { environmentId: environment.environmentId, projectId: project.projectId, id };
      yield* commitBucketPatch(environment.environmentId, id, {
        region: "iad",
        isCreated: true,
      });
      const ready = yield* readEnvironmentConfig(environment.environmentId, project.projectId).pipe(
        Effect.map((env) => {
          const buckets =
            env.config !== null && typeof env.config === "object" && !Array.isArray(env.config)
              ? (
                  env.config as {
                    buckets?: Record<
                      string,
                      { region?: string | null; isDeleted?: boolean | null } | null
                    >;
                  }
                ).buckets
              : undefined;
          const row = buckets?.[id];
          return row != null && row.isDeleted !== true && row.region === "iad";
        }),
        Effect.repeat({
          schedule: Schedule.spaced("2 seconds"),
          until: (ready) => ready,
          times: 10,
        }),
      );
      expect(ready).toBe(true);

      const adopted = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const bucket = yield* Railway.Bucket("AdoptedIad", {
            project,
            environment,
            name,
          }).pipe(adopt(true));
          return { bucket };
        }),
      );
      expect(adopted.bucket.bucketId).toEqual(id);
      expect(adopted.bucket.name).toEqual(name);
      expect(adopted.bucket.region).toEqual("iad");

      yield* stack.destroy();
      expect(yield* waitUntilBucketGone(environment.environmentId, project.projectId, id)).toEqual(
        "gone",
      );
      handMade = undefined;
    }).pipe(
      Effect.ensuring(
        stack
          .destroy()
          .pipe(
            Effect.ignore,
            Effect.andThen(
              Effect.suspend(() =>
                handMade === undefined ? Effect.void : removeHandMade(handMade),
              ).pipe(Effect.ignore),
            ),
          ),
      ),
      logLevel,
    );
  },
  {
    tags: [
      "provider:railway",
      "provider:railway:bucket",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 120_000,
  },
);

inPartition(
  "refuses an invalid region without creating a bucket",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { project } = yield* sharedPartition;
      const before = yield* listProjectBuckets(project.projectId);
      const name = testName("bad-region");
      const refused = yield* stack
        .deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            return yield* Railway.Bucket("BadRegion", {
              project,
              environment,
              name,
              region: "invalid-region",
            });
          }),
        )
        .pipe(Effect.flip);
      expect(refused).toMatchObject({
        _tag: "Railway.BucketRegionInvalid",
        region: "invalid-region",
      });
      const after = yield* listProjectBuckets(project.projectId);
      expect(after).toEqual(before);
      expect(after.some((bucket) => bucket.name === name)).toBe(false);
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:bucket",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 60_000,
  },
);

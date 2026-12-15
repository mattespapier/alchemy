import * as Railway from "@alchemy.run/railway";
import { RailwayAuth } from "@alchemy.run/railway/AuthProvider";
import { fromAuthProvider } from "@alchemy.run/railway/Credentials";
import { describe, expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { GraphQLLive, Railway as RailwayApi } from "@distilled.cloud/railway";
import * as S3 from "@distilled.cloud/s3";
import { Credentials } from "@distilled.cloud/s3/Credentials";
import { Endpoint } from "@distilled.cloud/s3/Endpoint";
import * as Alchemy from "alchemy";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import type * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import { Site } from "./fixtures/bindings-shared.ts";
import BucketApiLive, {
  BucketApi,
  Data as BucketData,
  OBJECT_BODY,
  Spare as SpareBucket,
} from "./fixtures/bucket-api.ts";
import RedisApi, { Cache, REDIS_VALUE, Sessions, SESSIONS_VALUE } from "./fixtures/redis-api.ts";
import { makeRailwayTest } from "./railwayTest.ts";

const { test, beforeAll, afterAll, deploy, destroy } = makeRailwayTest({
  providers: Railway.providers(),
});

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const distilled = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.provide(Layer.merge(GraphQLLive, fromAuthProvider().pipe(Layer.provide(RailwayAuth)))),
  );

class NotReady extends Data.TaggedError("NotReady")<{ status: number; body?: unknown }> {
  override get message() {
    return this.body === undefined
      ? `status ${this.status}`
      : `status ${this.status}: ${JSON.stringify(this.body)}`;
  }
}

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

class BucketCredentialsMissing extends Data.TaggedError("BucketCredentialsMissing")<{
  bucketId: string;
}> {}

const firstCredentials = (bucketId: string, environmentId: string, projectId: string) =>
  readBucketCredentials(bucketId, environmentId, projectId).pipe(
    Effect.flatMap((items) => {
      const first = items[0];
      return first !== undefined
        ? Effect.succeed(first)
        : Effect.fail(new BucketCredentialsMissing({ bucketId }));
    }),
    Effect.retry({
      while: (error) => error._tag === "BucketCredentialsMissing",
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
        Layer.succeed(
          Credentials,
          Effect.succeed({
            accessKeyId: Redacted.make(creds.accessKeyId),
            secretAccessKey: creds.secretAccessKey,
            sessionToken: undefined,
            region: creds.region,
          }),
        ),
        Layer.succeed(Endpoint, Effect.succeed(creds.endpoint)),
      ),
    ),
  );

const Stack = Alchemy.Stack(
  "RailwayBindingsFixture",
  { providers: Railway.providers(), state: Alchemy.localState() },
  Effect.gen(function* () {
    const project = yield* Site;
    yield* Cache;
    yield* Sessions;
    const bucket = yield* BucketData;
    const spare = yield* SpareBucket;
    const { redisApi, bucketApi } = yield* Effect.all({
      redisApi: RedisApi,
      bucketApi: BucketApi,
    }).pipe(Effect.provide(BucketApiLive));
    return {
      redisUrl: redisApi.url,
      redisServiceId: redisApi.serviceId,
      bucketProjectId: project.projectId,
      bucketEnvironmentId: bucket.environmentId,
      bucketId: bucket.bucketId,
      spareBucketId: spare.bucketId,
      bucketUrl: bucketApi.url,
    };
  }),
);

// Setup provisions Redis and deploys two runtime builds before tests can run.
// The hook outlasts the 240 s build wait so a stuck build fails as the provider's typed ServiceDeployPending.
const stack = beforeAll(deploy(Stack), { timeout: 300_000 });
afterAll.skipIf(!!process.env.NO_DESTROY)(destroy(Stack), { timeout: 180_000 });

const retryTransient = {
  while: (e: { _tag?: string; status?: number }) =>
    e._tag === "NotReady" &&
    (e.status === 0 ||
      e.status === 404 ||
      e.status === 500 ||
      e.status === 502 ||
      e.status === 503),
  schedule: Schedule.exponential("500 millis").pipe(Schedule.upTo({ duration: "45 seconds" })),
  times: 10,
} as const;

const readJson = (res: HttpClientResponse.HttpClientResponse): Effect.Effect<unknown, NotReady> =>
  res.json.pipe(
    Effect.catch(() => Effect.fail(new NotReady({ status: res.status }))),
    Effect.flatMap((body) =>
      res.status === 200
        ? Effect.succeed(body)
        : Effect.fail(new NotReady({ status: res.status, body })),
    ),
  );

const getJson = (url: string, path: string) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    return yield* client.get(`${url}${path}`).pipe(
      Effect.timeoutOrElse({
        duration: "8 seconds",
        orElse: () => Effect.fail(new NotReady({ status: 0 })),
      }),
      Effect.flatMap(readJson),
      Effect.mapError((e) => (e instanceof NotReady ? e : new NotReady({ status: 0, body: e }))),
      Effect.retry(retryTransient),
    );
  });

describe.skipIf(!!process.env.FAST)(
  "Railway Bindings",
  {
    tags: [
      "provider:railway",
      "provider:railway:bucket",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:redis",
      "provider:railway:service",
      "live",
    ],
  },
  () => {
    test(
      "fixture is reachable over up.railway.app",
      Effect.gen(function* () {
        const out = yield* stack;
        expect(out.redisUrl).toEqual(expect.any(String));
        expect(out.redisUrl).toContain("up.railway.app");
        expect(out.bucketUrl).toEqual(expect.any(String));
        expect(out.bucketUrl).toContain("up.railway.app");

        const redisHealth = (yield* getJson(out.redisUrl!, "/health")) as { pong?: boolean };
        expect(redisHealth.pong).toEqual(true);
        const bucketHealth = (yield* getJson(out.bucketUrl!, "/health")) as { ok?: boolean };
        expect(bucketHealth.ok).toEqual(true);
      }).pipe(logLevel),
      { timeout: 120_000 },
    );

    describe("ReadWriteRedis", { tags: ["provider:railway:variable"] }, () => {
      test(
        "sets and gets a key",
        Effect.gen(function* () {
          const out = yield* stack;
          const written = (yield* getJson(out.redisUrl!, "/set")) as { ok?: boolean };
          expect(written.ok).toEqual(true);
          const read = (yield* getJson(out.redisUrl!, "/get")) as {
            ok?: boolean;
            value?: string;
          };
          expect(read.ok).toEqual(true);
          expect(read.value).toEqual(REDIS_VALUE);
        }).pipe(logLevel),
        { timeout: 120_000 },
      );
    });

    describe("ReadRedis / WriteRedis", { tags: ["provider:railway:variable"] }, () => {
      test(
        "two Redis bound to one Service each reach their own instance",
        Effect.gen(function* () {
          const out = yield* stack;
          const written = (yield* getJson(out.redisUrl!, "/set")) as { ok?: boolean };
          expect(written.ok).toEqual(true);
          const sessionsWritten = (yield* getJson(out.redisUrl!, "/sessions/set")) as {
            ok?: boolean;
          };
          expect(sessionsWritten.ok).toEqual(true);
          const cacheRead = (yield* getJson(out.redisUrl!, "/get")) as { value?: string };
          expect(cacheRead.value).toEqual(REDIS_VALUE);
          const sessionsRead = (yield* getJson(out.redisUrl!, "/sessions/get")) as {
            value?: string;
          };
          expect(sessionsRead.value).toEqual(SESSIONS_VALUE);
        }).pipe(logLevel),
        { timeout: 120_000 },
      );
    });

    describe("PutObject / GetObject", { tags: ["provider:railway:variable"] }, () => {
      test(
        "puts and gets an object",
        Effect.gen(function* () {
          const out = yield* stack;
          const put = (yield* getJson(out.bucketUrl!, "/put")) as { ok?: boolean };
          expect(put.ok).toEqual(true);
          const got = (yield* getJson(out.bucketUrl!, "/get")) as {
            ok?: boolean;
            text?: string;
          };
          expect(got.ok).toEqual(true);
          expect(got.text).toEqual(OBJECT_BODY);
        }).pipe(logLevel),
        { timeout: 120_000 },
      );
    });

    describe(
      "HeadObject / ListObjectsV2 / DeleteObject",
      { tags: ["provider:railway:variable"] },
      () => {
        test(
          "heads, lists and deletes an object",
          Effect.gen(function* () {
            const out = yield* stack;
            const key = "?key=head-list-delete.txt";
            yield* getJson(out.bucketUrl!, `/put${key}`);
            const head = (yield* getJson(out.bucketUrl!, `/head${key}`)) as { size?: number };
            expect(head.size).toEqual(OBJECT_BODY.length);
            const listed = (yield* getJson(out.bucketUrl!, `/list${key}`)) as { keys?: string[] };
            expect(listed.keys).toEqual(["head-list-delete.txt"]);
            yield* getJson(out.bucketUrl!, `/delete${key}`);
            const after = (yield* getJson(out.bucketUrl!, `/list${key}`)) as { keys?: string[] };
            expect(after.keys).toEqual([]);
          }).pipe(logLevel),
          { timeout: 120_000 },
        );
      },
    );

    describe(
      "PutObject / ListObjectsV2 / DeleteObject on a second bucket",
      { tags: ["provider:railway:variable"] },
      () => {
        test(
          "each bound bucket keeps its own objects",
          Effect.gen(function* () {
            const out = yield* stack;
            yield* getJson(out.bucketUrl!, "/put?key=own-data.txt");
            yield* getJson(out.bucketUrl!, "/spare/put?key=own-spare.txt");

            const keysIn = (bucketId: string, prefix: string) =>
              Effect.gen(function* () {
                const creds = yield* distilled(
                  firstCredentials(bucketId, out.bucketEnvironmentId, out.bucketProjectId),
                );
                const listed = yield* withBucketS3(
                  creds,
                  S3.listObjectsV2({ Bucket: creds.bucketName, Prefix: prefix }),
                );
                return (listed.Contents ?? []).map((item) => item.Key);
              });
            const data = yield* keysIn(out.bucketId, "own-");
            const spare = yield* keysIn(out.spareBucketId, "own-");
            expect({ data, spare }).toEqual({ data: ["own-data.txt"], spare: ["own-spare.txt"] });

            const spareListed = (yield* getJson(out.bucketUrl!, "/spare/list?key=own-")) as {
              keys?: string[];
            };
            expect(spareListed.keys).toEqual(["own-spare.txt"]);
            yield* getJson(out.bucketUrl!, "/delete?key=own-data.txt");
            yield* getJson(out.bucketUrl!, "/spare/delete?key=own-spare.txt");
          }).pipe(logLevel),
          { timeout: 120_000 },
        );
      },
    );

    describe(
      "bindService",
      { tags: ["provider:railway:bind", "provider:railway:variable"] },
      () => {
        test(
          "calls a tagged Service over .railway.internal and surfaces RpcUnauthorized and RpcCallError",
          Effect.gen(function* () {
            const out = yield* stack;
            const rpc = (yield* getJson(out.redisUrl!, "/rpc-check")) as {
              ok?: boolean;
              pong?: string;
              unauthorizedTag?: string;
              unauthorizedMethod?: string;
              callErrorTag?: string;
              callErrorMessage?: string;
            };
            expect(rpc.ok).toEqual(true);
            expect(rpc.pong).toEqual("pong");
            expect(rpc.unauthorizedTag).toEqual("Railway.RpcUnauthorized");
            expect(rpc.unauthorizedMethod).toEqual("ping");
            expect(rpc.callErrorTag).toEqual("Railway.RpcCallError");
            expect(rpc.callErrorMessage).toContain('HTTP 404: Unknown RPC method "missing"');
          }).pipe(logLevel),
          { timeout: 120_000 },
        );
      },
    );
  },
);

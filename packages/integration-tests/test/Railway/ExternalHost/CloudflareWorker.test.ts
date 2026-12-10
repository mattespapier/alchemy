import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Railway from "@alchemy.run/railway";
import { describe, expect } from "@alchemy.run/test";
import * as Alchemy from "alchemy";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as Layer from "effect/Layer";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import { makeRailwayTest } from "../railwayTest.ts";
import ExternalHostWorker from "./fixtures/worker.ts";

const providers = Layer.mergeAll(Railway.providers(), Cloudflare.providers());

const { test, beforeAll, afterAll, deploy, destroy } = makeRailwayTest({
  providers,
});

const Stack = Alchemy.Stack(
  "RailwayExternalHostStack",
  { providers, state: Alchemy.localState() },
  Effect.gen(function* () {
    const worker = yield* ExternalHostWorker;
    return { url: worker.url.as<string>() };
  }),
);

const stack = beforeAll(deploy(Stack), { timeout: 300_000 });
afterAll.skipIf(!!process.env.NO_DESTROY)(destroy(Stack), { timeout: 300_000 });

const BucketRouteResult = Schema.Struct({
  contentLength: Schema.optional(Schema.Number),
  keysBefore: Schema.optional(Schema.Array(Schema.String)),
  text: Schema.optional(Schema.String),
  keysAfter: Schema.optional(Schema.Array(Schema.String)),
});

const BodySchema = Schema.Struct({
  ok: Schema.Boolean,
  result: Schema.optional(BucketRouteResult),
  error: Schema.optional(Schema.String),
});

type Body = typeof BodySchema.Type;

// A fresh workers.dev URL and newly provisioned Bucket S3 credentials take a
// moment to settle: retry until the route answers `ok`, then report the last answer.
const call = (route: string) =>
  Effect.gen(function* () {
    const { url } = yield* stack;
    return yield* HttpClient.get(`${url}${route}`).pipe(
      Effect.timeout("20 seconds"),
      Effect.flatMap((response) => response.json),
      Effect.flatMap(Schema.decodeUnknownEffect(BodySchema)),
      Effect.flatMap((body) => (body.ok ? Effect.succeed(body) : Effect.fail(body))),
      // Fresh workers.dev routing + newly provisioned Railway Bucket S3 credentials settle within ~15-60s.
      Effect.retry({ schedule: Schedule.spaced("6 seconds"), times: 10 }),
      Effect.catch((error) =>
        Effect.succeed<Body>(
          typeof error === "object" && error !== null && "ok" in error
            ? error
            : { ok: false, error: String(error) },
        ),
      ),
    );
  });

const expectOk = (body: Body) => expect({ ok: body.ok, error: body.error }).toEqual({ ok: true });

describe(
  "Railway bindings on a Cloudflare Worker",
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:bucket",
      "provider:cloudflare",
      "provider:aws",
      "provider:aws:s3",
      "live",
    ],
  },
  () => {
    test(
      "Bucket PutObject, HeadObject, ListObjectsV2, GetObject, and DeleteObject from a deployed Worker",
      Effect.gen(function* () {
        const key = "external-host/worker-roundtrip.txt";
        const body = yield* call(`/bucket?key=${encodeURIComponent(key)}`);
        expectOk(body);
        expect(body.result).toEqual({
          contentLength: "from-cloudflare-worker".length,
          keysBefore: [key],
          text: "from-cloudflare-worker",
          keysAfter: [],
        });
      }),
      { timeout: 240_000 },
    );
  },
);

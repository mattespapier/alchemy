import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Railway from "@alchemy.run/railway";
import type { RuntimeContext } from "alchemy/RuntimeContext";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

export const Site = Railway.Project("ExternalHostSite");
export const Files = Railway.Bucket("ExternalHostFiles", {
  project: Site,
});

/**
 * A Cloudflare Worker using Railway.Bucket S3 bindings from a foreign host.
 * One route exercises PutObject, HeadObject, ListObjectsV2, GetObject, and
 * DeleteObject and answers `{ ok, result | error }`.
 */
export default class ExternalHostWorker extends Cloudflare.Worker<ExternalHostWorker>()(
  "RailwayExternalHostWorker",
  { main: import.meta.url, compatibility: { flags: ["nodejs_compat"] } },
  Effect.gen(function* () {
    const bucket = yield* Files;
    const putObject = yield* Railway.PutObject(bucket);
    const headObject = yield* Railway.HeadObject(bucket);
    const listObjects = yield* Railway.ListObjectsV2(bucket);
    const getObject = yield* Railway.GetObject(bucket);
    const deleteObject = yield* Railway.DeleteObject(bucket);

    const respond = (effect: Effect.Effect<unknown, unknown, RuntimeContext>) =>
      effect.pipe(
        Effect.flatMap((result) => HttpServerResponse.json({ ok: true, result })),
        Effect.catchCause((cause) =>
          HttpServerResponse.json({ ok: false, error: Cause.pretty(cause) }, { status: 500 }),
        ),
      );

    return {
      fetch: Effect.gen(function* () {
        const request = yield* HttpServerRequest;
        const url = new URL(request.url, "http://worker");
        if (url.pathname === "/bucket") {
          const key = url.searchParams.get("key") ?? "external-host/marker.txt";
          const body = "from-cloudflare-worker";
          return yield* respond(
            Effect.gen(function* () {
              yield* putObject({
                Key: key,
                Body: body,
                ContentType: "text/plain",
              });
              const head = yield* headObject({ Key: key });
              const listed = yield* listObjects({ Prefix: key });
              const got = yield* getObject({ Key: key });
              const text =
                got.Body !== undefined ? yield* Stream.mkString(Stream.decodeText(got.Body)) : "";
              yield* deleteObject({ Key: key });
              const after = yield* listObjects({ Prefix: key });
              return {
                contentLength: head.ContentLength,
                keysBefore: (listed.Contents ?? []).map((item) => item.Key),
                text,
                keysAfter: (after.Contents ?? []).map((item) => item.Key),
              };
            }),
          );
        }
        return HttpServerResponse.text("ok");
      }),
    };
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        Railway.PutObjectHttp,
        Railway.HeadObjectHttp,
        Railway.ListObjectsV2Http,
        Railway.GetObjectHttp,
        Railway.DeleteObjectHttp,
      ),
    ),
  ),
) {}

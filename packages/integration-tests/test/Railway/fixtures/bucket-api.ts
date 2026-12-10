import * as Railway from "@alchemy.run/railway";
import * as Effect from "effect/Effect";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Stream from "effect/Stream";
import { Site } from "./bindings-shared.ts";
import { BucketApi } from "./bucket-api-tag.ts";

export { BucketApi, Site };

export const BUCKET_PORT = 3000;
export const OBJECT_KEY = "alchemy-marker.txt";
export const OBJECT_BODY = "hello-from-railway";

export const Data = Railway.Bucket("Data", {
  project: Site,
});

export const Spare = Railway.Bucket("Spare", {
  project: Site,
});

/**
 * HTTP Service that puts and gets an object on a Railway bucket via
 * the S3 API. It also drives the other S3 bindings against `Data`, and the
 * put, list and delete bindings against `Spare`. Only the
 * bindings put the buckets' settings on the Service. Each route takes the
 * object key as `?key=`.
 */
export const BucketApiLive = BucketApi.make(
  {
    project: Site,
    main: import.meta.url,
    port: BUCKET_PORT,
  },
  Effect.gen(function* () {
    const putObject = yield* Railway.PutObject(Data);
    const getObject = yield* Railway.GetObject(Data);
    const headObject = yield* Railway.HeadObject(Data);
    const listObjects = yield* Railway.ListObjectsV2(Data);
    const deleteObject = yield* Railway.DeleteObject(Data);
    const putSpare = yield* Railway.PutObject(Spare);
    const listSpare = yield* Railway.ListObjectsV2(Spare);
    const deleteSpare = yield* Railway.DeleteObject(Spare);

    return {
      ping: () => Effect.succeed("pong"),
      fetch: Effect.gen(function* () {
        const request = yield* HttpServerRequest;
        const url = new URL(request.url, "http://service");
        const path = url.pathname;
        const Key = url.searchParams.get("key") ?? OBJECT_KEY;

        if (path === "/health") {
          return yield* HttpServerResponse.json({ ok: true });
        }

        if (path === "/put") {
          yield* putObject({
            Key,
            Body: OBJECT_BODY,
            ContentType: "text/plain",
          });
          return yield* HttpServerResponse.json({ ok: true, key: Key });
        }

        if (path === "/get") {
          const obj = yield* getObject({ Key });
          const text =
            obj.Body === undefined ? "" : yield* Stream.mkString(Stream.decodeText(obj.Body));
          return yield* HttpServerResponse.json({
            ok: text === OBJECT_BODY,
            text,
          });
        }

        if (path === "/head") {
          const head = yield* headObject({ Key });
          return yield* HttpServerResponse.json({ ok: true, size: head.ContentLength });
        }

        if (path === "/list") {
          const listed = yield* listObjects({ Prefix: Key });
          const keys = (listed.Contents ?? []).map((item) => item.Key);
          return yield* HttpServerResponse.json({ ok: true, keys });
        }

        if (path === "/delete") {
          yield* deleteObject({ Key });
          return yield* HttpServerResponse.json({ ok: true });
        }

        if (path === "/spare/put") {
          yield* putSpare({ Key, Body: OBJECT_BODY, ContentType: "text/plain" });
          return yield* HttpServerResponse.json({ ok: true, key: Key });
        }

        if (path === "/spare/list") {
          const listed = yield* listSpare({ Prefix: Key });
          const keys = (listed.Contents ?? []).map((item) => item.Key);
          return yield* HttpServerResponse.json({ ok: true, keys });
        }

        if (path === "/spare/delete") {
          yield* deleteSpare({ Key });
          return yield* HttpServerResponse.json({ ok: true });
        }

        return yield* HttpServerResponse.json({ ok: false }, { status: 404 });
      }).pipe(
        Effect.catch((error) =>
          HttpServerResponse.json({ ok: false, error: String(error) }, { status: 500 }),
        ),
      ),
    };
  }).pipe(
    Effect.provide([
      Railway.PutObjectHttp,
      Railway.GetObjectHttp,
      Railway.HeadObjectHttp,
      Railway.ListObjectsV2Http,
      Railway.DeleteObjectHttp,
    ]),
  ),
);

export default BucketApiLive;

import type * as S3 from "@distilled.cloud/aws/s3";
import * as Binding from "alchemy/Binding";
import type { RuntimeContext } from "alchemy/RuntimeContext";
import type * as Config from "effect/Config";
import type * as Effect from "effect/Effect";
import type { Bucket } from "./Bucket.ts";
import type { RailwayS3CredentialsMissing } from "./BucketBinding.ts";

export interface HeadObjectRequest extends Omit<S3.HeadObjectRequest, "Bucket"> {}

/**
 * Runtime binding for Railway `HeadObject` over the S3 API.
 *
 * Bind this operation to a {@link Bucket} in Service init and provide
 * {@link HeadObjectHttp}. The bucket name, endpoint and credentials reach the
 * Service as the Bucket's own variables.
 *
 * On a Railway Service or Function this writes `RAILWAY_BUCKET_<ID>_*`
 * variables onto the host; on any other host (`Cloudflare.Worker`,
 * `AWS.Lambda.Function`, `ExternalHost`) it carries the bucket's public S3
 * endpoint and keys through `RuntimeContext`, failing with
 * {@link RailwayS3CredentialsMissing} (`_tag: "Railway.S3CredentialsMissing"`)
 * when none are configured. Railway issues no runtime OIDC or workload
 * identity tokens, so this binding injects the bucket's `Redacted` S3 keys as
 * secrets.
 *
 * :::caution[The Service gets the bucket's full keys]
 * Railway issues one read-write key pair per bucket instance and has no
 * scoped keys, so binding this read operation hands the Service keys that
 * can also write and delete.
 * :::
 *
 * ### Inspecting Objects
 * **Example:** Check an Object's Metadata
 * ```typescript
 * import * as Effect from "effect/Effect";
 * import * as HttpServerResponse from "effect/http/HttpServerResponse";
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Data = Railway.Bucket("Data", { project: Site });
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url },
 *   Effect.gen(function* () {
 *     const headObject = yield* Railway.HeadObject(Data);
 *     return {
 *       fetch: Effect.gen(function* () {
 *         const head = yield* headObject({ Key: "hello.txt" });
 *         return yield* HttpServerResponse.json({ size: head.ContentLength ?? 0 });
 *       }),
 *     };
 *   }).pipe(Effect.provide(Railway.HeadObjectHttp)),
 * ) {}
 * ```
 *
 * @binding
 * @product Bucket
 */
export interface HeadObject extends Binding.Service<
  HeadObject,
  "Railway.HeadObject",
  (
    bucket: Bucket,
  ) => Effect.Effect<
    (
      request: HeadObjectRequest,
    ) => Effect.Effect<
      S3.HeadObjectOutput,
      S3.HeadObjectError | Config.ConfigError | RailwayS3CredentialsMissing,
      RuntimeContext
    >
  >
> {}

export const HeadObject = Binding.Service<HeadObject>("Railway.HeadObject");

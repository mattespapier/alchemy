import type * as S3 from "@distilled.cloud/aws/s3";
import * as Binding from "alchemy/Binding";
import type { RuntimeContext } from "alchemy/RuntimeContext";
import type * as Config from "effect/Config";
import type * as Effect from "effect/Effect";
import type { Bucket } from "./Bucket.ts";
import type { RailwayS3CredentialsMissing } from "./BucketBinding.ts";

export interface DeleteObjectRequest extends Omit<S3.DeleteObjectRequest, "Bucket"> {}

/**
 * Runtime binding for Railway `DeleteObject` over the S3 API.
 *
 * Bind this operation to a {@link Bucket} in Service init and provide
 * {@link DeleteObjectHttp}. The bucket name, endpoint and credentials reach the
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
 * ### Deleting Objects
 * **Example:** Delete an Object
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
 *     const deleteObject = yield* Railway.DeleteObject(Data);
 *     return {
 *       fetch: Effect.gen(function* () {
 *         yield* deleteObject({ Key: "hello.txt" });
 *         return yield* HttpServerResponse.json({ ok: true });
 *       }),
 *     };
 *   }).pipe(Effect.provide(Railway.DeleteObjectHttp)),
 * ) {}
 * ```
 *
 * @binding
 * @product Bucket
 */
export interface DeleteObject extends Binding.Service<
  DeleteObject,
  "Railway.DeleteObject",
  (
    bucket: Bucket,
  ) => Effect.Effect<
    (
      request: DeleteObjectRequest,
    ) => Effect.Effect<
      S3.DeleteObjectOutput,
      S3.DeleteObjectError | Config.ConfigError | RailwayS3CredentialsMissing,
      RuntimeContext
    >
  >
> {}

export const DeleteObject = Binding.Service<DeleteObject>("Railway.DeleteObject");

import type * as S3 from "@distilled.cloud/aws/s3";
import * as Binding from "alchemy/Binding";
import type { RuntimeContext } from "alchemy/RuntimeContext";
import type * as Config from "effect/Config";
import type * as Effect from "effect/Effect";
import type { Bucket } from "./Bucket.ts";
import type { RailwayS3CredentialsMissing } from "./BucketBinding.ts";

export interface PutObjectRequest extends Omit<S3.PutObjectRequest, "Bucket"> {}

/**
 * Runtime binding for Railway `PutObject` over the S3 API.
 *
 * Bind this operation to a {@link Bucket} in Service init and provide
 * {@link PutObjectHttp}. The bucket name, endpoint and credentials reach the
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
 * ### Writing Objects
 * **Example:** Put an Object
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
 *     const putObject = yield* Railway.PutObject(Data);
 *     return {
 *       fetch: Effect.gen(function* () {
 *         yield* putObject({ Key: "hello.txt", Body: "Hello, world!", ContentType: "text/plain" });
 *         return yield* HttpServerResponse.json({ ok: true });
 *       }),
 *     };
 *   }).pipe(Effect.provide(Railway.PutObjectHttp)),
 * ) {}
 * ```
 *
 * @binding
 * @product Bucket
 */
export interface PutObject extends Binding.Service<
  PutObject,
  "Railway.PutObject",
  (
    bucket: Bucket,
  ) => Effect.Effect<
    (
      request: PutObjectRequest,
    ) => Effect.Effect<
      S3.PutObjectOutput,
      S3.PutObjectError | Config.ConfigError | RailwayS3CredentialsMissing,
      RuntimeContext
    >
  >
> {}

export const PutObject = Binding.Service<PutObject>("Railway.PutObject");

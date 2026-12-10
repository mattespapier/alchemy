import { Credentials, fromCredentials } from "@distilled.cloud/aws/Credentials";
import * as AwsEndpoint from "@distilled.cloud/aws/Endpoint";
import type { RegionName } from "@distilled.cloud/aws/Region";
import * as Binding from "alchemy/Binding";
import * as Output from "alchemy/Output";
import {
  CurrentRuntimeContext,
  type RuntimeContext,
  sanitizeKey,
  unwrapRedactedMarker,
} from "alchemy/RuntimeContext";
import { isEffectOf } from "alchemy/Util/effect";
import * as Config from "effect/Config";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import type * as HttpClient from "effect/http/HttpClient";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import type { Bucket } from "./Bucket.ts";
import { isRailwayHost } from "./MountVolume.ts";

/**
 * Shared scaffolding for Railway S3 bindings.
 *
 * Railway buckets speak the S3 API over a public HTTPS endpoint. Railway
 * issues no runtime OIDC or workload identity tokens, so each binding injects
 * the bucket's `Redacted` resource-scoped S3 keys as secrets. Each
 * `{Op}Http.ts` is a thin `Layer.effect(Cap, makeRailwayS3Binding({ operation }))`
 * that:
 * - registers the bucket on a Railway host (`RAILWAY_BUCKET_<ID>_*` env vars)
 *   or in a non-Railway host's `RuntimeContext` (`Cloudflare.Worker`,
 *   `AWS.Lambda.Function`, `ExternalHost`)
 * - calls `@distilled.cloud/aws/s3` with those credentials and endpoint
 */
export class RailwayS3CredentialsMissing extends Data.TaggedError("Railway.S3CredentialsMissing")<{
  resourceName: string;
}> {
  override get message(): string {
    return `Railway bucket "${this.resourceName}" has no S3 credentials (bucket name, access key, secret key and endpoint) to bind.`;
  }
}

/** Resolved S3 endpoint and `Redacted` credentials for a bound {@link Bucket}. */
export interface RailwayS3Scope {
  /** Physical Railway S3 bucket name. */
  bucketName: string;
  /** `Redacted` S3 access key id for the bucket. */
  accessKeyId: Redacted.Redacted<string>;
  /** `Redacted` S3 secret access key for the bucket. */
  secretAccessKey: Redacted.Redacted<string>;
  /** Public S3-compatible HTTPS endpoint URL for the bucket. */
  endpoint: string;
  /** AWS SDK signing region (`"auto"` for Railway buckets). */
  region: RegionName;
}

const asPlain = (value: unknown): string | undefined => {
  if (typeof value === "string" && value.length > 0) return value;
  if (Redacted.isRedacted(value)) return value.pipe(Redacted.value, asPlain);
  return undefined;
};

const asSecret = (value: unknown): Redacted.Redacted<string> | undefined => {
  if (Redacted.isRedacted(value)) {
    const plain = Redacted.value(value);
    return typeof plain === "string" && plain.length > 0
      ? (value as Redacted.Redacted<string>)
      : undefined;
  }
  return typeof value === "string" && value.length > 0 ? Redacted.make(value) : undefined;
};

const configEnvValue = (key: string): Effect.Effect<string, Config.ConfigError> =>
  Config.String(key).pipe(Config.map(unwrapRedactedMarker), Config.withDefault(""));

const readRuntime = (key: string): Effect.Effect<unknown> =>
  CurrentRuntimeContext.pipe(
    Effect.flatMap((runtime) =>
      runtime !== undefined ? runtime.get<unknown>(key) : Effect.undefined,
    ),
  );

const readAttr = (attr: unknown): Effect.Effect<unknown> => {
  if (Output.isExpr(attr)) return Effect.undefined;
  if (isEffectOf(attr)) return attr;
  return Effect.succeed(attr);
};

const resolvePlain = (
  key: string,
  primaryAttr: unknown,
  fallbackAttr?: unknown,
): Effect.Effect<string | undefined, Config.ConfigError> =>
  Effect.gen(function* () {
    const bound = asPlain(yield* readRuntime(key));
    if (bound !== undefined) return bound;
    const primary = asPlain(yield* readAttr(primaryAttr));
    if (primary !== undefined) return primary;
    if (fallbackAttr !== undefined) {
      const fallback = asPlain(yield* readAttr(fallbackAttr));
      if (fallback !== undefined) return fallback;
    }
    return asPlain(yield* configEnvValue(key));
  });

/** Like {@link resolvePlain}, but keeps a secret wrapped from attribute/context to SDK credentials. */
const resolveSecret = (
  key: string,
  attr: unknown,
): Effect.Effect<Redacted.Redacted<string> | undefined, Config.ConfigError> =>
  Effect.gen(function* () {
    const bound = asSecret(yield* readRuntime(key));
    if (bound !== undefined) return bound;
    const fromAttr = asSecret(yield* readAttr(attr));
    if (fromAttr !== undefined) return fromAttr;
    return asSecret(yield* configEnvValue(key));
  });

/**
 * Host env keys for one bucket's S3 settings. Keys are per bucket, so two bound
 * buckets and existing `AWS_*` variables never collide. Logical ids that differ
 * only in punctuation share keys.
 */
const bucketEnvKeys = (bucket: Pick<Bucket, "LogicalId">) => {
  const prefix = `RAILWAY_BUCKET_${sanitizeKey(bucket.LogicalId).toUpperCase()}`;
  return {
    name: `${prefix}_NAME`,
    accessKeyId: `${prefix}_ACCESS_KEY_ID`,
    secretAccessKey: `${prefix}_SECRET_ACCESS_KEY`,
    endpoint: `${prefix}_ENDPOINT`,
    region: `${prefix}_REGION`,
  };
};

const resolveScope = (bucket: Bucket, keys: ReturnType<typeof bucketEnvKeys>) =>
  Effect.gen(function* () {
    const bucketName = yield* resolvePlain(keys.name, bucket.s3BucketName, bucket.name);
    const accessKeyId = yield* resolveSecret(keys.accessKeyId, bucket.accessKeyId);
    const secretAccessKey = yield* resolveSecret(keys.secretAccessKey, bucket.secretAccessKey);
    const endpoint = yield* resolvePlain(keys.endpoint, bucket.endpoint);
    const region = (yield* resolvePlain(keys.region, bucket.s3Region, bucket.region)) ?? "auto";
    if (
      bucketName === undefined ||
      accessKeyId === undefined ||
      secretAccessKey === undefined ||
      endpoint === undefined
    ) {
      return yield* new RailwayS3CredentialsMissing({
        resourceName: bucketName ?? bucket.LogicalId,
      });
    }
    return {
      bucketName,
      accessKeyId,
      secretAccessKey,
      endpoint,
      // Railway's S3-compatible region (`auto`) is not in the AWS RegionName union.
      region: region as RegionName,
    } satisfies RailwayS3Scope;
  });

const authorize = (scope: RailwayS3Scope) => ({
  bucketName: scope.bucketName,
  layer: Layer.mergeAll(
    fromCredentials(
      {
        accessKeyId: scope.accessKeyId,
        secretAccessKey: scope.secretAccessKey,
      },
      scope.region,
    ),
    AwsEndpoint.of(scope.endpoint),
    FetchHttpClient.layer,
  ),
});

export const makeRailwayS3Binding = <I extends { Bucket?: string }, A, E>(options: {
  tag: string;
  operation: (input: I) => Effect.Effect<A, E, Credentials | HttpClient.HttpClient>;
}) =>
  Effect.succeed(
    Effect.fn(function* (bucket: Bucket) {
      const keys = bucketEnvKeys(bucket);
      if (!globalThis.__ALCHEMY_RUNTIME__) {
        const host = yield* Binding.Host;
        if (isRailwayHost(host)) {
          yield* host.bind`${bucket}`({
            env: {
              [keys.name]: bucket.s3BucketName,
              [keys.accessKeyId]: bucket.accessKeyId,
              [keys.secretAccessKey]: bucket.secretAccessKey,
              [keys.endpoint]: bucket.endpoint,
              [keys.region]: bucket.s3Region,
            },
          });
        } else {
          const runtime = yield* CurrentRuntimeContext;
          if (runtime !== undefined) {
            const setField = (key: string, value: unknown) =>
              Output.isExpr(value)
                ? runtime.set(key, value)
                : value !== undefined
                  ? runtime.set(key, Output.literal(value))
                  : Effect.void;
            yield* setField(keys.name, bucket.s3BucketName ?? bucket.name);
            yield* setField(keys.accessKeyId, bucket.accessKeyId);
            yield* setField(keys.secretAccessKey, bucket.secretAccessKey);
            yield* setField(keys.endpoint, bucket.endpoint);
            yield* setField(keys.region, bucket.s3Region ?? bucket.region);
          }
        }
      }

      // A missing variable fails each call with RailwayS3CredentialsMissing, not the init.
      const authorized = resolveScope(bucket, keys).pipe(Effect.map(authorize));

      return Effect.fn(`${options.tag}(${bucket.LogicalId})`)(function* (
        request?: Omit<I, "Bucket">,
      ) {
        const s3 = yield* authorized;
        const input = { ...request, Bucket: s3.bucketName } as I;
        return yield* options.operation(input).pipe(Effect.provide(s3.layer)) as Effect.Effect<
          A,
          E,
          RuntimeContext
        >;
      });
    }),
  );

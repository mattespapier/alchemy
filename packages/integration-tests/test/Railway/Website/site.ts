import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as Schedule from "effect/Schedule";

export class HealthNotOk extends Data.TaggedError("HealthNotOk")<{
  readonly url: string;
  readonly status: number;
}> {}

/** The `/health` body of a deployed site, retried through the rollout. */
export const expectHealthy = (url: string) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    return yield* client.get(`${url}/health`).pipe(
      Effect.filterOrFail(
        (res) => res.status === 200,
        (res) => new HealthNotOk({ url, status: res.status }),
      ),
      Effect.flatMap((res) => res.text),
      Effect.retry({ schedule: Schedule.exponential("500 millis"), times: 6 }),
    );
  });

const readEdgeCaching = Query.fn((serviceId: string, environmentId: string) => ({
  edgeConfig: RailwayApi.serviceInstance({ serviceId, environmentId }).edgeConfig.pipe(
    Query.map((config) => ({
      enabled: config.enabled,
      caching: config.caching.pipe(Query.map((caching) => ({ mode: caching.mode }))),
    })),
  ),
}));

/**
 * Whether Railway's CDN caches responses for the Service instance, read from
 * Railway. Edge routing can stay enabled after caching is off, so the caching
 * mode is checked too.
 */
export const cdnCachingEnabled = (serviceId: string, environmentId: string) =>
  readEdgeCaching(serviceId, environmentId).pipe(
    Effect.map(
      ({ edgeConfig }) =>
        edgeConfig?.enabled === true &&
        edgeConfig.caching != null &&
        edgeConfig.caching.mode.toLowerCase() !== "off",
    ),
  );

export class NoCdnCacheHeader extends Data.TaggedError("NoCdnCacheHeader")<{
  readonly url: string;
}> {}

/**
 * The `x-cache` header (`HIT`, `STALE`, `MISS` or `DYNAMIC`) Railway's CDN
 * adds to every GET it handles for a domain with caching on, retried while the
 * edge config propagates. https://docs.railway.com/networking/cdn
 */
export const cdnCacheHeader = (url: string) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    return yield* client.get(url).pipe(
      Effect.flatMap((res) => {
        const value = res.headers["x-cache"];
        return value === undefined
          ? Effect.fail(new NoCdnCacheHeader({ url }))
          : Effect.succeed(value.toUpperCase());
      }),
      // Railway CDN edge config propagation for x-cache takes up to ~45s after deploy.
      Effect.retry({
        while: (error) => error._tag === "NoCdnCacheHeader",
        schedule: Schedule.spaced("5 seconds"),
        times: 10,
      }),
    );
  });

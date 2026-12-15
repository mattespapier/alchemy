import { Query } from "@distilled.cloud/core/query";
import { Railway } from "@distilled.cloud/railway";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { withEnvironmentConfigLock } from "../transient.ts";
import {
  decodeServiceConfigSlice,
  syncEnvironmentConfigSlice,
  type KnownEnvironmentConfig,
  type ServiceConfigTarget,
} from "./environmentPatch.ts";

/**
 * Railway Website configuration (`services[id].website` in environment config).
 * Setting `website` enables Railway Website hosting (`kind: "WEBSITE"`) so
 * builds can publish a static asset release directly to Railway's edge without
 * running a container.
 */
export interface ServiceWebsiteConfig {
  /**
   * Directory the Website's static files are served from, relative to the app
   * (for example `"dist"` or `"build/client"`), `false` to run a server instead
   * of serving static files, or `null` to clear the override so the build
   * detects the output directory automatically.
   */
  readonly static?: string | false | null;
  /**
   * File inside the static output directory served for paths that match no file
   * (for example `"index.html"` for a single-page app), or `null` to clear the
   * fallback so unmatched paths return 404.
   */
  readonly fallback?: string | null;
}

/** Observed Railway Website configuration (`services[id].website`). */
export interface ObservedServiceWebsite {
  /** Static output directory relative to the app, or `false` when running a server. */
  readonly static?: string | false;
  /** Fallback file inside the output directory served for unmatched paths. */
  readonly fallback?: string;
}

/** Patch payload written to `services[id]` for `website` in Railway environment config. */
export interface ServiceWebsitePatch {
  /** Website config fields to merge, or `null` to clear `services[id].website`. */
  readonly website: {
    readonly static?: string | false | null;
    readonly fallback?: string | null;
  } | null;
}

/** `website` had an invalid `static`/`fallback` path or was set on an image-backed service. */
export class ServiceWebsiteInvalid extends Data.TaggedError("Railway.ServiceWebsiteInvalid")<{
  readonly reason: string;
}> {
  override get message() {
    return `Invalid Railway service website configuration: ${this.reason}`;
  }
}

/** Railway did not reflect the requested `website` configuration before the settle window ended. */
export class ServiceWebsiteNotApplied extends Data.TaggedError("Railway.ServiceWebsiteNotApplied")<{
  readonly serviceId: string;
  readonly environmentId: string;
  readonly website: ServiceWebsiteConfig | null;
  readonly observed: ObservedServiceWebsite | undefined;
}> {
  override get message() {
    return `Railway service ${this.serviceId} website config is ${JSON.stringify(this.observed ?? null)} after requesting ${JSON.stringify(this.website)}`;
  }
}

/** The slice of one service's config that holds `website`. */
const ServiceWebsiteSlice = Schema.NullishOr(
  Schema.Struct({
    website: Schema.Struct({
      static: Schema.Union([Schema.String, Schema.Literal(false)]).pipe(
        Schema.NullOr,
        Schema.optional,
      ),
      fallback: Schema.String.pipe(Schema.NullOr, Schema.optional),
    }).pipe(Schema.NullOr, Schema.optional),
  }),
);

const normalizeRelativeSegments = (raw: string): string => {
  const parts = raw.split("/");
  const stack: string[] = [];
  for (const part of parts) {
    if (part.length === 0 || part === ".") continue;
    if (part === "..") {
      if (stack.length > 0 && stack[stack.length - 1] !== "..") {
        stack.pop();
      } else {
        stack.push("..");
      }
    } else {
      stack.push(part);
    }
  }
  return stack.length === 0 ? "." : stack.join("/");
};

const validateRelativeSitePath = (
  field: "static" | "fallback",
  value: string,
): Effect.Effect<void, ServiceWebsiteInvalid> => {
  if (value.trim().length === 0) {
    return Effect.fail(
      new ServiceWebsiteInvalid({
        reason:
          field === "static"
            ? 'website.static must be a non-empty directory inside the app, such as "dist" or "build/client"'
            : 'website.fallback must be a non-empty file path inside the output directory, such as "index.html"',
      }),
    );
  }
  if (value.startsWith("/") || value.startsWith("\\")) {
    return Effect.fail(
      new ServiceWebsiteInvalid({
        reason:
          field === "static"
            ? `website.static must be a directory inside the app, such as "dist" or "build/client", got ${JSON.stringify(value)}`
            : `website.fallback must be a relative file path inside the output directory, such as "index.html", got ${JSON.stringify(value)}`,
      }),
    );
  }
  const normalized = normalizeRelativeSegments(value.replaceAll("\\", "/"));
  if (normalized === ".") {
    return Effect.fail(
      new ServiceWebsiteInvalid({
        reason:
          field === "static"
            ? `website.static must name the directory the build writes the site to, not the whole app (${JSON.stringify(value)})`
            : `website.fallback must name a file inside the output directory, got ${JSON.stringify(value)}`,
      }),
    );
  }
  if (normalized === ".." || normalized.startsWith("../")) {
    return Effect.fail(
      new ServiceWebsiteInvalid({
        reason:
          field === "static"
            ? `website.static must stay inside the app directory, got ${JSON.stringify(value)}`
            : `website.fallback must stay inside the output directory, got ${JSON.stringify(value)}`,
      }),
    );
  }
  return Effect.void;
};

/** Validate `website` before creating or modifying cloud resources. */
export const validateServiceWebsite = (
  website: ServiceWebsiteConfig | null | undefined,
  options?: { readonly imageSource?: boolean },
): Effect.Effect<ServiceWebsiteConfig | null | undefined, ServiceWebsiteInvalid> =>
  Effect.gen(function* () {
    if (website === undefined || website === null) {
      return website;
    }
    if (options?.imageSource === true) {
      return yield* new ServiceWebsiteInvalid({
        reason:
          "website cannot be used on an image-backed service; Railway Websites must build from context, repo, or main, not image",
      });
    }
    if (typeof website.static === "string") {
      yield* validateRelativeSitePath("static", website.static);
    }
    if (typeof website.fallback === "string") {
      yield* validateRelativeSitePath("fallback", website.fallback);
    }
    return website;
  });

const extractWebsite = (
  decoded: typeof ServiceWebsiteSlice.Type | undefined,
): ObservedServiceWebsite | undefined => {
  const website = decoded?.website;
  if (website == null) return undefined;
  const staticVal = website.static === null ? undefined : website.static;
  const fallback = website.fallback === null ? undefined : website.fallback;
  if (staticVal === undefined && fallback === undefined) return undefined;
  return {
    ...(staticVal !== undefined ? { static: staticVal } : {}),
    ...(fallback !== undefined ? { fallback } : {}),
  };
};

/**
 * `services[serviceId].website` inside an environment config, or `undefined`
 * when Railway has no website config stored. Fails with a `SchemaError` when
 * the config envelope or this service's slice does not match the expected
 * shape; unrelated sibling services are ignored.
 */
export const serviceWebsite = (config: unknown, serviceId: string) =>
  decodeServiceConfigSlice(config, serviceId, ServiceWebsiteSlice).pipe(
    Effect.map((decoded): ObservedServiceWebsite | undefined => extractWebsite(decoded)),
  );

/**
 * Patch for `services[id].website` covering only fields in `desired` that
 * differ from `observed`, or `undefined` when they already match. Omitted
 * fields are left alone; `null` clears either a single field or the entire
 * `website` object.
 */
export const websitePatch = (
  desired: ServiceWebsiteConfig | null,
  observed: ObservedServiceWebsite | undefined,
): ServiceWebsitePatch | undefined => {
  if (desired === null) {
    return observed !== undefined ? { website: null } : undefined;
  }
  const staticPatch =
    desired.static === undefined
      ? undefined
      : desired.static === null
        ? observed?.static !== undefined
          ? { static: null }
          : undefined
        : observed?.static !== desired.static
          ? { static: desired.static }
          : undefined;
  const fallbackPatch =
    desired.fallback === undefined
      ? undefined
      : desired.fallback === null
        ? observed?.fallback !== undefined
          ? { fallback: null }
          : undefined
        : observed?.fallback !== desired.fallback
          ? { fallback: desired.fallback }
          : undefined;
  const website = {
    ...staticPatch,
    ...fallbackPatch,
  };
  return Object.keys(website).length > 0 ? { website } : undefined;
};

/** Whether a deployment's `meta` reports a static Website release (0 containers). */
export const isStaticWebsiteMeta = (meta: unknown): boolean => {
  if (meta === null || typeof meta !== "object" || Array.isArray(meta)) return false;
  const website = (meta as Record<string, unknown>).website;
  if (website === null || typeof website !== "object" || Array.isArray(website)) return false;
  return (website as Record<string, unknown>).runtime === "static";
};

const readServiceKind = Query.fn((id: string) => ({
  kind: Railway.service({ id }).kind,
}));

const serviceKindUpdate = Query.fn((input: { serviceId: string; kind: "WEBSITE" }) =>
  Railway.serviceKindUpdate({ input }),
);

/**
 * Upgrade an ordinary Railway service to `kind: "WEBSITE"` in place, preserving
 * its `serviceId` and existing domains. Returns `true` when the kind changed.
 * Never attempts to downgrade a `WEBSITE` service back to `null` (Railway
 * rejects downgrades).
 */
export const ensureServiceKindWebsite = Effect.fn(function* (input: {
  readonly environmentId: string;
  readonly serviceId: string;
}) {
  const { kind } = yield* readServiceKind(input.serviceId);
  if (kind === "WEBSITE") return false;
  yield* withEnvironmentConfigLock(
    input.environmentId,
    serviceKindUpdate({ serviceId: input.serviceId, kind: "WEBSITE" }),
  );
  return true;
});

/**
 * Converge `services[serviceId].website` through `environmentPatchCommit` with
 * `skipDeploys: true` (so the caller owns a single tracked upload or deploy)
 * and wait up to 45 seconds for the eventually consistent environment config
 * readback to reflect the change.
 */
export const syncServiceWebsite = Effect.fn(function* (
  input: ServiceConfigTarget & {
    readonly website: ServiceWebsiteConfig | null | undefined;
    readonly knownConfig?: KnownEnvironmentConfig;
  },
) {
  const desired = yield* validateServiceWebsite(input.website);
  if (desired === undefined) {
    return { changed: false, knownConfig: input.knownConfig };
  }
  return yield* syncEnvironmentConfigSlice({
    target: input,
    knownConfig: input.knownConfig,
    decode: serviceWebsite,
    onNotFound: () => undefined as ObservedServiceWebsite | undefined,
    buildPatch: (observed) => {
      const patch = websitePatch(desired, observed);
      if (patch === undefined) return undefined;
      return {
        commitMessage:
          desired === null
            ? "Clear Railway service website configuration"
            : "Set Railway service website configuration",
        patch: { services: { [input.serviceId]: patch } },
        skipDeploys: true,
      };
    },
    onTimeout: (observed) =>
      new ServiceWebsiteNotApplied({
        serviceId: input.serviceId,
        environmentId: input.environmentId,
        website: desired,
        observed,
      }),
  });
});

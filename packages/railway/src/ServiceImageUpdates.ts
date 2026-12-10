import * as Arr from "effect/Array";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Equivalence from "effect/Equivalence";
import * as Option from "effect/Option";
import * as Order from "effect/Order";
import * as Schema from "effect/Schema";
import {
  decodeServiceConfigSlice,
  readEnvironmentConfigSlice,
  syncEnvironmentConfigSlice,
  type KnownEnvironmentConfig,
  type ServiceConfigTarget,
} from "./internal/environmentPatch.ts";

/**
 * What an image service takes when Railway finds a newer image.
 * `disabled` takes nothing, `patch` takes patch bumps of a semver tag,
 * `minor` takes minor and patch bumps.
 */
export const ImageUpdateType = Schema.Literals(["disabled", "patch", "minor"]);
export type ImageUpdateType = typeof ImageUpdateType.Type;

/**
 * How Railway compares tags. `semver` follows version tags; `sha` follows
 * the digest behind a mutable tag such as `latest`.
 */
export const ImageUpdateTagMode = Schema.Literals(["semver", "sha"]);
export type ImageUpdateTagMode = typeof ImageUpdateTagMode.Type;

const Hour = Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 24 }));

/**
 * One weekly UTC window in which Railway may apply an image update.
 * `day` is the UTC weekday, `0` (Sunday) through `6` (Saturday).
 * `startHour` (inclusive, `0`-`23`) is before `endHour` (exclusive,
 * `1`-`24`). A window cannot cross midnight: use two windows on
 * consecutive days.
 */
export const ImageUpdateWindow = Schema.Struct({
  day: Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 6 })),
  startHour: Hour,
  endHour: Hour,
}).check(
  Schema.makeFilter(
    (window: { readonly startHour: number; readonly endHour: number }) =>
      window.startHour < window.endHour || "startHour must be before endHour",
  ),
);
export type ImageUpdateWindow = typeof ImageUpdateWindow.Type;

/** `source.autoUpdates` as Alchemy writes it. */
export const ImageUpdates = Schema.Struct({
  type: ImageUpdateType,
  tagMode: ImageUpdateTagMode.pipe(Schema.optional),
  schedule: ImageUpdateWindow.pipe(Schema.Array, Schema.optional),
});
export type ImageUpdates = typeof ImageUpdates.Type;

/**
 * `source.autoUpdates` as Railway reports it. Values are not narrowed: a
 * policy set in the dashboard may use a value Alchemy does not know, and
 * that compares as different from the desired one.
 */
const ObservedImageUpdates = Schema.Struct({
  type: Schema.String.pipe(Schema.NullOr, Schema.optional),
  tagMode: Schema.String.pipe(Schema.NullOr, Schema.optional),
  schedule: Schema.Array(
    Schema.Struct({ day: Schema.Number, startHour: Schema.Number, endHour: Schema.Number }),
  ).pipe(Schema.NullOr, Schema.optional),
});
export type ObservedImageUpdates = typeof ObservedImageUpdates.Type;

/** The slice of one service's config that holds `source.autoUpdates`. */
export const ServiceImageUpdatesConfig = Schema.NullishOr(
  Schema.Struct({
    source: Schema.Struct({
      autoUpdates: ObservedImageUpdates.pipe(Schema.NullOr, Schema.optional),
    }).pipe(Schema.NullOr, Schema.optional),
  }),
);

/** The `imageUpdates` policy configuration is invalid for Railway. */
export class ServiceImageUpdatesInvalid extends Data.TaggedError(
  "Railway.ServiceImageUpdatesInvalid",
)<{ message: string }> {}

/** Railway did not apply the requested `imageUpdates` policy before the settle window ended. */
export class ServiceImageUpdatesNotApplied extends Data.TaggedError(
  "Railway.ServiceImageUpdatesNotApplied",
)<{
  serviceId: string;
  environmentId: string;
  observed: ObservedImageUpdates;
}> {
  override get message() {
    return `Railway service ${this.serviceId} did not report the requested image update policy after it was written (observed ${JSON.stringify(this.observed)}). Railway supports image auto-updates only for Docker Hub and GHCR images.`;
  }
}

/** `desired` as a policy Railway accepts, or a typed failure saying why not. */
export const validateImageUpdates = (desired: unknown) =>
  Schema.decodeUnknownEffect(ImageUpdates)(desired).pipe(
    Effect.mapError(
      (error) =>
        new ServiceImageUpdatesInvalid({
          message: `Railway \`imageUpdates\` is not a policy Railway accepts: ${error.message}`,
        }),
    ),
  );

/**
 * `source.autoUpdates` for `serviceId` inside an environment config. Empty
 * when Railway has none. Fails with a `SchemaError` when the config envelope
 * or this service's slice does not have the expected shape; unrelated sibling
 * services are ignored.
 */
export const serviceImageUpdates = (config: unknown, serviceId: string) =>
  decodeServiceConfigSlice(config, serviceId, ServiceImageUpdatesConfig).pipe(
    Effect.map((service): ObservedImageUpdates => service?.source?.autoUpdates ?? {}),
  );

type Window = { readonly day: number; readonly startHour: number; readonly endHour: number };

const windowOrder: Order.Order<Window> = Order.Struct({
  day: Order.Number,
  startHour: Order.Number,
  endHour: Order.Number,
});

/** Same windows, in any order. */
const sameSchedule: Equivalence.Equivalence<ReadonlyArray<Window>> = Equivalence.mapInput(
  Equivalence.Array(
    Equivalence.Struct({
      day: Equivalence.Number,
      startHour: Equivalence.Number,
      endHour: Equivalence.Number,
    }),
  ),
  (windows: ReadonlyArray<Window>) => Arr.sort(windows, windowOrder),
);

/**
 * Canonical `Service["Attributes"].imageUpdates` value: `undefined` when
 * Railway has stored no auto-update policy, otherwise non-null fields with
 * `schedule` sorted in canonical weekday/hour order so reordered windows do
 * not report false drift.
 */
export const normalizeObservedImageUpdates = (
  observed: ObservedImageUpdates | undefined,
): ObservedImageUpdates | undefined => {
  if (observed === undefined) return undefined;
  const type = observed.type ?? undefined;
  const tagMode = observed.tagMode ?? undefined;
  const schedule = observed.schedule != null ? Arr.sort(observed.schedule, windowOrder) : undefined;
  if (type === undefined && tagMode === undefined && schedule === undefined) {
    return undefined;
  }
  return {
    ...(type !== undefined ? { type } : {}),
    ...(tagMode !== undefined ? { tagMode } : {}),
    ...(schedule !== undefined ? { schedule } : {}),
  };
};

interface ParsedSemverImage {
  readonly repo: string;
  readonly major: number;
  readonly minor: number | undefined;
  readonly patch: number | undefined;
}

const SEMVER_TAG = /^v?(\d+)(?:\.(\d+)(?:\.(\d+))?)?$/;

const DOCKER_HUB_PREFIX = /^(docker\.io|index\.docker\.io|registry-1\.docker\.io)\//;

const canonicalImageRepo = (rawRepo: string): string => {
  const stripped = rawRepo.replace(DOCKER_HUB_PREFIX, "");
  if (stripped !== rawRepo) {
    return stripped.includes("/") ? `docker.io/${stripped}` : `docker.io/library/${stripped}`;
  }
  const parts = rawRepo.split("/");
  if (parts.length === 1) return `docker.io/library/${rawRepo}`;
  const first = parts[0]!;
  if (!first.includes(".") && !first.includes(":") && first !== "localhost") {
    return `docker.io/${rawRepo}`;
  }
  return rawRepo;
};

const parseSemverImage = (image: string): ParsedSemverImage | undefined => {
  if (image.includes("@")) return undefined;
  const lastSlash = image.lastIndexOf("/");
  const lastColon = image.lastIndexOf(":");
  if (lastColon <= lastSlash) return undefined;
  const rawRepo = image.slice(0, lastColon);
  const tag = image.slice(lastColon + 1);
  const match = SEMVER_TAG.exec(tag);
  if (match === null) return undefined;
  return {
    repo: canonicalImageRepo(rawRepo),
    major: Number(match[1]),
    minor: match[2] !== undefined ? Number(match[2]) : undefined,
    patch: match[3] !== undefined ? Number(match[3]) : undefined,
  };
};

/**
 * Whether `observed` and `desired` name semver tags of the same canonical
 * repository, used as a fast check before fetching an omitted policy.
 */
export const mayBeAutoUpdatedImage = (
  observed: string | null | undefined,
  desired: string,
): boolean => {
  if (observed == null) return false;
  const obs = parseSemverImage(observed);
  const des = parseSemverImage(desired);
  return obs !== undefined && des !== undefined && obs.repo === des.repo && obs.major === des.major;
};

/**
 * Whether `observed` is a forward semver tag of the same image repository
 * permitted by `policy` (`patch` or `minor` in `semver` tag mode). Prevents
 * `read` and `reconcile` from reverting tags bumped by Railway's image
 * auto-updater.
 */
export const isAutoUpdatedImage = (
  observed: string | null | undefined,
  desired: string,
  policy: ObservedImageUpdates | undefined,
): boolean => {
  if (observed == null || observed.length === 0) return false;
  if (policy?.type !== "patch" && policy?.type !== "minor") return false;
  if (policy.tagMode != null && policy.tagMode !== "semver") return false;
  const obs = parseSemverImage(observed);
  const des = parseSemverImage(desired);
  if (obs === undefined || des === undefined) return false;
  if (obs.repo !== des.repo || obs.major !== des.major) return false;
  if (
    (des.minor !== undefined && obs.minor === undefined) ||
    (des.patch !== undefined && obs.patch === undefined)
  ) {
    return false;
  }
  const obsMinor = obs.minor ?? 0;
  const desMinor = des.minor ?? 0;
  const obsPatch = obs.patch ?? 0;
  const desPatch = des.patch ?? 0;
  if (obsMinor < desMinor || (obsMinor === desMinor && obsPatch < desPatch)) {
    return false;
  }
  if (policy.type === "patch" && des.minor !== undefined) {
    return obsMinor === desMinor;
  }
  return true;
};

/**
 * The fields of `desired` that differ from `observed`, or `None` when
 * Railway already has them. A field left out of `desired` is not touched,
 * and a missing schedule counts as an empty one (any time).
 */
export const imageUpdatesPatch = (
  desired: ImageUpdates,
  observed: ObservedImageUpdates,
): Option.Option<{
  type?: ImageUpdateType;
  tagMode?: ImageUpdateTagMode;
  schedule?: Array<ImageUpdateWindow>;
}> => {
  const typeChanged = desired.type !== observed.type;
  const tagModeChanged = desired.tagMode !== undefined && desired.tagMode !== observed.tagMode;
  const scheduleChanged =
    desired.schedule !== undefined && !sameSchedule(desired.schedule, observed.schedule ?? []);
  if (!typeChanged && !tagModeChanged && !scheduleChanged) return Option.none();
  return Option.some({
    ...(typeChanged ? { type: desired.type } : {}),
    ...(tagModeChanged ? { tagMode: desired.tagMode } : {}),
    ...(scheduleChanged ? { schedule: [...(desired.schedule ?? [])] } : {}),
  });
};

/**
 * `source.autoUpdates` reported by the environment config, without writing,
 * normalized with nulls stripped and the schedule sorted so window order never
 * reads as a change. `undefined` when Railway has no policy or the config
 * cannot be read.
 */
export const readServiceImageUpdates = (target: ServiceConfigTarget) =>
  target.environmentId.length === 0 || target.serviceId.length === 0
    ? Effect.succeed(undefined)
    : readEnvironmentConfigSlice(target, serviceImageUpdates).pipe(
        Effect.map((row) => normalizeObservedImageUpdates(row.observed)),
        Effect.catchTag(["RailwayNotFound", "SchemaError"], () => Effect.succeed(undefined)),
      );

/**
 * Converge `source.autoUpdates` to `desired` through
 * `environmentPatchCommit`, the write Railway's own IaC makes. Only fields
 * that differ are written, nothing is written when Railway already has the
 * policy, omitting `desired` leaves the policy alone, and the commit skips
 * deploys: an update policy is not a reason to redeploy. Waits up to 45
 * seconds until the environment config reports the policy, and fails if it
 * never does.
 */
export const syncServiceImageUpdates = Effect.fn(function* (
  // Validated with `validateImageUpdates` before any cloud call.
  input: ServiceConfigTarget & {
    readonly desired: ImageUpdates | undefined;
    readonly knownConfig?: KnownEnvironmentConfig;
  },
) {
  const desired = input.desired;
  if (desired === undefined) {
    return { changed: false, knownConfig: input.knownConfig };
  }
  return yield* syncEnvironmentConfigSlice({
    target: input,
    knownConfig: input.knownConfig,
    decode: serviceImageUpdates,
    buildPatch: (observed) =>
      Option.match(imageUpdatesPatch(desired, observed), {
        onNone: () => undefined,
        onSome: (autoUpdates) => ({
          commitMessage: "Set Railway image update policy",
          patch: { services: { [input.serviceId]: { source: { autoUpdates } } } },
          skipDeploys: true,
        }),
      }),
    onTimeout: (observed) =>
      new ServiceImageUpdatesNotApplied({
        serviceId: input.serviceId,
        environmentId: input.environmentId,
        observed,
      }),
  });
});

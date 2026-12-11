import type { EnvironmentConfig, RailwayNotFound } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import { environmentPatchCommit, readEnvironmentConfig } from "../GraphQL.ts";
import { withEnvironmentConfigLock } from "../transient.ts";

const BucketInstanceConfigSchema = Schema.Struct({
  region: Schema.String.pipe(Schema.NullOr, Schema.optional),
  isDeleted: Schema.Boolean.pipe(Schema.NullOr, Schema.optional),
  isCreated: Schema.Boolean.pipe(Schema.NullOr, Schema.optional),
});

const EnvironmentConfigSlice = Schema.Struct({
  buckets: Schema.Record(Schema.String, BucketInstanceConfigSchema.pipe(Schema.NullOr)).pipe(
    Schema.NullOr,
    Schema.optional,
  ),
});

export type BucketInstanceConfig = typeof BucketInstanceConfigSchema.Type;

export type EnvironmentConfigShape = typeof EnvironmentConfigSlice.Type;

const decodeEnvironmentConfig = Schema.decodeUnknownOption(EnvironmentConfigSlice);

export const parseEnvironmentConfig = (value: unknown): EnvironmentConfigShape =>
  Option.getOrElse(decodeEnvironmentConfig(value), () => ({}));

export const EnvironmentServicesEnvelope = Schema.NullishOr(
  Schema.Struct({
    services: Schema.Record(Schema.String, Schema.Unknown).pipe(Schema.NullOr, Schema.optional),
  }),
);

/**
 * Decode only `config.services[serviceId]` against `schema` so an unrelated
 * sibling service with an unexpected shape in the same environment cannot fail
 * decoding this service's slice.
 */
export const decodeServiceConfigSlice = <A, I>(
  config: unknown,
  serviceId: string,
  schema: Schema.Codec<A, I, never, never>,
): Effect.Effect<A | undefined, Schema.SchemaError> =>
  Schema.decodeUnknownEffect(EnvironmentServicesEnvelope)(config).pipe(
    Effect.flatMap((decoded) => {
      const entry = decoded?.services?.[serviceId];
      if (entry == null) return Effect.succeed(undefined);
      return Schema.decodeUnknownEffect(schema)(entry);
    }),
  );

export interface ServiceConfigTarget {
  readonly environmentId: string;
  readonly projectId: string;
  readonly serviceId: string;
}

export interface KnownEnvironmentConfig {
  readonly config: EnvironmentConfig | undefined;
}

interface ObservedConfigSlice<Observed> {
  readonly observed: Observed;
  readonly config: EnvironmentConfig | undefined;
}

interface EnvironmentSlicePatch {
  readonly commitMessage: string;
  readonly patch: EnvironmentConfig | Record<string, unknown>;
  readonly skipDeploys?: boolean;
}

export const CONFIG_SLICE_SETTLE_SCHEDULE = Schedule.spaced("3 seconds");
const CONFIG_SLICE_SETTLE_REPEATS = 15;

/**
 * Read an environment's config and decode a single service's slice from it.
 * When `onNotFound` is provided, `RailwayNotFound` maps to
 * `{ observed: onNotFound(), config: undefined }`.
 */
export function readEnvironmentConfigSlice<Observed, DecodeE>(
  target: ServiceConfigTarget,
  decode: (config: unknown, serviceId: string) => Effect.Effect<Observed, DecodeE>,
): Effect.Effect<
  ObservedConfigSlice<Observed>,
  DecodeE | Effect.Error<ReturnType<typeof readEnvironmentConfig>>,
  Effect.Services<ReturnType<typeof readEnvironmentConfig>>
>;
export function readEnvironmentConfigSlice<Observed, DecodeE>(
  target: ServiceConfigTarget,
  decode: (config: unknown, serviceId: string) => Effect.Effect<Observed, DecodeE>,
  onNotFound: () => Observed,
): Effect.Effect<
  ObservedConfigSlice<Observed>,
  DecodeE | Exclude<Effect.Error<ReturnType<typeof readEnvironmentConfig>>, RailwayNotFound>,
  Effect.Services<ReturnType<typeof readEnvironmentConfig>>
>;
export function readEnvironmentConfigSlice<Observed, DecodeE>(
  target: ServiceConfigTarget,
  decode: (config: unknown, serviceId: string) => Effect.Effect<Observed, DecodeE>,
  onNotFound?: () => Observed,
) {
  const base = readEnvironmentConfig({
    id: target.environmentId,
    projectId: target.projectId,
  }).pipe(
    Effect.flatMap((environment) =>
      decode(environment.config, target.serviceId).pipe(
        Effect.map((observed): ObservedConfigSlice<Observed> => ({
          observed,
          config: environment.config,
        })),
      ),
    ),
  );
  if (onNotFound === undefined) return base;
  return base.pipe(
    Effect.catchTag("RailwayNotFound", () =>
      Effect.succeed<ObservedConfigSlice<Observed>>({
        observed: onNotFound(),
        config: undefined,
      }),
    ),
  );
}

/**
 * Poll `read` on the shared 3s x 15 settle window until `isSettled` holds,
 * failing with `onTimeout` when the window ends without converging.
 */
export const waitForEnvironmentConfigSlice = <Observed, ReadE, ReadR, TimeoutE>(input: {
  readonly read: Effect.Effect<ObservedConfigSlice<Observed>, ReadE, ReadR>;
  readonly isSettled: (observed: Observed) => boolean;
  readonly onTimeout: (observed: Observed) => TimeoutE;
}) =>
  input.read.pipe(
    Effect.repeat({
      until: (row) => input.isSettled(row.observed),
      schedule: CONFIG_SLICE_SETTLE_SCHEDULE,
      times: CONFIG_SLICE_SETTLE_REPEATS,
    }),
    Effect.filterOrFail(
      (row) => input.isSettled(row.observed),
      (row) => input.onTimeout(row.observed),
    ),
  );

/**
 * Converge one service slice inside an environment's `config`:
 * 1. Short-circuit from `knownConfig` only when `knownConfig.config !== undefined`.
 * 2. Under `withEnvironmentConfigLock`, re-read and commit `buildPatch(observed)` if needed.
 * 3. Poll until `buildPatch(observed) === undefined`.
 */
export const syncEnvironmentConfigSlice = <Observed, DecodeE, TimeoutE>(input: {
  readonly target: ServiceConfigTarget;
  readonly knownConfig?: KnownEnvironmentConfig;
  readonly decode: (config: unknown, serviceId: string) => Effect.Effect<Observed, DecodeE>;
  readonly onNotFound?: () => Observed;
  readonly buildPatch: (observed: Observed) => EnvironmentSlicePatch | undefined;
  readonly onTimeout: (observed: Observed) => TimeoutE;
}) =>
  Effect.gen(function* () {
    if (input.knownConfig !== undefined && input.knownConfig.config !== undefined) {
      const observed = yield* input.decode(input.knownConfig.config, input.target.serviceId);
      if (input.buildPatch(observed) === undefined) {
        return {
          changed: false,
          knownConfig: input.knownConfig,
        };
      }
    }

    const readSlice =
      input.onNotFound !== undefined
        ? readEnvironmentConfigSlice(input.target, input.decode, input.onNotFound)
        : readEnvironmentConfigSlice(input.target, input.decode);

    type PatchOutcome =
      | {
          readonly committed: false;
          readonly config: EnvironmentConfig | undefined;
        }
      | { readonly committed: true };

    const outcome = yield* withEnvironmentConfigLock(
      input.target.environmentId,
      readSlice.pipe(
        Effect.flatMap(({ observed, config }) => {
          const built = input.buildPatch(observed);
          if (built === undefined) {
            return Effect.succeed<PatchOutcome>({ committed: false, config });
          }
          return environmentPatchCommit({
            environmentId: input.target.environmentId,
            commitMessage: built.commitMessage,
            patch: built.patch,
            ...(built.skipDeploys !== undefined ? { skipDeploys: built.skipDeploys } : {}),
          }).pipe(Effect.as<PatchOutcome>({ committed: true }));
        }),
      ),
    );

    if (!outcome.committed) {
      return {
        changed: false,
        knownConfig: { config: outcome.config },
      };
    }

    const settled = yield* waitForEnvironmentConfigSlice({
      read: readSlice,
      isSettled: (observed) => input.buildPatch(observed) === undefined,
      onTimeout: input.onTimeout,
    });
    return {
      changed: true,
      knownConfig: { config: settled.config },
    };
  });

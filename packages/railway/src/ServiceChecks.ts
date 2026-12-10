import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import {
  decodeServiceConfigSlice,
  readEnvironmentConfigSlice,
  syncEnvironmentConfigSlice,
  type KnownEnvironmentConfig,
  type ServiceConfigTarget,
} from "./internal/environmentPatch.ts";

/** Railway did not reflect the requested `waitForChecks` setting before the settle window ended. */
export class ServiceWaitForChecksNotApplied extends Data.TaggedError(
  "Railway.ServiceWaitForChecksNotApplied",
)<{
  serviceId: string;
  environmentId: string;
  desired: boolean;
}> {
  override get message() {
    return `Railway service ${this.serviceId} did not report source.checkSuites ${this.desired} after it was written`;
  }
}

/** The slice of one service's config that holds `source.checkSuites`. */
const ServiceCheckSuitesConfig = Schema.NullishOr(
  Schema.Struct({
    source: Schema.Struct({
      checkSuites: Schema.Boolean.pipe(Schema.NullOr, Schema.optional),
    }).pipe(Schema.NullOr, Schema.optional),
  }),
);

/**
 * `source.checkSuites` ("Wait for CI") for `serviceId` inside an
 * environment config. Railway omits it while it is off, so an absent key
 * reads as `false`. Fails with a `SchemaError` when the config envelope or
 * this service's slice does not have the expected shape; unrelated sibling
 * services are ignored.
 */
export const serviceCheckSuites = (config: unknown, serviceId: string) =>
  decodeServiceConfigSlice(config, serviceId, ServiceCheckSuitesConfig).pipe(
    Effect.map((service) => service?.source?.checkSuites === true),
  );

/**
 * "Wait for CI" reported by the environment config, without writing.
 * `undefined` when the service or its config cannot be read.
 */
export const readServiceCheckSuites = (target: ServiceConfigTarget) =>
  target.environmentId.length === 0 || target.serviceId.length === 0
    ? Effect.succeed(undefined)
    : readEnvironmentConfigSlice(target, serviceCheckSuites).pipe(
        Effect.map((row) => row.observed),
        Effect.catchTag(["RailwayNotFound", "SchemaError"], () => Effect.succeed(undefined)),
      );

/**
 * Converge "Wait for CI" on a GitHub-sourced service. Railway's own IaC and
 * CLI write `source.checkSuites` in the environment config, so this reads
 * that config, patches only when it differs from `waitForChecks`, and waits
 * up to 45 seconds until the config reports the new value. Omitting
 * `waitForChecks` leaves the setting alone.
 */
export const syncCheckSuites = Effect.fn(function* (
  input: ServiceConfigTarget & {
    readonly waitForChecks: boolean | undefined;
    readonly knownConfig?: KnownEnvironmentConfig;
  },
) {
  const desired = input.waitForChecks;
  if (desired === undefined) return { changed: false, knownConfig: input.knownConfig };
  return yield* syncEnvironmentConfigSlice({
    target: input,
    knownConfig: input.knownConfig,
    decode: serviceCheckSuites,
    buildPatch: (observed) =>
      observed === desired
        ? undefined
        : {
            commitMessage: `Set Railway service wait for CI to ${desired}`,
            patch: { services: { [input.serviceId]: { source: { checkSuites: desired } } } },
            // This setting gates later deploys; flipping it must not start one.
            skipDeploys: true,
          },
    onTimeout: () =>
      new ServiceWaitForChecksNotApplied({
        serviceId: input.serviceId,
        environmentId: input.environmentId,
        desired,
      }),
  });
});

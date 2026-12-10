import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import {
  decodeServiceConfigSlice,
  readEnvironmentConfigSlice,
  syncEnvironmentConfigSlice,
  type KnownEnvironmentConfig,
  type ServiceConfigTarget,
} from "./internal/environmentPatch.ts";

/** Railway did not reflect the requested `ipv6Egress` setting before the settle window ended. */
export class ServiceIpv6EgressNotApplied extends Data.TaggedError(
  "Railway.ServiceIpv6EgressNotApplied",
)<{
  serviceId: string;
  environmentId: string;
  desired: boolean;
  observed: boolean | undefined;
}> {
  override get message() {
    const where = this.observed === undefined ? "unset" : String(this.observed);
    return `Railway service ${this.serviceId} has ipv6EgressEnabled ${where} after requesting ${this.desired}`;
  }
}

/** The slice of one service's config that holds `deploy.ipv6EgressEnabled`. */
const ServiceIpv6EgressConfig = Schema.NullishOr(
  Schema.Struct({
    deploy: Schema.Struct({
      ipv6EgressEnabled: Schema.Boolean.pipe(Schema.NullOr, Schema.optional),
    }).pipe(Schema.NullOr, Schema.optional),
  }),
);

/**
 * `deploy.ipv6EgressEnabled` for `serviceId` inside an environment config.
 * `None` when Railway has not stored a value (the platform default). Fails
 * with a `SchemaError` when the config envelope or this service's slice does
 * not have the expected shape; unrelated sibling services are ignored.
 */
export const serviceIpv6Egress = (config: unknown, serviceId: string) =>
  decodeServiceConfigSlice(config, serviceId, ServiceIpv6EgressConfig).pipe(
    Effect.map((service) => Option.fromNullishOr(service?.deploy?.ipv6EgressEnabled)),
  );

/**
 * Patch that sets `deploy.ipv6EgressEnabled` to `desired`. `None` when the
 * observed value already matches.
 */
export const ipv6EgressPatch = (desired: boolean, observed: Option.Option<boolean>) =>
  Option.contains(observed, desired) ? Option.none() : Option.some({ ipv6EgressEnabled: desired });

/**
 * IPv6 egress reported by the environment config, without writing.
 * `undefined` when Railway has stored no value or one that is not a boolean.
 */
export const readServiceIpv6Egress = Effect.fn(function* (target: ServiceConfigTarget) {
  if (target.environmentId.length === 0 || target.serviceId.length === 0) return undefined;
  // A malformed value reads as unknown so it cannot fail every plan.
  const observed = yield* readEnvironmentConfigSlice(target, serviceIpv6Egress, () =>
    Option.none<boolean>(),
  ).pipe(
    Effect.map((row) => row.observed),
    Effect.catchTag("SchemaError", () => Effect.succeedNone),
  );
  return Option.getOrUndefined(observed);
});

/**
 * Set `deploy.ipv6EgressEnabled` to `enabled`, leaving the current setting
 * untouched when `enabled` is omitted. Defaults to `skipDeploys: true` so the
 * reconcile owns the single tracked deployment (pass `skipDeploys: false` when
 * a post-deploy re-apply should trigger a deployment), and waits up to 45
 * seconds for the environment config to report the new setting.
 */
export const syncServiceIpv6Egress = Effect.fn(function* (
  input: ServiceConfigTarget & {
    readonly enabled: boolean | undefined;
    readonly knownConfig?: KnownEnvironmentConfig;
    readonly skipDeploys?: boolean;
  },
) {
  if (input.enabled === undefined) {
    return {
      changed: false,
      knownConfig: input.knownConfig,
    };
  }
  const desired = input.enabled;
  return yield* syncEnvironmentConfigSlice({
    target: input,
    knownConfig: input.knownConfig,
    decode: serviceIpv6Egress,
    onNotFound: () => Option.none<boolean>(),
    buildPatch: (observed) =>
      Option.match(ipv6EgressPatch(desired, observed), {
        onNone: () => undefined,
        onSome: (deploy) => ({
          commitMessage: `${desired ? "Enable" : "Disable"} Railway service IPv6 egress`,
          patch: { services: { [input.serviceId]: { deploy } } },
          skipDeploys: input.skipDeploys ?? true,
        }),
      }),
    onTimeout: (observed) =>
      new ServiceIpv6EgressNotApplied({
        serviceId: input.serviceId,
        environmentId: input.environmentId,
        desired,
        observed: Option.getOrUndefined(observed),
      }),
  });
});

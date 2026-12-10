import { sha256 } from "alchemy/Util/sha256";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import {
  decodeServiceConfigSlice,
  syncEnvironmentConfigSlice,
  type KnownEnvironmentConfig,
  type ServiceConfigTarget,
} from "./environmentPatch.ts";

/** Credentials Railway uses to pull a private `image`. */
export interface RegistryCredentials {
  /** Registry username (for example a Docker Hub user or GitHub handle). */
  readonly username: string;
  /** Registry password or access token, wrapped in `Redacted.make(...)`. */
  readonly password: Redacted.Redacted<string>;
}

/**
 * `registryCredentials` had an empty username or an empty `Redacted` password.
 */
export class ServiceRegistryCredentialsInvalid extends Data.TaggedError(
  "Railway.ServiceRegistryCredentialsInvalid",
)<{
  readonly reason: string;
}> {
  override get message() {
    return `Invalid Railway service registry credentials: ${this.reason}`;
  }
}

/** Railway still reported stored private registry credentials after clearing them. */
export class ServiceRegistryCredentialsNotCleared extends Data.TaggedError(
  "Railway.ServiceRegistryCredentialsNotCleared",
)<{
  readonly serviceId: string;
  readonly environmentId: string;
}> {
  override get message() {
    return `Railway service ${this.serviceId} still has deploy.registryCredentials set after clearing`;
  }
}

/** The slice of a service entry in `environment.config` that holds `deploy.registryCredentials`. */
const RegistryCredentialsService = Schema.Struct({
  deploy: Schema.Struct({
    registryCredentials: Schema.Struct({
      username: Schema.String.pipe(Schema.NullOr, Schema.optional),
      password: Schema.String.pipe(Schema.NullOr, Schema.optional),
    }).pipe(Schema.NullOr, Schema.optional),
  }).pipe(Schema.NullOr, Schema.optional),
});

/** Whether `deploy.registryCredentials` is present for `serviceId` in `environment.config`. */
export const hasStoredRegistryCredentials = (config: unknown, serviceId: string) =>
  decodeServiceConfigSlice(config, serviceId, RegistryCredentialsService).pipe(
    Effect.map((service) => service?.deploy?.registryCredentials != null),
  );

/**
 * Validate `registryCredentials` before creating or modifying cloud resources.
 */
export const validateRegistryCredentials = (
  credentials: RegistryCredentials | null | undefined,
): Effect.Effect<RegistryCredentials | null | undefined, ServiceRegistryCredentialsInvalid> => {
  if (credentials === undefined || credentials === null) {
    return Effect.succeed(credentials);
  }
  if (credentials.username.trim().length === 0) {
    return Effect.fail(
      new ServiceRegistryCredentialsInvalid({
        reason: "username must be a non-empty string",
      }),
    );
  }
  if (Redacted.value(credentials.password).length === 0) {
    return Effect.fail(
      new ServiceRegistryCredentialsInvalid({
        reason: "password must be a non-empty Redacted string",
      }),
    );
  }
  return Effect.succeed(credentials);
};

/**
 * Salted SHA-256 fingerprint recorded as a `Redacted` attribute. Railway
 * never returns plaintext registry credentials, so comparing this per-service
 * salted digest against the stored fingerprint lets reconcile skip unchanged
 * writes without storing an unsalted hash in state.
 */
export const registryCredentialsDigest = (
  serviceId: string,
  credentials: RegistryCredentials,
): Effect.Effect<Redacted.Redacted<string>> =>
  sha256(`${serviceId}:${credentials.username}\0${Redacted.value(credentials.password)}`).pipe(
    Effect.map(Redacted.make),
  );

/** Compare two optional `Redacted` registry-credential fingerprints by value. */
export const sameRegistryCredentialsDigest = (
  a: Redacted.Redacted<string> | undefined,
  b: Redacted.Redacted<string> | undefined,
): boolean => a !== undefined && b !== undefined && Redacted.value(a) === Redacted.value(b);

/**
 * Credentials to write and next stored fingerprint:
 * - `undefined`: keep stored credentials and keep `recordedDigest`.
 * - `null`: clear stored credentials via `clearServiceRegistryCredentials` and clear `digest`.
 * - `RegistryCredentials`: send only when the salted fingerprint differs from `recordedDigest`.
 */
export const registryCredentialsToSend = (
  serviceId: string,
  desired: RegistryCredentials | null | undefined,
  recordedDigest: Redacted.Redacted<string> | undefined,
): Effect.Effect<
  {
    readonly send:
      | { readonly username: string; readonly password: Redacted.Redacted<string> }
      | undefined;
    readonly digest: Redacted.Redacted<string> | undefined;
  },
  ServiceRegistryCredentialsInvalid
> =>
  Effect.gen(function* () {
    const validated = yield* validateRegistryCredentials(desired);
    if (validated === undefined) {
      return { send: undefined, digest: recordedDigest };
    }
    if (validated === null) {
      return { send: undefined, digest: undefined };
    }
    const nextDigest = yield* registryCredentialsDigest(serviceId, validated);
    if (sameRegistryCredentialsDigest(nextDigest, recordedDigest)) {
      return { send: undefined, digest: nextDigest };
    }
    return {
      send: { username: validated.username, password: validated.password },
      digest: nextDigest,
    };
  });

/**
 * Clear `deploy.registryCredentials` via `environmentPatchCommit`
 * (`{ deploy: { registryCredentials: null } }`), because
 * `serviceInstanceUpdate({ registryCredentials: null })` is a no-op on Railway.
 */
export const clearServiceRegistryCredentials = Effect.fn(function* (
  input: ServiceConfigTarget & { readonly knownConfig?: KnownEnvironmentConfig },
) {
  return yield* syncEnvironmentConfigSlice({
    target: input,
    knownConfig: input.knownConfig,
    decode: hasStoredRegistryCredentials,
    onNotFound: () => false,
    buildPatch: (present) =>
      present
        ? {
            commitMessage: "Clear Railway service registry credentials",
            patch: {
              services: { [input.serviceId]: { deploy: { registryCredentials: null } } },
            },
            skipDeploys: true,
          }
        : undefined,
    onTimeout: () =>
      new ServiceRegistryCredentialsNotCleared({
        serviceId: input.serviceId,
        environmentId: input.environmentId,
      }),
  });
});

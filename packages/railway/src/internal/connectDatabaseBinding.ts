import * as Binding from "alchemy/Binding";
import * as Output from "alchemy/Output";
import { CurrentRuntimeContext, sanitizeKey, type RuntimeContext } from "alchemy/RuntimeContext";
import type * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import type { Mongo } from "../Mongo.ts";
import { isRailwayHost } from "../MountVolume.ts";
import type { MySQL } from "../MySQL.ts";
import type { Postgres } from "../Postgres.ts";
import { envUri } from "./ConnectionUri.ts";

/**
 * Shared scaffolding for the Railway database connect bindings
 * (`ConnectPostgres`, `ConnectMySQL`, `ConnectMongo`).
 *
 * Each `Connect{Db}Http.ts` is a thin `Layer.effect` over
 * {@link makeDatabaseConnectBinding}.
 *
 * NOT exported from `index.ts`.
 */

/**
 * The host env keys for one database's URI: `RAILWAY_{kind}_{ID}_POOLED` and
 * `RAILWAY_{kind}_{ID}_DIRECT`. Logical ids that differ only in punctuation
 * share keys.
 */
export const databaseConnectEnvKeys = (
  kind: "POSTGRES" | "MYSQL" | "MONGO",
  database: { LogicalId: string },
) => {
  const id = sanitizeKey(database.LogicalId).toUpperCase();
  return {
    pooled: `RAILWAY_${kind}_${id}_POOLED`,
    direct: `RAILWAY_${kind}_${id}_DIRECT`,
  };
};

const runtimeOutput = <A>(
  key: string,
  output: Output.Output<A>,
): Effect.Effect<A, never, RuntimeContext> =>
  output.bind(key).pipe(Effect.flatMap((effect) => effect));

/** The plain URI from a string or a `Redacted` one. */
const asPlain = (value: unknown): string => {
  if (typeof value === "string") return value;
  if (Redacted.isRedacted(value)) {
    const inner = Redacted.value(value);
    return typeof inner === "string" ? inner : "";
  }
  return "";
};

const envUrl = (key: string): Effect.Effect<string, Config.ConfigError> =>
  Effect.gen(function* () {
    const context = yield* CurrentRuntimeContext;
    if (context !== undefined) {
      const fromContext = asPlain(yield* context.get<unknown>(key));
      if (fromContext.length > 0) return fromContext;
    }
    return yield* envUri(key);
  });

interface DatabaseConnectClient<E> {
  connectionString: Effect.Effect<
    Redacted.Redacted<string>,
    E | Config.ConfigError,
    RuntimeContext
  >;
  directConnectionString: Effect.Effect<
    Redacted.Redacted<string>,
    E | Config.ConfigError,
    RuntimeContext
  >;
}

/**
 * Binds a Railway database's private connection URI onto the host and
 * returns a client that reads it back.
 *
 * At deploy time this writes `connectionUri` to the pooled key and to
 * `urlSecret`, and `directUri` (else `connectionUri`) to the direct key and to
 * `directUrlSecret`. At runtime each connection string takes the first
 * non-empty value, in order: its own key, the direct one's `directUrlSecret`,
 * `urlSecret`, the other key, `publicUrlSecret`. During plan/deploy the bound
 * Output values are tried ahead of their env keys.
 */
export const makeDatabaseConnectBinding = <Db extends Postgres | MySQL | Mongo, E>(options: {
  envKeys: (database: Db) => { readonly pooled: string; readonly direct: string };
  urlSecret: string;
  publicUrlSecret: string;
  directUri?: (database: Db) => Db["connectionUri"];
  directUrlSecret?: string;
  missing: (resourceName: string) => E;
}) => {
  const { urlSecret, publicUrlSecret, missing } = options;
  const directSecret = options.directUrlSecret === undefined ? [] : [options.directUrlSecret];

  /** The first non-empty URI of `values`, read in order, as a `Redacted` one. */
  const firstUrl = (
    values: ReadonlyArray<string | Effect.Effect<string, Config.ConfigError>>,
    name: string,
  ): Effect.Effect<Redacted.Redacted<string>, E | Config.ConfigError> =>
    Effect.gen(function* () {
      for (const value of values) {
        const url = typeof value === "string" ? value : yield* value;
        if (url.length > 0) return Redacted.make(url);
      }
      return yield* Effect.fail(missing(name));
    });

  return Effect.succeed(
    Effect.fn(function* (database: Db) {
      const keys = options.envKeys(database);
      const name = database.LogicalId;
      const directUri = options.directUri?.(database) ?? database.connectionUri;
      if (!globalThis.__ALCHEMY_RUNTIME__) {
        const host = yield* Binding.Host;
        if (isRailwayHost(host)) {
          yield* host.bind`${database}`({
            env: {
              [keys.pooled]: database.connectionUri,
              [keys.direct]: directUri,
              [urlSecret]: database.connectionUri,
              ...Object.fromEntries(directSecret.map((key) => [key, directUri])),
            },
          });
        }
      }

      const resolve = (preferDirect: boolean, packed?: unknown, unpacked?: unknown) =>
        firstUrl(
          preferDirect
            ? [
                asPlain(unpacked),
                envUrl(keys.direct),
                ...directSecret.map(envUrl),
                envUrl(urlSecret),
                asPlain(packed),
                envUrl(keys.pooled),
                envUrl(publicUrlSecret),
              ]
            : [
                asPlain(packed),
                envUrl(keys.pooled),
                envUrl(urlSecret),
                asPlain(unpacked),
                envUrl(keys.direct),
                envUrl(publicUrlSecret),
              ],
          name,
        );

      if (globalThis.__ALCHEMY_RUNTIME__) {
        return {
          connectionString: resolve(false),
          directConnectionString: resolve(true),
        } satisfies DatabaseConnectClient<E>;
      }

      const pooled = runtimeOutput(keys.pooled, database.connectionUri);
      const direct = runtimeOutput(keys.direct, directUri);

      return {
        connectionString: Effect.gen(function* () {
          const packed = yield* pooled;
          const unpacked = yield* direct;
          return yield* resolve(false, packed, unpacked);
        }),
        directConnectionString: Effect.gen(function* () {
          const unpacked = yield* direct;
          const packed = yield* pooled;
          return yield* resolve(true, packed, unpacked);
        }),
      } satisfies DatabaseConnectClient<E>;
    }),
  );
};

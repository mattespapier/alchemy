import * as Binding from "alchemy/Binding";
import type { RuntimeContext } from "alchemy/RuntimeContext";
import type * as Config from "effect/Config";
import * as Data from "effect/Data";
import type * as Effect from "effect/Effect";
import type * as Redacted from "effect/Redacted";
import { databaseConnectEnvKeys } from "./internal/connectDatabaseBinding.ts";
import type { Postgres } from "./Postgres.ts";

/**
 * Bind a {@link Postgres} database to a Railway {@link Service} or
 * {@link Function} and obtain the Effect-native connection string for
 * `Drizzle.Postgres` / `SQL.Postgres`.
 *
 * `ConnectPostgres` is the Context tag, the type, and the callable —
 * `yield* Railway.ConnectPostgres(Db)`. Provide {@link ConnectPostgresHttp}.
 *
 * Railway does not issue runtime OIDC or workload identity tokens, so this
 * binding injects the database's `Redacted` resource-scoped connection URI onto
 * the host.
 *
 * Only a Railway host can reach the private `{name}.railway.internal` URI. On
 * any other host nothing is bound. The client then reads `DATABASE_URL` or
 * `DATABASE_PUBLIC_URL` from the host's own environment, and fails with
 * `PostgresUrlMissing` only when neither is set.
 *
 * With `pooling` on the database, `connectionString` goes through PgBouncer
 * and `directConnectionString` bypasses it. Without it the two are the same URI.
 *
 * `connectionUri` is written to `RAILWAY_POSTGRES_<ID>_POOLED` and
 * `DATABASE_URL`, and `directConnectionUri` to `RAILWAY_POSTGRES_<ID>_DIRECT`
 * and `DIRECT_DATABASE_URL`, where `<ID>` is the logical id upper-cased with
 * other characters turned into `_`. Ids that differ only in punctuation share
 * keys, so give such databases distinct ids.
 *
 * ### Bind Postgres
 * **Example:** Bind Postgres in a Function
 * ```typescript
 * import * as Drizzle from "@alchemy.run/drizzle/Postgres";
 * import * as Railway from "@alchemy.run/railway";
 * import * as Effect from "effect/Effect";
 * import * as HttpServerResponse from "effect/http/HttpServerResponse";
 * import { Db, Site } from "./stack.ts";
 *
 * export default class Query extends Railway.Function<Query>()(
 *   "Query",
 *   { project: Site, main: import.meta.url, build: { install: ["pg"] } },
 *   Effect.gen(function* () {
 *     const conn = yield* Railway.ConnectPostgres(Db);
 *     const db = yield* Drizzle.Postgres(conn.connectionString);
 *     return {
 *       fetch: db.execute("select 1 as ok").pipe(
 *         Effect.flatMap(HttpServerResponse.json),
 *       ),
 *     };
 *   }).pipe(Effect.provide(Railway.ConnectPostgresHttp)),
 * ) {}
 * ```
 *
 * ### Variable references
 * `ConnectPostgres` packs a typed private URI onto the host. To store
 * Railway's template instead of a resolved URI (IaC
 * `db.env.DATABASE_URL`), pass `Railway.ref(Db, "DATABASE_URL")` as a
 * {@link Variable} `value` or `Service.env` entry. Railway interpolates
 * `${{Db.DATABASE_URL}}` at build/runtime.
 *
 * **Example:** Railway.ref
 * ```typescript
 * const db = yield* Railway.Postgres("Db", { project: site });
 * yield* Railway.Variable("DatabaseUrl", {
 *   project: site,
 *   service: api,
 *   name: "DATABASE_URL",
 *   value: Railway.ref(db, "DATABASE_URL"),
 * });
 * ```
 *
 * ### Configuration errors
 * `connectionString` and `directConnectionString` fail with
 * `PostgresUrlMissing` when no URL is bound or set, and with
 * `Config.ConfigError` when the configuration source can't be read.
 *
 * **Example:** Fall back only when the URL is missing
 * ```typescript
 * const url = yield* conn.connectionString.pipe(
 *   Effect.catchTag("Railway.PostgresUrlMissing", () =>
 *     Effect.succeed(Redacted.make("postgres://localhost:5432/dev")),
 *   ),
 * ); // a ConfigError still fails
 * ```
 *
 * @binding
 * @product Postgres
 * @category Storage & Databases
 */
export interface ConnectPostgres extends Binding.Service<
  ConnectPostgres,
  "Railway.ConnectPostgres",
  (postgres: Postgres) => Effect.Effect<ConnectPostgresClient>
> {}

export const ConnectPostgres = Binding.Service<ConnectPostgres>("Railway.ConnectPostgres");

export const DATABASE_URL_SECRET = "DATABASE_URL";
export const DATABASE_PUBLIC_URL_SECRET = "DATABASE_PUBLIC_URL";
export const DIRECT_DATABASE_URL_SECRET = "DIRECT_DATABASE_URL";

export const connectEnvKeys = (postgres: Pick<Postgres, "LogicalId">) =>
  databaseConnectEnvKeys("POSTGRES", postgres);

export class PostgresUrlMissing extends Data.TaggedError("Railway.PostgresUrlMissing")<{
  resourceName: string;
}> {
  override get message(): string {
    return `No connection URL is available for Railway Postgres "${this.resourceName}".`;
  }
}

export interface ConnectPostgresClient {
  /**
   * Private connection string, through PgBouncer when the database has
   * `pooling`. Pass this to `Drizzle.Postgres` or `SQL.Postgres` from a
   * {@link Service}.
   * Fails with `PostgresUrlMissing` or `Config.ConfigError`.
   */
  connectionString: Effect.Effect<
    Redacted.Redacted<string>,
    PostgresUrlMissing | Config.ConfigError,
    RuntimeContext
  >;
  /**
   * Private connection string that bypasses PgBouncer, for migrations and
   * session features a transaction pool does not keep. The same URI as
   * `connectionString` without `pooling`.
   * Fails with `PostgresUrlMissing` or `Config.ConfigError`.
   */
  directConnectionString: Effect.Effect<
    Redacted.Redacted<string>,
    PostgresUrlMissing | Config.ConfigError,
    RuntimeContext
  >;
}

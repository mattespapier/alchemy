import * as Binding from "alchemy/Binding";
import type { RuntimeContext } from "alchemy/RuntimeContext";
import type * as Config from "effect/Config";
import * as Data from "effect/Data";
import type * as Effect from "effect/Effect";
import type * as Redacted from "effect/Redacted";
import { databaseConnectEnvKeys } from "./internal/connectDatabaseBinding.ts";
import type { MySQL } from "./MySQL.ts";

/**
 * Bind a {@link MySQL} service to a Railway {@link Service} and obtain
 * the Effect-native connection string for `Drizzle.MySQL` /
 * `SQL.MySQL`.
 *
 * `ConnectMySQL` is the Context tag, the type, and the callable —
 * `yield* Railway.ConnectMySQL(Db)`. Provide {@link ConnectMySQLHttp}.
 *
 * Railway does not issue runtime OIDC or workload identity tokens, so this
 * binding injects the database's `Redacted` resource-scoped connection URI onto
 * the host.
 *
 * It binds only onto a Railway {@link Service} or {@link Function}, since the
 * URI is a private `{name}.railway.internal` address. On another host nothing
 * is bound. The client then reads `MYSQL_URL` or `MYSQL_PUBLIC_URL` from the
 * host's own environment, and fails with `MySQLUrlMissing` only when neither
 * is set.
 *
 * Logical ids that differ only in punctuation (`app-db`, `app_db`) map to the
 * same variable keys, so give such databases distinct ids.
 *
 * ### Bind MySQL
 * **Example:** Bind MySQL in a Service
 * ```typescript
 * import * as Drizzle from "@alchemy.run/drizzle/MySQL";
 * import * as Railway from "@alchemy.run/railway";
 * import * as Effect from "effect/Effect";
 * import * as HttpServerResponse from "effect/http/HttpServerResponse";
 * import { Db, Site } from "./stack.ts";
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url, build: { install: ["mysql2"] } },
 *   Effect.gen(function* () {
 *     const conn = yield* Railway.ConnectMySQL(Db);
 *     const db = yield* Drizzle.MySQL(conn.connectionString);
 *     return {
 *       fetch: Effect.gen(function* () {
 *         const rows = yield* db.execute("select 1 as ok", "objects");
 *         return yield* HttpServerResponse.json({ rows });
 *       }),
 *     };
 *   }).pipe(Effect.provide(Railway.ConnectMySQLHttp)),
 * ) {}
 * ```
 *
 * ### Variable references
 * `ConnectMySQL` packs a typed private URI onto the Service. To store
 * Railway's template instead of a resolved URI (IaC `db.env.MYSQL_URL`),
 * pass `Railway.ref(Db, "MYSQL_URL")` as a {@link Variable} `value` or
 * `Service.env` entry.
 *
 * **Example:** Railway.ref
 * ```typescript
 * const db = yield* Railway.MySQL("Db", { project: site });
 * yield* Railway.Variable("MysqlUrl", {
 *   project: site,
 *   service: api,
 *   name: "MYSQL_URL",
 *   value: Railway.ref(db, "MYSQL_URL"),
 * });
 * ```
 *
 * ### Configuration errors
 * `connectionString` and `directConnectionString` fail with
 * `MySQLUrlMissing` when no URL is bound or set, and with
 * `Config.ConfigError` when the configuration source can't be read.
 *
 * **Example:** Fall back only when the URL is missing
 * ```typescript
 * const url = yield* conn.connectionString.pipe(
 *   Effect.catchTag("Railway.MySQLUrlMissing", () =>
 *     Effect.succeed(Redacted.make("mysql://localhost:3306/dev")),
 *   ),
 * ); // a ConfigError still fails
 * ```
 *
 * @binding
 * @product MySQL
 * @category Storage & Databases
 */
export interface ConnectMySQL extends Binding.Service<
  ConnectMySQL,
  "Railway.ConnectMySQL",
  (mysql: MySQL) => Effect.Effect<ConnectMySQLClient>
> {}

export const ConnectMySQL = Binding.Service<ConnectMySQL>("Railway.ConnectMySQL");

export const connectEnvKeys = (mysql: Pick<MySQL, "LogicalId">) =>
  databaseConnectEnvKeys("MYSQL", mysql);

export class MySQLUrlMissing extends Data.TaggedError("Railway.MySQLUrlMissing")<{
  resourceName: string;
}> {
  override get message(): string {
    return `No connection URL is available for Railway MySQL "${this.resourceName}".`;
  }
}

export interface ConnectMySQLClient {
  /**
   * Private (`{name}.railway.internal`) connection string. Pass this to
   * `Drizzle.MySQL` or `SQL.MySQL` from a {@link Service}.
   * Fails with `MySQLUrlMissing` or `Config.ConfigError`.
   */
  connectionString: Effect.Effect<
    Redacted.Redacted<string>,
    MySQLUrlMissing | Config.ConfigError,
    RuntimeContext
  >;
  /**
   * Same private URI — Railway MySQL has no proxy-pooler split. Kept so
   * callers matching the `ConnectPostgres` shape keep working.
   * Fails with `MySQLUrlMissing` or `Config.ConfigError`.
   */
  directConnectionString: Effect.Effect<
    Redacted.Redacted<string>,
    MySQLUrlMissing | Config.ConfigError,
    RuntimeContext
  >;
}

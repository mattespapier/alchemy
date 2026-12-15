import * as Layer from "effect/Layer";
import { ConnectMySQL, MySQLUrlMissing, connectEnvKeys } from "./ConnectMySQL.ts";
import { makeDatabaseConnectBinding } from "./internal/connectDatabaseBinding.ts";
import { MYSQL_PUBLIC_URL_SECRET, MYSQL_URL_SECRET, type MySQL } from "./MySQL.ts";

/**
 * Implementation of {@link ConnectMySQL}. Provide it on the
 * {@link Service} or {@link Function} Effect.
 *
 * At deploy time this packs the private connection URI onto the host
 * (`RAILWAY_MYSQL_*`, `MYSQL_URL`). At runtime the client reads them
 * through `RuntimeContext` or `Config`.
 *
 * ### Provide the layer
 * **Example:** On a Function or Service
 * ```typescript
 * Effect.gen(function* () {
 *   const conn = yield* Railway.ConnectMySQL(Db);
 *   const db = yield* Drizzle.MySQL(conn.connectionString);
 * }).pipe(Effect.provide(Railway.ConnectMySQLHttp))
 * ```
 *
 * @layer
 * @product MySQL
 * @provides Railway.ConnectMySQL
 */
export const ConnectMySQLHttp = Layer.effect(
  ConnectMySQL,
  makeDatabaseConnectBinding({
    envKeys: (database: MySQL) => connectEnvKeys(database),
    urlSecret: MYSQL_URL_SECRET,
    publicUrlSecret: MYSQL_PUBLIC_URL_SECRET,
    missing: (resourceName) => new MySQLUrlMissing({ resourceName }),
  }),
);

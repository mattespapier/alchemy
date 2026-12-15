import * as Layer from "effect/Layer";
import {
  ConnectPostgres,
  DATABASE_PUBLIC_URL_SECRET,
  DATABASE_URL_SECRET,
  DIRECT_DATABASE_URL_SECRET,
  PostgresUrlMissing,
  connectEnvKeys,
} from "./ConnectPostgres.ts";
import { makeDatabaseConnectBinding } from "./internal/connectDatabaseBinding.ts";
import type { Postgres } from "./Postgres.ts";

/**
 * Implementation of {@link ConnectPostgres}. Provide it on the
 * {@link Service} or {@link Function} Effect.
 *
 * At deploy time this packs the private connection URIs onto the host:
 * `connectionUri` as `RAILWAY_POSTGRES_*_POOLED` and `DATABASE_URL`, and
 * `directConnectionUri` as `RAILWAY_POSTGRES_*_DIRECT` and
 * `DIRECT_DATABASE_URL`. At runtime the client reads them through
 * `RuntimeContext` or `Config`.
 *
 * ### Provide the layer
 * **Example:** On a Function or Service
 * ```typescript
 * Effect.gen(function* () {
 *   const conn = yield* Railway.ConnectPostgres(Db);
 *   const db = yield* Drizzle.Postgres(conn.connectionString);
 * }).pipe(Effect.provide(Railway.ConnectPostgresHttp))
 * ```
 *
 * @layer
 * @product Postgres
 * @provides Railway.ConnectPostgres
 */
export const ConnectPostgresHttp = Layer.effect(
  ConnectPostgres,
  makeDatabaseConnectBinding({
    envKeys: (database: Postgres) => connectEnvKeys(database),
    urlSecret: DATABASE_URL_SECRET,
    publicUrlSecret: DATABASE_PUBLIC_URL_SECRET,
    directUri: (database: Postgres) => database.directConnectionUri,
    directUrlSecret: DIRECT_DATABASE_URL_SECRET,
    missing: (resourceName) => new PostgresUrlMissing({ resourceName }),
  }),
);

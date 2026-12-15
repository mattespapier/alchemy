import * as Layer from "effect/Layer";
import { ConnectMongo, MongoUrlMissing, connectEnvKeys } from "./ConnectMongo.ts";
import { makeDatabaseConnectBinding } from "./internal/connectDatabaseBinding.ts";
import { MONGO_PUBLIC_URL_SECRET, MONGO_URL_SECRET, type Mongo } from "./Mongo.ts";

/**
 * Implementation of {@link ConnectMongo}. Provide it on the
 * {@link Service} or {@link Function} Effect.
 *
 * At deploy time this packs the private connection URI onto the host
 * (`RAILWAY_MONGO_*`, `MONGO_URL`). At runtime the client reads them
 * through `RuntimeContext` or `Config`.
 *
 * ### Provide the layer
 * **Example:** On a Function or Service
 * ```typescript
 * Effect.gen(function* () {
 *   const conn = yield* Railway.ConnectMongo(Db);
 *   const url = yield* conn.connectionString;
 * }).pipe(Effect.provide(Railway.ConnectMongoHttp))
 * ```
 *
 * @layer
 * @product MongoDB
 * @provides Railway.ConnectMongo
 */
export const ConnectMongoHttp = Layer.effect(
  ConnectMongo,
  makeDatabaseConnectBinding({
    envKeys: (database: Mongo) => connectEnvKeys(database),
    urlSecret: MONGO_URL_SECRET,
    publicUrlSecret: MONGO_PUBLIC_URL_SECRET,
    missing: (resourceName) => new MongoUrlMissing({ resourceName }),
  }),
);

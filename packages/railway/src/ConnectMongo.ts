import * as Binding from "alchemy/Binding";
import type { RuntimeContext } from "alchemy/RuntimeContext";
import type * as Config from "effect/Config";
import * as Data from "effect/Data";
import type * as Effect from "effect/Effect";
import type * as Redacted from "effect/Redacted";
import { databaseConnectEnvKeys } from "./internal/connectDatabaseBinding.ts";
import type { Mongo } from "./Mongo.ts";

/**
 * Bind a {@link Mongo} service to a Railway {@link Service} and obtain
 * the Effect-native connection string for the MongoDB driver.
 *
 * `ConnectMongo` is the Context tag, the type, and the callable —
 * `yield* Railway.ConnectMongo(Db)`. Provide {@link ConnectMongoHttp}.
 *
 * Railway does not issue runtime OIDC or workload identity tokens, so this
 * binding injects the database's `Redacted` resource-scoped connection URI onto
 * the host.
 *
 * It binds only onto a Railway {@link Service} or {@link Function}, since the
 * URI is a private `{name}.railway.internal` address. On another host nothing
 * is bound. The client then reads `MONGO_URL` or `MONGO_PUBLIC_URL` from the
 * host's own environment, and fails with `MongoUrlMissing` only when neither
 * is set.
 *
 * Logical ids that differ only in punctuation (`app-db`, `app_db`) map to the
 * same variable keys, so give such databases distinct ids.
 *
 * ### Bind Mongo
 * **Example:** Bind Mongo in a Service
 * ```typescript
 * import * as Railway from "@alchemy.run/railway";
 * import * as Effect from "effect/Effect";
 * import * as HttpServerResponse from "effect/http/HttpServerResponse";
 * import { Db, Site } from "./stack.ts";
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url, build: { install: ["mongodb"] } },
 *   Effect.gen(function* () {
 *     const conn = yield* Railway.ConnectMongo(Db);
 *     return {
 *       fetch: Effect.gen(function* () {
 *         const url = yield* conn.connectionString;
 *         const ping = yield* Railway.pingMongo(url);
 *         return yield* HttpServerResponse.json(ping);
 *       }),
 *     };
 *   }).pipe(Effect.provide(Railway.ConnectMongoHttp)),
 * ) {}
 * ```
 *
 * ### Variable references
 * `ConnectMongo` packs a typed private URI onto the Service. To store
 * Railway's template instead of a resolved URI (IaC `db.env.MONGO_URL`),
 * pass `Railway.ref(Db, "MONGO_URL")` as a {@link Variable} `value` or
 * `Service.env` entry.
 *
 * **Example:** Railway.ref
 * ```typescript
 * const db = yield* Railway.Mongo("Db", { project: site });
 * yield* Railway.Variable("MongoUrl", {
 *   project: site,
 *   service: api,
 *   name: "MONGO_URL",
 *   value: Railway.ref(db, "MONGO_URL"),
 * });
 * ```
 *
 * ### Configuration errors
 * `connectionString` and `directConnectionString` fail with
 * `MongoUrlMissing` when no URL is bound or set, and with
 * `Config.ConfigError` when the configuration source can't be read.
 *
 * **Example:** Fall back only when the URL is missing
 * ```typescript
 * const url = yield* conn.connectionString.pipe(
 *   Effect.catchTag("Railway.MongoUrlMissing", () =>
 *     Effect.succeed(Redacted.make("mongodb://localhost:27017/dev")),
 *   ),
 * ); // a ConfigError still fails
 * ```
 *
 * @binding
 * @product MongoDB
 * @category Storage & Databases
 */
export interface ConnectMongo extends Binding.Service<
  ConnectMongo,
  "Railway.ConnectMongo",
  (mongo: Mongo) => Effect.Effect<ConnectMongoClient>
> {}

export const ConnectMongo = Binding.Service<ConnectMongo>("Railway.ConnectMongo");

export const connectEnvKeys = (mongo: Pick<Mongo, "LogicalId">) =>
  databaseConnectEnvKeys("MONGO", mongo);

export class MongoUrlMissing extends Data.TaggedError("Railway.MongoUrlMissing")<{
  resourceName: string;
}> {
  override get message(): string {
    return `No connection URL is available for Railway Mongo "${this.resourceName}".`;
  }
}

export interface ConnectMongoClient {
  /**
   * Private (`{name}.railway.internal`) connection string. Pass this to
   * the MongoDB driver from a {@link Service}.
   * Fails with `MongoUrlMissing` or `Config.ConfigError`.
   */
  connectionString: Effect.Effect<
    Redacted.Redacted<string>,
    MongoUrlMissing | Config.ConfigError,
    RuntimeContext
  >;
  /**
   * Same private URI. Kept so callers matching the Postgres
   * `ConnectPostgres` shape keep working.
   * Fails with `MongoUrlMissing` or `Config.ConfigError`.
   */
  directConnectionString: Effect.Effect<
    Redacted.Redacted<string>,
    MongoUrlMissing | Config.ConfigError,
    RuntimeContext
  >;
}

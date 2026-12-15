import {
  diffMigrations,
  migrationsAttrs,
  migrationsInputOf,
  runMigrations,
  stampedOf,
  withMySqlExecutor,
  withPgExecutor,
  type ConnectOptions,
  type MigrationAttributes,
  type MigrationsInput,
  type NormalizedMigrationsInput,
  type SqlExecutor,
} from "@alchemy.run/sql/Migrations";
import { stripSslQueryParams } from "@alchemy.run/sql/PostgresDriver";
import { applySqlImports, hashImports, splitSqlStatements } from "@alchemy.run/sql/SqlFile";
import { recordsEqual } from "alchemy/Util/equal";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";

const TRANSIENT_CONNECT_CODES: ReadonlySet<string> = new Set([
  "ENOTFOUND",
  "EAI_AGAIN",
  "ECONNREFUSED",
  "ECONNRESET",
  "ETIMEDOUT",
  "PROTOCOL_CONNECTION_LOST",
]);

/**
 * Returns whether a database connect error is transient and worth retrying.
 * Covers standard socket error codes as well as `pg`'s `connectionTimeoutMillis`
 * timeout, which rejects with `Error("timeout expired")` without `.code`.
 */
export const isTransientConnectError = (cause: unknown): boolean =>
  cause instanceof Error &&
  (("code" in cause && typeof cause.code === "string" && TRANSIENT_CONNECT_CODES.has(cause.code)) ||
    cause.message === "timeout expired");

/**
 * A just-made TCP proxy takes a moment to route, and a fresh MySQL closes
 * connections for a while after it reports ready, so the connect is retried.
 * `pg`'s `connectionTimeoutMillis` rejects with `Error("timeout expired")`
 * without `.code`, so `isTransientConnectError` matches that message alongside
 * transient socket error codes.
 */
const connectOptions: ConnectOptions = {
  retryConnect: {
    while: isTransientConnectError,
    times: 15,
    interval: "3 seconds",
  },
};

const rootDir = Effect.sync(() => process.cwd());

/**
 * Shared provider `diff` check for `migrations` and `importFiles` on Postgres
 * and MySQL. Returns `{ action: "update" }` when migrations or seed hashes
 * changed (or were cleared), and `{ action: "noop" }` otherwise.
 */
export const diffSqlMigrationsAndImports = Effect.fn(function* (input: {
  readonly news: {
    readonly migrations?: MigrationsInput;
    readonly importFiles?: ReadonlyArray<string>;
  };
  readonly output: MigrationAttributes & {
    readonly importHashes?: Record<string, string>;
  };
}) {
  const { news, output } = input;
  if (yield* diffMigrations({ news, output })) {
    return { action: "update" as const };
  }
  if (migrationsInputOf(news)?.dir !== output.migrationsDir) {
    return { action: "update" as const };
  }
  if (news.importFiles !== undefined && news.importFiles.length > 0) {
    const resolvedRootDir = yield* rootDir;
    const newHashes = yield* hashImports(news.importFiles, resolvedRootDir);
    if (!recordsEqual(newHashes, output.importHashes ?? {})) {
      return { action: "update" as const };
    }
  } else if (output.importHashes !== undefined && Object.keys(output.importHashes).length > 0) {
    return { action: "update" as const };
  }
  return { action: "noop" as const };
});

/**
 * Applies SQL migrations and seed `importFiles` for Postgres or MySQL over the
 * engine's public connection URI, returning the updated migration attributes
 * and `importHashes`.
 */
export const applySqlMigrationsAndImports = <MissingUriE>(input: {
  readonly engine: "postgres" | "mysql";
  readonly migrationsInput: NormalizedMigrationsInput | undefined;
  readonly importFiles: ReadonlyArray<string> | undefined;
  readonly connectionUri: Redacted.Redacted<string>;
  readonly output:
    | (MigrationAttributes & { readonly importHashes?: Record<string, string> })
    | undefined;
  readonly onMissingUri: () => MissingUriE;
}) =>
  Effect.gen(function* () {
    const hasImports = input.importFiles !== undefined && input.importFiles.length > 0;
    let migrations: Effect.Success<ReturnType<typeof runMigrations>> | undefined;
    let importHashes: Record<string, string> | undefined;
    if (input.migrationsInput !== undefined || hasImports) {
      if (Redacted.value(input.connectionUri).length === 0) {
        return yield* Effect.fail(input.onMissingUri());
      }
      // Railway's templates serve self-signed TLS certs over the public proxy;
      // MySQL also needs multipleStatements for migration files without breakpoints.
      const withExecutor = <A, E, R>(use: (executor: SqlExecutor) => Effect.Effect<A, E, R>) =>
        input.engine === "postgres"
          ? withPgExecutor(
              {
                connectionString: input.connectionUri.pipe(Redacted.value, stripSslQueryParams),
                ssl: { rejectUnauthorized: false },
                connectionTimeoutMillis: 15_000,
              },
              use,
              connectOptions,
            )
          : withMySqlExecutor(
              {
                uri: Redacted.value(input.connectionUri),
                multipleStatements: true,
                ssl: { rejectUnauthorized: false },
                connectTimeout: 15_000,
              },
              use,
              connectOptions,
            );
      if (input.migrationsInput !== undefined) {
        migrations = yield* runMigrations({
          input: input.migrationsInput,
          stamped: stampedOf(input.output),
          withExecutor,
        });
      }
      if (hasImports) {
        const resolvedRootDir = yield* rootDir;
        // MySQL rejects drizzle-kit's `--> statement-breakpoint` markers, so
        // statements between them run one at a time.
        importHashes = yield* applySqlImports({
          importFiles: input.importFiles!,
          rootDir: resolvedRootDir,
          previous: input.output?.importHashes ?? {},
          apply: (file) =>
            withExecutor((executor) =>
              input.engine === "postgres"
                ? executor.query(file.sql).pipe(Effect.asVoid)
                : Effect.forEach(
                    splitSqlStatements(file.sql),
                    (statement) => executor.query(statement),
                    { discard: true },
                  ),
            ),
        });
      }
    }
    return {
      ...migrationsAttrs({ input: input.migrationsInput, run: migrations, output: input.output }),
      importHashes: importHashes ?? {},
    };
  });

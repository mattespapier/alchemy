import { parseRetryAfterSeconds } from "@distilled.cloud/core/graphql";
import { ndjson } from "@distilled.cloud/core/ndjson";
import { resolveServerRetryHintCapMs } from "@distilled.cloud/core/retry";
import {
  Credentials,
  DEFAULT_API_BASE_URL,
  GraphQLLive,
  type Config as CredentialsConfig,
} from "@distilled.cloud/railway";
import * as Output from "alchemy/Output";
import { isResource } from "alchemy/Resource";
import { CurrentRuntimeContext, unwrapRedactedMarker } from "alchemy/RuntimeContext";
import type * as Sandbox from "alchemy/Sandbox";
import * as Cache from "effect/Cache";
import * as Clock from "effect/Clock";
import * as Config from "effect/Config";
import type * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Data from "effect/Data";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Exit from "effect/Exit";
import * as Hash from "effect/Hash";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientError from "effect/http/HttpClientError";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import type * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import {
  credentialDigestOf,
  makeSandboxSessionCache,
  RailwayClientState,
  type CachedSandboxSession,
  type SandboxSessionCache,
} from "./clientState.ts";

export type { SandboxSessionCache };

/** Target sandbox for Railway's HTTPS Sandbox Gateway endpoints. */
export interface SandboxHttpTarget {
  readonly sandboxId: string;
  readonly environmentId: string;
}

/** Per-binding environment variable keys storing an explicit token and its kind. */
export interface BindingTokenEnvKeys {
  readonly token: string;
  readonly tokenKind: string;
}

/** POSIX signals accepted by Railway's Sandbox HTTP Gateway `/kill` endpoint. */
export type SandboxKillSignal = "SIGTERM" | "SIGKILL" | "SIGINT" | "SIGHUP" | "SIGQUIT";

type WireKillSignal = "TERM" | "KILL" | "INT" | "HUP" | "QUIT";

const KILL_SIGNAL_WIRE: Readonly<Record<SandboxKillSignal | WireKillSignal, WireKillSignal>> = {
  SIGTERM: "TERM",
  TERM: "TERM",
  SIGKILL: "KILL",
  KILL: "KILL",
  SIGINT: "INT",
  INT: "INT",
  SIGHUP: "HUP",
  HUP: "HUP",
  SIGQUIT: "QUIT",
  QUIT: "QUIT",
};

/** Authentication or authorization failed on Railway's Sandbox HTTP Gateway. */
export class SandboxHttpUnauthorized extends Data.TaggedError("Railway.SandboxHttpUnauthorized")<{
  readonly sandboxId: string;
  readonly environmentId: string;
  readonly status: number;
  readonly detail: string;
}> {
  override get message(): string {
    return `Railway sandbox HTTP gateway rejected credentials for sandbox ${this.sandboxId} (HTTP ${this.status}): ${this.detail}`;
  }
}

/** The sandbox or HTTP exec session was not found (HTTP 404). */
export class SandboxSessionNotFound extends Data.TaggedError("Railway.SandboxSessionNotFound")<{
  readonly sandboxId: string;
  readonly environmentId: string;
  readonly sessionName?: string;
  readonly detail: string;
}> {
  override get message(): string {
    return this.sessionName !== undefined
      ? `Railway sandbox session "${this.sessionName}" on sandbox ${this.sandboxId} was not found: ${this.detail}`
      : `Railway sandbox ${this.sandboxId} was not found: ${this.detail}`;
  }
}

/** Conflict on an HTTP exec session (HTTP 409): `idempotency_mismatch` or `exited`. */
export class SandboxSessionConflict extends Data.TaggedError("Railway.SandboxSessionConflict")<{
  readonly sandboxId: string;
  readonly environmentId: string;
  readonly sessionName?: string;
  readonly code: string;
  readonly detail: string;
}> {
  override get message(): string {
    return `Railway sandbox session conflict (${this.code}) on sandbox ${this.sandboxId}: ${this.detail}`;
  }
}

/** Rate-limited by Railway's Sandbox HTTP Gateway or shell-sessions endpoint (HTTP 429). */
export class SandboxHttpRateLimited extends Data.TaggedError("Railway.SandboxHttpRateLimited")<{
  readonly sandboxId: string;
  readonly environmentId: string;
  readonly retryAfter?: number;
  readonly detail: string;
}> {
  override get message(): string {
    return this.retryAfter !== undefined
      ? `Railway sandbox HTTP gateway rate limited sandbox ${this.sandboxId} (retry after ${this.retryAfter}s): ${this.detail}`
      : `Railway sandbox HTTP gateway rate limited sandbox ${this.sandboxId}: ${this.detail}`;
  }
}

/** Invalid request body or parameters sent to Railway's Sandbox HTTP Gateway (HTTP 400). */
export class SandboxHttpBadRequest extends Data.TaggedError("Railway.SandboxHttpBadRequest")<{
  readonly sandboxId: string;
  readonly environmentId: string;
  readonly code?: string;
  readonly detail: string;
}> {
  override get message(): string {
    return `Invalid Railway sandbox HTTP request for sandbox ${this.sandboxId}: ${this.detail}`;
  }
}

/** Unexpected HTTP status or malformed response from Railway's Sandbox HTTP Gateway. */
export class SandboxHttpError extends Data.TaggedError("Railway.SandboxHttpError")<{
  readonly sandboxId: string;
  readonly environmentId: string;
  readonly status: number;
  readonly code?: string;
  readonly detail: string;
}> {
  override get message(): string {
    return `Railway sandbox HTTP request failed for sandbox ${this.sandboxId} (HTTP ${this.status}): ${this.detail}`;
  }
}

export type SandboxHttpRequestError =
  | SandboxHttpUnauthorized
  | SandboxSessionNotFound
  | SandboxSessionConflict
  | SandboxHttpRateLimited
  | SandboxHttpBadRequest
  | SandboxHttpError
  | HttpClientError.HttpClientError;

/** Extra client wait grace so Railway's own SIGTERM + 5s SIGKILL flush finishes before fallback kill. */
export const SERVER_TIMEOUT_GRACE_MS = 10_000;

const MAX_SESSION_CACHE_ENTRIES = 1024;
const MAX_GATEWAY_RETRIES = 4;
const INITIAL_GATEWAY_RETRY_DELAY_MS = 250;
const MAX_GATEWAY_RETRY_DELAY_MS = 5_000;
const MAX_STREAM_ERROR_RECONNECTS = 5;
const MAX_CONSECUTIVE_EMPTY_RECONNECTS = 10;
const FAST_EMPTY_STREAM_MS = 5_000;

/** Generate an idempotent client session name for `/http/exec`. */
export const generateSessionName = (): Effect.Effect<string> =>
  Effect.gen(function* () {
    const random = yield* SecureRandom.SecureRandom;
    const id = yield* random.uuidV4();
    return `alc-${id}`;
  }).pipe(Effect.provide(SecureRandom.layerWebCrypto));

/** Extract the `LogicalId` of a Resource, ResourceExpr, or `Resource.ref` without `in` traps. */
export const resourceLogicalId = (value: unknown): string | undefined => {
  if (Output.isResourceExpr(value)) return value.src.LogicalId;
  if (isResource(value)) return value.LogicalId;
  if (value !== null && (typeof value === "object" || typeof value === "function")) {
    const id = (value as { readonly LogicalId?: unknown }).LogicalId;
    if (typeof id === "string" && id.length > 0) return id;
  }
  return undefined;
};

/** POSIX single-quote one argument when needed (quotes `=` so `argv[0]` is never parsed as an env assignment). */
export const shellQuote = (arg: string): string =>
  arg.length > 0 && /^[\w@%+:,./-]+$/.test(arg) ? arg : `'${arg.replaceAll("'", `'\\''`)}'`;

/** Format a shell line or argument vector into the string Railway's `/http/exec` expects. */
export const formatCommand = (command: Sandbox.Command): string =>
  typeof command === "string" ? command : command.map(shellQuote).join(" ");

const ShellSessionResponseSchema = Schema.Struct({
  token: Schema.String,
  baseUrl: Schema.String,
  expiresInSec: Schema.Number,
});

const ExecSyncResponseSchema = Schema.Struct({
  sessionName: Schema.String,
  exitCode: Schema.NullOr(Schema.Number),
  stdout: Schema.String,
  stderr: Schema.String,
  truncated: Schema.Boolean,
  timedOut: Schema.Boolean,
});

const ExecStartResponseSchema = Schema.Struct({
  sessionName: Schema.String,
  running: Schema.Boolean,
});

const ExecStatusResponseSchema = Schema.Struct({
  sessionName: Schema.String,
  running: Schema.Boolean,
  exitCode: Schema.NullOr(Schema.Number),
  exitedAt: Schema.NullOr(Schema.String),
  timedOut: Schema.Boolean,
});

const ExecKillResponseSchema = Schema.Struct({
  delivered: Schema.Boolean,
});

const ErrorBodySchema = Schema.Struct({
  error: Schema.optional(Schema.String),
  message: Schema.optional(Schema.String),
});

const StdoutFrameSchema = Schema.Struct({
  type: Schema.Literal("stdout"),
  seq: Schema.Number,
  data: Schema.String,
});

const StderrFrameSchema = Schema.Struct({
  type: Schema.Literal("stderr"),
  seq: Schema.Number,
  data: Schema.String,
});

const TruncatedFrameSchema = Schema.Struct({
  type: Schema.Literal("truncated"),
  seq: Schema.Number,
});

const ExitFrameSchema = Schema.Struct({
  type: Schema.Literal("exit"),
  exitCode: Schema.NullOr(Schema.Number),
  exitedAt: Schema.NullOr(Schema.String).pipe(Schema.optional),
  timedOut: Schema.optional(Schema.Boolean),
});

const LogFrameSchema = Schema.Union([
  StdoutFrameSchema,
  StderrFrameSchema,
  TruncatedFrameSchema,
  ExitFrameSchema,
]);

export type SandboxExecSyncResponse = typeof ExecSyncResponseSchema.Type;
export type SandboxExecStartResponse = typeof ExecStartResponseSchema.Type & {
  readonly replayed: boolean;
};
export type SandboxExecSyncOutcome =
  | { readonly kind: "completed"; readonly data: SandboxExecSyncResponse }
  | { readonly kind: "running"; readonly data: SandboxExecStartResponse };
export interface SandboxExecRunResult {
  readonly sessionName: string;
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
  readonly truncated: boolean;
  readonly timedOut: boolean;
}
export type SandboxExecStatusResponse = typeof ExecStatusResponseSchema.Type;
export type SandboxLogFrame = typeof LogFrameSchema.Type;

const decodeJsonText = <A>(
  schema: Schema.Decoder<A>,
  text: string,
  target: SandboxHttpTarget,
  status: number,
  options?: { readonly redactBody?: boolean },
): Effect.Effect<A, SandboxHttpError> =>
  Effect.try({
    try: () => JSON.parse(text) as unknown,
    catch: () =>
      new SandboxHttpError({
        sandboxId: target.sandboxId,
        environmentId: target.environmentId,
        status,
        detail:
          options?.redactBody === true
            ? "Invalid JSON response (body redacted)"
            : `Invalid JSON response: ${text.slice(0, 200)}`,
      }),
  }).pipe(
    Effect.flatMap((parsed) =>
      Schema.decodeUnknownEffect(schema)(parsed).pipe(
        Effect.mapError(
          (err) =>
            new SandboxHttpError({
              sandboxId: target.sandboxId,
              environmentId: target.environmentId,
              status,
              detail:
                options?.redactBody === true
                  ? "Unexpected response shape (body redacted)"
                  : `Unexpected response shape: ${String(err)}`,
            }),
        ),
      ),
    ),
  );

const parseErrorBody = (
  text: string,
): Effect.Effect<{ readonly code?: string; readonly detail: string }> =>
  Effect.try(() => JSON.parse(text) as unknown).pipe(
    Effect.flatMap((raw) => Schema.decodeUnknownEffect(ErrorBodySchema)(raw)),
    Effect.map((parsed) => ({
      ...(parsed.error !== undefined ? { code: parsed.error } : {}),
      detail: parsed.message ?? parsed.error ?? text.slice(0, 200),
    })),
    Effect.orElseSucceed(() => ({
      detail: text.trim().slice(0, 200) || "empty error body",
    })),
  );

const toGatewayError = (
  target: SandboxHttpTarget,
  response: HttpClientResponse.HttpClientResponse,
  text: string,
  sessionName?: string,
): Effect.Effect<SandboxHttpRequestError> =>
  Effect.map(parseErrorBody(text), ({ code, detail }): SandboxHttpRequestError => {
    const status = response.status;
    if (status === 401 || status === 403) {
      return new SandboxHttpUnauthorized({
        sandboxId: target.sandboxId,
        environmentId: target.environmentId,
        status,
        detail,
      });
    }
    if (status === 404) {
      return new SandboxSessionNotFound({
        sandboxId: target.sandboxId,
        environmentId: target.environmentId,
        ...(sessionName !== undefined ? { sessionName } : {}),
        detail,
      });
    }
    if (status === 409) {
      return new SandboxSessionConflict({
        sandboxId: target.sandboxId,
        environmentId: target.environmentId,
        ...(sessionName !== undefined ? { sessionName } : {}),
        code: code ?? "conflict",
        detail,
      });
    }
    if (status === 429) {
      const retryAfter = parseRetryAfterSeconds(response.headers);
      return new SandboxHttpRateLimited({
        sandboxId: target.sandboxId,
        environmentId: target.environmentId,
        ...(retryAfter !== undefined ? { retryAfter } : {}),
        detail,
      });
    }
    if (status === 400) {
      return new SandboxHttpBadRequest({
        sandboxId: target.sandboxId,
        environmentId: target.environmentId,
        ...(code !== undefined ? { code } : {}),
        detail,
      });
    }
    return new SandboxHttpError({
      sandboxId: target.sandboxId,
      environmentId: target.environmentId,
      status,
      ...(code !== undefined ? { code } : {}),
      detail,
    });
  });

const isExitUnconfirmed = (error: SandboxHttpRequestError): boolean =>
  error._tag === "Railway.SandboxHttpError" &&
  error.status === 502 &&
  error.code === "exit_unconfirmed";

const isRetryableGatewayError = (error: SandboxHttpRequestError): boolean => {
  if (error._tag === "Railway.SandboxHttpRateLimited") return true;
  if (error._tag === "Railway.SandboxHttpError") {
    if (error.code === "exit_unconfirmed" || error.code === "stdin_failed") return false;
    return error.status === 502 || error.status === 503 || error.status === 504;
  }
  return (
    HttpClientError.isHttpClientError(error) &&
    (error.reason._tag === "TransportError" || error.reason._tag === "DecodeError")
  );
};

const gatewayRetryDelayMs = (
  error: SandboxHttpRequestError,
  retryIndex: number,
): Effect.Effect<number | undefined> => {
  const backoffMs = Math.min(
    MAX_GATEWAY_RETRY_DELAY_MS,
    INITIAL_GATEWAY_RETRY_DELAY_MS * 2 ** retryIndex,
  );
  if (
    error._tag === "Railway.SandboxHttpRateLimited" &&
    error.retryAfter !== undefined &&
    Number.isFinite(error.retryAfter) &&
    error.retryAfter > 0
  ) {
    const hintMs = Math.ceil(error.retryAfter * 1000);
    return Effect.map(resolveServerRetryHintCapMs(), (capMs) =>
      hintMs > capMs ? undefined : Math.max(backoffMs, hintMs),
    );
  }
  return Effect.succeed(backoffMs);
};

const withGatewayRetry = <A, R>(
  effect: Effect.Effect<A, SandboxHttpRequestError, R>,
): Effect.Effect<A, SandboxHttpRequestError, R> => {
  const attempt = (retries: number): Effect.Effect<A, SandboxHttpRequestError, R> =>
    effect.pipe(
      Effect.catchIf(
        (error) => retries < MAX_GATEWAY_RETRIES && isRetryableGatewayError(error),
        (error) =>
          Effect.flatMap(gatewayRetryDelayMs(error, retries), (delayMs) => {
            if (delayMs === undefined) return Effect.fail(error);
            return Effect.flatMap(Effect.sleep(Duration.millis(delayMs)), () =>
              attempt(retries + 1),
            );
          }),
      ),
    );
  return attempt(0);
};

const resolveSessionCache = (
  explicit?: SandboxSessionCache,
): Effect.Effect<SandboxSessionCache | undefined> =>
  explicit !== undefined
    ? Effect.succeed(explicit)
    : Effect.serviceOption(RailwayClientState).pipe(
        Effect.map((opt) => (Option.isSome(opt) ? opt.value.sandboxSessionCache : undefined)),
      );

const sessionCacheKey = (digest: string, target: SandboxHttpTarget) =>
  `${digest}\0${target.environmentId}\0${target.sandboxId}`;

const sessionTargetSuffix = (target: SandboxHttpTarget) =>
  `\0${target.environmentId}\0${target.sandboxId}`;

const pruneAndSetSession = (
  map: ReadonlyMap<string, CachedSandboxSession>,
  key: string,
  minted: CachedSandboxSession,
  now: number,
): ReadonlyMap<string, CachedSandboxSession> => {
  const next = new Map<string, CachedSandboxSession>();
  for (const [k, entry] of map) {
    if (k !== key && entry.expiresAtMs > now) {
      next.set(k, entry);
    }
  }
  while (next.size >= MAX_SESSION_CACHE_ENTRIES) {
    const oldest = next.keys().next();
    if (oldest.done) break;
    next.delete(oldest.value);
  }
  next.set(key, minted);
  return next;
};

/**
 * Exchange Railway account/workspace or project credentials for a 5-minute
 * single-sandbox JWT and dynamic Sandbox Gateway `baseUrl`.
 */
const mintShellSession = (
  target: SandboxHttpTarget,
  config: CredentialsConfig,
  options?: { readonly retry?: boolean },
) => {
  const attempt = Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    const endpoint = new URL("/api/v1/shell-sessions", config.apiBaseUrl).toString();
    const rawToken = Redacted.value(config.token);
    // Railway's REST shell-session exchange is outside the GraphQL schema and returns the dynamic gateway baseUrl and ephemeral JWT.
    const request = HttpClientRequest.post(endpoint).pipe(
      config.tokenKind === "project"
        ? HttpClientRequest.setHeader("Project-Access-Token", rawToken)
        : HttpClientRequest.setHeader("Authorization", `Bearer ${rawToken}`),
      HttpClientRequest.bodyJsonUnsafe({
        environmentId: target.environmentId,
        instanceId: target.sandboxId,
        scope: "shell",
        kind: "sandbox",
      }),
    );
    const now = yield* Clock.currentTimeMillis;
    const response = yield* client.execute(request);
    const text = yield* response.text;
    if (response.status < 200 || response.status >= 300) {
      const error = yield* toGatewayError(target, response, text);
      return yield* error;
    }
    const decoded = yield* decodeJsonText(
      ShellSessionResponseSchema,
      text,
      target,
      response.status,
      { redactBody: true },
    );
    const ttlMs = Math.max(1, decoded.expiresInSec) * 1000;
    const refreshMarginMs = Math.min(30_000, Math.floor(ttlMs / 2));
    return {
      token: Redacted.make(decoded.token),
      baseUrl: decoded.baseUrl.replace(/\/+$/, ""),
      expiresAtMs: now + ttlMs - refreshMarginMs,
    } satisfies CachedSandboxSession;
  });
  return options?.retry === false ? attempt : withGatewayRetry(attempt);
};

const getShellSession = (
  target: SandboxHttpTarget,
  options?: { readonly cache?: SandboxSessionCache; readonly retry?: boolean },
) =>
  Effect.gen(function* () {
    const credentials = yield* Credentials;
    const config = yield* credentials;
    const cache = yield* resolveSessionCache(options?.cache);
    const digest = yield* credentialDigestOf(config);
    const key = sessionCacheKey(digest, target);
    const now = yield* Clock.currentTimeMillis;

    if (cache === undefined) {
      return yield* mintShellSession(target, config, { retry: options?.retry });
    }

    const existing = (yield* Ref.get(cache.entries)).get(key);
    if (existing !== undefined && now < existing.expiresAtMs) {
      return existing;
    }

    return yield* cache.withKeyLock(
      key,
      Effect.gen(function* () {
        const lockedNow = yield* Clock.currentTimeMillis;
        const rechecked = (yield* Ref.get(cache.entries)).get(key);
        if (rechecked !== undefined && lockedNow < rechecked.expiresAtMs) {
          return rechecked;
        }
        const minted = yield* mintShellSession(target, config, { retry: options?.retry });
        const storedNow = yield* Clock.currentTimeMillis;
        yield* Ref.update(cache.entries, (map) => pruneAndSetSession(map, key, minted, storedNow));
        return minted;
      }),
    );
  });

const invalidateShellSessionIfMatch = (
  target: SandboxHttpTarget,
  staleSession: CachedSandboxSession,
  cache?: SandboxSessionCache,
) =>
  Effect.gen(function* () {
    const resolvedCache = yield* resolveSessionCache(cache);
    if (resolvedCache === undefined) return;
    const credentials = yield* Credentials;
    const config = yield* credentials;
    const digest = yield* credentialDigestOf(config);
    const key = sessionCacheKey(digest, target);
    const staleRaw = Redacted.value(staleSession.token);
    yield* Ref.update(resolvedCache.entries, (map) => {
      const current = map.get(key);
      if (current === undefined || Redacted.value(current.token) !== staleRaw) return map;
      const next = new Map(map);
      next.delete(key);
      return next;
    });
  });

/** Evict cached gateway JWTs for a destroyed sandbox across all credentials. */
export const evictSandboxSession = (
  target: SandboxHttpTarget,
  cache?: SandboxSessionCache,
): Effect.Effect<void> =>
  Effect.gen(function* () {
    const resolvedCache = yield* resolveSessionCache(cache);
    if (resolvedCache === undefined) return;
    const suffix = sessionTargetSuffix(target);
    yield* Ref.update(resolvedCache.entries, (map) => {
      let changed = false;
      for (const k of map.keys()) {
        if (k.endsWith(suffix)) {
          changed = true;
          break;
        }
      }
      if (!changed) return map;
      const next = new Map<string, CachedSandboxSession>();
      for (const [k, entry] of map) {
        if (!k.endsWith(suffix)) next.set(k, entry);
      }
      return next;
    });
  });

/**
 * Run a Sandbox Gateway request with a singleflight-cached 5-minute JWT,
 * transparently CAS-invalidating and refreshing once on HTTP 401, and retrying
 * idempotent requests on transient 429/502/503/504 and transport failures.
 */
const withGatewaySession = <A>(
  target: SandboxHttpTarget,
  build: (session: CachedSandboxSession) => HttpClientRequest.HttpClientRequest,
  handle: (
    response: HttpClientResponse.HttpClientResponse,
  ) => Effect.Effect<A, SandboxHttpRequestError>,
  options?: {
    readonly cache?: SandboxSessionCache;
    readonly sessionName?: string;
    readonly retryable?: boolean;
  },
): Effect.Effect<A, SandboxHttpRequestError, Credentials | HttpClient.HttpClient> => {
  const once = Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    const sendOnce = () =>
      Effect.gen(function* () {
        const session = yield* getShellSession(target, {
          cache: options?.cache,
          retry: options?.retryable !== true,
        });
        const request = build(session).pipe(
          HttpClientRequest.setHeader("Authorization", `Bearer ${Redacted.value(session.token)}`),
        );
        const response = yield* client.execute(request);
        return { session, response };
      });

    let { session, response } = yield* sendOnce();
    if (response.status === 401) {
      yield* Effect.ignore(response.text);
      yield* invalidateShellSessionIfMatch(target, session, options?.cache);
      ({ session, response } = yield* sendOnce());
    }
    if (response.status < 200 || response.status >= 300) {
      const text = yield* response.text;
      const error = yield* toGatewayError(target, response, text, options?.sessionName);
      return yield* error;
    }
    return yield* handle(response);
  });

  return options?.retryable === true ? withGatewayRetry(once) : once;
};

const withGatewayJson = <A>(
  target: SandboxHttpTarget,
  schema: Schema.Decoder<A>,
  build: (session: CachedSandboxSession) => HttpClientRequest.HttpClientRequest,
  options?: {
    readonly cache?: SandboxSessionCache;
    readonly sessionName?: string;
    readonly retryable?: boolean;
  },
): Effect.Effect<A, SandboxHttpRequestError, Credentials | HttpClient.HttpClient> =>
  withGatewaySession(
    target,
    build,
    (response) =>
      response.text.pipe(
        Effect.flatMap((text) => decodeJsonText(schema, text, target, response.status)),
      ),
    options,
  );

export interface SandboxHttpExecRequest {
  readonly command: Sandbox.Command;
  readonly cwd?: string;
  readonly env?: Readonly<Record<string, string>>;
  readonly stdin?: boolean;
  readonly sessionName?: string;
  readonly maxOutputBytes?: number;
  readonly timeoutSec?: number;
}

const buildExecBody = (input: SandboxHttpExecRequest, wait: boolean) => ({
  wait,
  command: formatCommand(input.command),
  ...(input.cwd !== undefined ? { cwd: input.cwd } : {}),
  ...(input.env !== undefined ? { env: input.env } : {}),
  ...(input.stdin !== undefined ? { stdin: input.stdin } : {}),
  ...(input.sessionName !== undefined ? { sessionName: input.sessionName } : {}),
  ...(input.maxOutputBytes !== undefined ? { maxOutputBytes: input.maxOutputBytes } : {}),
  ...(input.timeoutSec !== undefined ? { timeoutSec: input.timeoutSec } : {}),
});

/**
 * `POST $BASE_URL/http/exec` with `wait: true`. Returns `completed` on HTTP 200
 * or `running` when Railway hands off a >60s command with HTTP 202.
 */
export const execSync = (
  target: SandboxHttpTarget,
  input: SandboxHttpExecRequest,
  cache?: SandboxSessionCache,
): Effect.Effect<
  SandboxExecSyncOutcome,
  SandboxHttpRequestError,
  Credentials | HttpClient.HttpClient
> =>
  withGatewaySession(
    target,
    (session) =>
      // Targets the dynamic Sandbox Gateway baseUrl returned by POST /api/v1/shell-sessions.
      HttpClientRequest.post(`${session.baseUrl}/http/exec`).pipe(
        HttpClientRequest.bodyJsonUnsafe(buildExecBody(input, true)),
      ),
    (response) =>
      response.text.pipe(
        Effect.flatMap((text) =>
          response.status === 202
            ? decodeJsonText(ExecStartResponseSchema, text, target, response.status).pipe(
                Effect.map((decoded): SandboxExecSyncOutcome => ({
                  kind: "running",
                  data: {
                    ...decoded,
                    replayed: response.headers["idempotent-replayed"] === "true",
                  },
                })),
              )
            : decodeJsonText(ExecSyncResponseSchema, text, target, response.status).pipe(
                Effect.map((decoded): SandboxExecSyncOutcome => ({
                  kind: "completed",
                  data: decoded,
                })),
              ),
        ),
      ),
    {
      cache,
      sessionName: input.sessionName,
      retryable: input.sessionName !== undefined,
    },
  );

/** `POST $BASE_URL/http/exec` with `wait: false` (background / streaming / stdin command). */
export const execStart = (
  target: SandboxHttpTarget,
  input: SandboxHttpExecRequest,
  cache?: SandboxSessionCache,
): Effect.Effect<
  SandboxExecStartResponse,
  SandboxHttpRequestError,
  Credentials | HttpClient.HttpClient
> =>
  withGatewaySession(
    target,
    (session) =>
      // Targets the dynamic Sandbox Gateway baseUrl returned by POST /api/v1/shell-sessions.
      HttpClientRequest.post(`${session.baseUrl}/http/exec`).pipe(
        HttpClientRequest.bodyJsonUnsafe(buildExecBody(input, false)),
      ),
    (response) =>
      response.text.pipe(
        Effect.flatMap((text) =>
          decodeJsonText(ExecStartResponseSchema, text, target, response.status),
        ),
        Effect.map((decoded) => ({
          ...decoded,
          replayed: response.headers["idempotent-replayed"] === "true",
        })),
      ),
    {
      cache,
      sessionName: input.sessionName,
      retryable: input.sessionName !== undefined,
    },
  );

/** `GET $BASE_URL/http/exec/{sessionName}` (optional `?wait=true`). */
export const execStatus = (
  target: SandboxHttpTarget,
  sessionName: string,
  options?: { readonly wait?: boolean; readonly cache?: SandboxSessionCache },
): Effect.Effect<
  SandboxExecStatusResponse,
  SandboxHttpRequestError,
  Credentials | HttpClient.HttpClient
> =>
  withGatewayJson(
    target,
    ExecStatusResponseSchema,
    (session) => {
      const qs = options?.wait === true ? "?wait=true" : "";
      // Targets the dynamic Sandbox Gateway baseUrl returned by POST /api/v1/shell-sessions.
      return HttpClientRequest.get(
        `${session.baseUrl}/http/exec/${encodeURIComponent(sessionName)}${qs}`,
      );
    },
    { cache: options?.cache, sessionName, retryable: true },
  );

/** `POST $BASE_URL/http/exec/{sessionName}/stdin` (raw bytes, optional `?close=true`). Never blindly retried. */
export const execStdin = (
  target: SandboxHttpTarget,
  sessionName: string,
  data: Uint8Array,
  options?: { readonly close?: boolean; readonly cache?: SandboxSessionCache },
): Effect.Effect<void, SandboxHttpRequestError, Credentials | HttpClient.HttpClient> =>
  withGatewaySession(
    target,
    (session) => {
      const qs = options?.close === true ? "?close=true" : "";
      // Targets the dynamic Sandbox Gateway baseUrl returned by POST /api/v1/shell-sessions.
      return HttpClientRequest.post(
        `${session.baseUrl}/http/exec/${encodeURIComponent(sessionName)}/stdin${qs}`,
      ).pipe(HttpClientRequest.bodyUint8Array(data, "application/octet-stream"));
    },
    (response) => Effect.ignore(response.text),
    { cache: options?.cache, sessionName, retryable: false },
  );

/** `POST $BASE_URL/http/exec/{sessionName}/kill` with `{ signal: "TERM" | "KILL" | "INT" | "HUP" | "QUIT" }`. */
export const execKill = (
  target: SandboxHttpTarget,
  sessionName: string,
  signal: SandboxKillSignal | WireKillSignal = "SIGTERM",
  cache?: SandboxSessionCache,
  options?: { readonly retryable?: boolean },
): Effect.Effect<
  { readonly delivered: boolean },
  SandboxHttpRequestError,
  Credentials | HttpClient.HttpClient
> =>
  withGatewayJson(
    target,
    ExecKillResponseSchema,
    (session) =>
      // Targets the dynamic Sandbox Gateway baseUrl returned by POST /api/v1/shell-sessions.
      HttpClientRequest.post(
        `${session.baseUrl}/http/exec/${encodeURIComponent(sessionName)}/kill`,
      ).pipe(
        HttpClientRequest.bodyJsonUnsafe({
          signal: KILL_SIGNAL_WIRE[signal],
        }),
      ),
    { cache, sessionName, retryable: options?.retryable ?? true },
  );

/**
 * Loop `GET /http/exec/{sessionName}?wait=true` until the command exits so waits
 * longer than 60 seconds survive long-poll boundaries. When `deadlineMs` or
 * `timeoutMs` expires first, sends `TERM` and reports `timedOut: true`.
 */
export const execWait = (
  target: SandboxHttpTarget,
  sessionName: string,
  options?: {
    readonly timeoutMs?: number;
    readonly deadlineMs?: number;
    readonly cache?: SandboxSessionCache;
  },
): Effect.Effect<
  SandboxExecStatusResponse,
  SandboxHttpRequestError,
  Credentials | HttpClient.HttpClient
> =>
  Effect.gen(function* () {
    const startedAt = yield* Clock.currentTimeMillis;
    const deadline =
      options?.deadlineMs !== undefined
        ? options.deadlineMs
        : options?.timeoutMs !== undefined
          ? startedAt + options.timeoutMs
          : undefined;
    const terminateTimedOut = () =>
      execKill(target, sessionName, "TERM", options?.cache).pipe(
        Effect.catchTags({
          "Railway.SandboxSessionConflict": () => Effect.succeed({ delivered: false }),
          "Railway.SandboxSessionNotFound": () => Effect.succeed({ delivered: false }),
        }),
        Effect.as({
          sessionName,
          running: false,
          exitCode: -1,
          exitedAt: null,
          timedOut: true,
        } satisfies SandboxExecStatusResponse),
      );

    while (true) {
      const remaining =
        deadline !== undefined ? deadline - (yield* Clock.currentTimeMillis) : undefined;
      if (remaining !== undefined && remaining <= 0) {
        return yield* terminateTimedOut();
      }

      const waitEffect = execStatus(target, sessionName, { wait: true, cache: options?.cache });
      const polled =
        remaining !== undefined
          ? yield* waitEffect.pipe(Effect.timeoutOption(Duration.millis(remaining)))
          : Option.some(yield* waitEffect);

      if (Option.isNone(polled)) {
        return yield* terminateTimedOut();
      }

      if (!polled.value.running) {
        return polled.value;
      }
    }
  });

const decodeLogFrame = (
  raw: unknown,
  target: SandboxHttpTarget,
  status: number,
): Effect.Effect<SandboxLogFrame, SandboxHttpError> =>
  Schema.decodeUnknownEffect(LogFrameSchema)(raw).pipe(
    Effect.mapError(
      (err) =>
        new SandboxHttpError({
          sandboxId: target.sandboxId,
          environmentId: target.environmentId,
          status,
          detail: `Unexpected NDJSON log frame: ${String(err)}`,
        }),
    ),
  );

/** `GET $BASE_URL/http/exec/{sessionName}/logs` collected via `@distilled.cloud/core/ndjson`. */
export const execLogsCollect = (
  target: SandboxHttpTarget,
  sessionName: string,
  options?: { readonly fromSeq?: number; readonly cache?: SandboxSessionCache },
): Effect.Effect<
  ReadonlyArray<SandboxLogFrame>,
  SandboxHttpRequestError,
  Credentials | HttpClient.HttpClient
> =>
  withGatewaySession(
    target,
    (session) => {
      const qs = options?.fromSeq !== undefined ? `?fromSeq=${options.fromSeq}` : "";
      // Targets the dynamic Sandbox Gateway baseUrl returned by POST /api/v1/shell-sessions.
      return HttpClientRequest.get(
        `${session.baseUrl}/http/exec/${encodeURIComponent(sessionName)}/logs${qs}`,
      );
    },
    (response) =>
      Effect.gen(function* () {
        const text = yield* response.text;
        const collected = ndjson.collect(text, response.headers["content-type"]);
        if (collected === undefined || collected.nonJson) {
          return yield* new SandboxHttpError({
            sandboxId: target.sandboxId,
            environmentId: target.environmentId,
            status: response.status,
            detail: `Invalid NDJSON log response: ${text.slice(0, 200)}`,
          });
        }
        const items = (collected.json as { readonly items?: ReadonlyArray<unknown> })?.items ?? [];
        return yield* Effect.forEach(items, (item) =>
          decodeLogFrame(item, target, response.status),
        );
      }),
    { cache: options?.cache, sessionName, retryable: true },
  );

/**
 * `GET $BASE_URL/http/exec/{sessionName}/logs?follow=true` streamed via
 * `@distilled.cloud/core/ndjson`, recovering from transient transport/5xx drops
 * and early EOFs with `?follow=true&fromSeq=<lastSeq>`, bounded exponential
 * backoff, and consecutive fast-empty reconnect caps.
 */
export const execLogsStream = (
  target: SandboxHttpTarget,
  sessionName: string,
  options?: { readonly fromSeq?: number; readonly cache?: SandboxSessionCache },
): Stream.Stream<SandboxLogFrame, SandboxHttpRequestError, Credentials | HttpClient.HttpClient> => {
  const openOnce = (
    fromSeq: number | undefined,
  ): Stream.Stream<SandboxLogFrame, SandboxHttpRequestError, Credentials | HttpClient.HttpClient> =>
    ndjson
      .stream<SandboxHttpRequestError, Credentials | HttpClient.HttpClient>(
        withGatewaySession(
          target,
          (session) => {
            const qs = fromSeq !== undefined ? `?follow=true&fromSeq=${fromSeq}` : "?follow=true";
            // Targets the dynamic Sandbox Gateway baseUrl returned by POST /api/v1/shell-sessions.
            return HttpClientRequest.get(
              `${session.baseUrl}/http/exec/${encodeURIComponent(sessionName)}/logs${qs}`,
            );
          },
          (response) =>
            Effect.succeed({
              body: response.stream,
              item: (value: unknown) => Effect.succeed(value),
              invalid: (raw: string) =>
                new SandboxHttpError({
                  sandboxId: target.sandboxId,
                  environmentId: target.environmentId,
                  status: response.status,
                  detail: `Invalid NDJSON log line: ${raw.slice(0, 200)}`,
                }),
            }),
          { cache: options?.cache, sessionName, retryable: false },
        ),
      )
      .pipe(Stream.mapEffect((raw) => decodeLogFrame(raw, target, 200)));

  const follow = (
    fromSeq: number | undefined,
    lastSeenSeq: number | undefined,
    fastEmptyStreak: number,
    errorStreak: number,
  ): Stream.Stream<SandboxLogFrame, SandboxHttpRequestError, Credentials | HttpClient.HttpClient> =>
    Stream.unwrap(
      Effect.gen(function* () {
        const openedAt = yield* Clock.currentTimeMillis;
        const state = yield* Ref.make<{
          readonly lastSeq: number | undefined;
          readonly exited: boolean;
          readonly sawFrame: boolean;
          readonly droppedError: SandboxHttpRequestError | undefined;
        }>({
          lastSeq: lastSeenSeq,
          exited: false,
          sawFrame: false,
          droppedError: undefined,
        });

        const chunked = openOnce(fromSeq).pipe(
          Stream.filterEffect((frame) =>
            Ref.modify(state, (prev) => {
              if (frame.type === "exit") {
                return [true, { ...prev, exited: true, sawFrame: true }] as const;
              }
              if (frame.type === "truncated") {
                return [true, { ...prev, sawFrame: true }] as const;
              }
              if (prev.lastSeq !== undefined && frame.seq <= prev.lastSeq) {
                return [false, prev] as const;
              }
              return [true, { ...prev, lastSeq: frame.seq, sawFrame: true }] as const;
            }),
          ),
          Stream.catch((err) => {
            if (!isRetryableGatewayError(err)) {
              return Stream.fail(err);
            }
            return Stream.unwrap(
              Ref.update(state, (prev) => ({ ...prev, droppedError: err })).pipe(
                Effect.as(Stream.empty),
              ),
            );
          }),
        );

        const tail = Stream.unwrap(
          Effect.gen(function* () {
            const { lastSeq, exited, sawFrame, droppedError } = yield* Ref.get(state);
            if (exited) return Stream.empty;

            const elapsedMs = (yield* Clock.currentTimeMillis) - openedAt;
            const nextErrorStreak =
              droppedError !== undefined ? (sawFrame ? 1 : errorStreak + 1) : 0;
            if (droppedError !== undefined) {
              if (nextErrorStreak > MAX_STREAM_ERROR_RECONNECTS) {
                return yield* droppedError;
              }
              const delayMs = yield* gatewayRetryDelayMs(droppedError, nextErrorStreak - 1);
              if (delayMs === undefined) return yield* droppedError;
              yield* Effect.sleep(Duration.millis(delayMs));
            }

            const status = yield* execStatus(target, sessionName, { cache: options?.cache });
            if (!status.running) {
              // Drain any trailing frames written right before exit, then stop.
              const trailing = yield* execLogsCollect(target, sessionName, {
                fromSeq: lastSeq ?? fromSeq,
                cache: options?.cache,
              });
              return Stream.fromIterable(
                trailing.filter(
                  (frame) =>
                    frame.type === "exit" ||
                    frame.type === "truncated" ||
                    lastSeq === undefined ||
                    frame.seq > lastSeq,
                ),
              );
            }

            const nextFastEmptyStreak =
              !sawFrame && droppedError === undefined && elapsedMs < FAST_EMPTY_STREAM_MS
                ? fastEmptyStreak + 1
                : 0;
            if (nextFastEmptyStreak >= MAX_CONSECUTIVE_EMPTY_RECONNECTS) {
              return yield* new SandboxHttpError({
                sandboxId: target.sandboxId,
                environmentId: target.environmentId,
                status: 502,
                code: "stream_eof_loop",
                detail:
                  "Sandbox log stream closed repeatedly without frames while session was still running",
              });
            }

            if (nextFastEmptyStreak > 0) {
              const delayMs = Math.min(
                MAX_GATEWAY_RETRY_DELAY_MS,
                INITIAL_GATEWAY_RETRY_DELAY_MS * 2 ** (nextFastEmptyStreak - 1),
              );
              yield* Effect.sleep(Duration.millis(delayMs));
            }

            return follow(lastSeq ?? fromSeq, lastSeq, nextFastEmptyStreak, nextErrorStreak);
          }),
        );

        return Stream.concat(chunked, tail);
      }),
    );

  return follow(options?.fromSeq, undefined, 0, 0);
};

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder();

const utf8Bytes = (data: string | Uint8Array): Uint8Array =>
  typeof data === "string" ? utf8Encoder.encode(data) : data;

const truncateUtf8 = (
  text: string,
  maxBytes: number,
): { readonly text: string; readonly truncated: boolean } => {
  const limit = Number.isNaN(maxBytes) ? 0 : Math.max(0, Math.floor(maxBytes));
  const bytes = utf8Encoder.encode(text);
  if (bytes.byteLength <= limit) return { text, truncated: false };
  let end = limit;
  while (end > 0 && (bytes[end]! & 0xc0) === 0x80) {
    end -= 1;
  }
  return {
    text: utf8Decoder.decode(bytes.subarray(0, end)),
    truncated: true,
  };
};

/**
 * Run a command to completion over Railway's Sandbox HTTP Gateway.
 *
 * Always supplies a client `sessionName` so transient gateway errors retry
 * idempotently. Uses single-request `POST /http/exec` (`wait: true`) for short
 * commands with no stdin, seamlessly draining `/logs` if sync output truncated
 * without an explicit `maxOutputBytes` cap, handing off HTTP `202` (>60s) and
 * `502 exit_unconfirmed` into `?wait=true` + `/logs`, and sending `SIGTERM` on
 * fiber interruption while the command is still running.
 */
export const runHttpExec = (
  target: SandboxHttpTarget,
  input: {
    readonly command: Sandbox.Command;
    readonly cwd?: string;
    readonly env?: Readonly<Record<string, string>>;
    readonly stdin?: string | Uint8Array;
    readonly timeoutSec?: number;
    readonly maxOutputBytes?: number;
    readonly sessionName?: string;
    readonly background?: boolean;
  },
  cache?: SandboxSessionCache,
): Effect.Effect<
  SandboxExecRunResult,
  SandboxHttpRequestError,
  Credentials | HttpClient.HttpClient
> =>
  Effect.suspend(() => {
    let activeSessionName = "";
    let launched = false;
    let completed = false;

    return Effect.gen(function* () {
      const startedAt = yield* Clock.currentTimeMillis;
      const sessionName = input.sessionName ?? (yield* generateSessionName());
      activeSessionName = sessionName;
      const waitDeadlineMs =
        input.timeoutSec !== undefined && input.timeoutSec > 0
          ? startedAt + input.timeoutSec * 1000 + SERVER_TIMEOUT_GRACE_MS
          : undefined;

      const collectSessionOutput = (
        name: string,
        status: { readonly exitCode: number | null; readonly timedOut: boolean },
      ) =>
        Effect.gen(function* () {
          const frames = yield* execLogsCollect(target, name, { cache });

          let rawStdout = "";
          let rawStderr = "";
          let sawTruncated = false;
          let exitFrame: Extract<SandboxLogFrame, { readonly type: "exit" }> | undefined;
          for (const frame of frames) {
            if (frame.type === "stdout") rawStdout += frame.data;
            else if (frame.type === "stderr") rawStderr += frame.data;
            else if (frame.type === "truncated") sawTruncated = true;
            else if (frame.type === "exit") exitFrame = frame;
          }

          let stdout = rawStdout;
          let stderr = rawStderr;
          let truncated = sawTruncated;
          if (input.maxOutputBytes !== undefined) {
            const out = truncateUtf8(rawStdout, input.maxOutputBytes);
            const err = truncateUtf8(rawStderr, input.maxOutputBytes);
            stdout = out.text;
            stderr = err.text;
            truncated = truncated || out.truncated || err.truncated;
          }

          return {
            sessionName: name,
            exitCode: status.exitCode ?? exitFrame?.exitCode ?? -1,
            stdout,
            stderr,
            truncated,
            timedOut: status.timedOut || exitFrame?.timedOut === true,
          } satisfies SandboxExecRunResult;
        });

      const finishSession = (name: string) =>
        Effect.gen(function* () {
          const waited = yield* execWait(target, name, {
            deadlineMs: waitDeadlineMs,
            cache,
          });
          completed = true;
          return yield* collectSessionOutput(name, waited);
        });

      const useAsync =
        input.stdin !== undefined ||
        input.background === true ||
        (input.timeoutSec !== undefined && input.timeoutSec > 55);

      if (!useAsync) {
        launched = true;
        const outcome = yield* execSync(
          target,
          {
            command: input.command,
            cwd: input.cwd,
            env: input.env,
            sessionName,
            maxOutputBytes: input.maxOutputBytes,
            timeoutSec: input.timeoutSec,
          },
          cache,
        ).pipe(
          // Recover 502 exit_unconfirmed by waiting on the known idempotent sessionName.
          Effect.catchIf(isExitUnconfirmed, () =>
            Effect.succeed({
              kind: "running",
              data: { sessionName, running: true, replayed: false },
            } satisfies SandboxExecSyncOutcome),
          ),
        );
        activeSessionName = outcome.data.sessionName;
        if (outcome.kind === "completed") {
          completed = true;
          if (outcome.data.truncated && input.maxOutputBytes === undefined) {
            return yield* collectSessionOutput(outcome.data.sessionName, outcome.data);
          }
          return {
            sessionName: outcome.data.sessionName,
            exitCode: outcome.data.exitCode ?? -1,
            stdout: outcome.data.stdout,
            stderr: outcome.data.stderr,
            truncated: outcome.data.truncated,
            timedOut: outcome.data.timedOut,
          } satisfies SandboxExecRunResult;
        }
        return yield* finishSession(outcome.data.sessionName);
      }

      launched = true;
      const started = yield* execStart(
        target,
        {
          command: input.command,
          cwd: input.cwd,
          env: input.env,
          stdin: input.stdin !== undefined,
          sessionName,
          timeoutSec: input.timeoutSec,
        },
        cache,
      );
      activeSessionName = started.sessionName;

      if (input.stdin !== undefined) {
        yield* execStdin(target, started.sessionName, utf8Bytes(input.stdin), {
          close: true,
          cache,
        }).pipe(
          // An early-exiting command returns 409 exited or 502 stdin_failed; proceed to wait + logs for the real exitCode/stderr.
          Effect.catchIf(
            (err) =>
              (err._tag === "Railway.SandboxSessionConflict" && err.code === "exited") ||
              (err._tag === "Railway.SandboxHttpError" &&
                err.status === 502 &&
                err.code === "stdin_failed"),
            () => Effect.void,
          ),
          Effect.tapError(() =>
            execKill(target, started.sessionName, "TERM", cache, { retryable: false }).pipe(
              Effect.timeoutOption("5 seconds"),
              Effect.ignore,
            ),
          ),
        );
      }

      return yield* finishSession(started.sessionName);
    }).pipe(
      Effect.onInterrupt(() =>
        launched && !completed
          ? execKill(target, activeSessionName, "TERM", cache, { retryable: false }).pipe(
              Effect.timeoutOption("5 seconds"),
              Effect.ignore,
            )
          : Effect.void,
      ),
    );
  });

/**
 * Shared runtime credential reader and layer cache for Railway sandbox bindings
 * (`ExecHttp`, `CreateSandboxHttp`, `ConnectSandboxHttp`). Preserves the
 * explicit-token boundary: never copies deployer `RAILWAY_API_TOKEN` at deploy
 * time; prefers a binding's own bound token/kind keys so multiple bindings
 * never clobber each other or get shadowed by ambient `RAILWAY_TOKEN`, then
 * falls back to ambient `RAILWAY_TOKEN` (project) and `RAILWAY_API_TOKEN`.
 */
const asPlainEnv = (value: unknown): string | undefined => {
  if (typeof value === "string" && value.length > 0) return value;
  if (Redacted.isRedacted(value)) return value.pipe(Redacted.value, asPlainEnv);
  return undefined;
};

const asSecretEnv = (value: unknown): Redacted.Redacted<string> | undefined => {
  if (Redacted.isRedacted(value)) {
    const inner = Redacted.value(value);
    if (typeof inner !== "string") return undefined;
    const trimmed = inner.trim();
    return trimmed.length > 0
      ? trimmed === inner
        ? (value as Redacted.Redacted<string>)
        : Redacted.make(trimmed)
      : undefined;
  }
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? Redacted.make(trimmed) : undefined;
};

export const readRuntimePlain = (
  key: string,
): Effect.Effect<string | undefined, Config.ConfigError> =>
  Effect.gen(function* () {
    const runtime = yield* CurrentRuntimeContext;
    if (runtime !== undefined) {
      const rawRuntime = yield* runtime.get<unknown>(key);
      const fromRuntime = asPlainEnv(rawRuntime);
      if (fromRuntime !== undefined) return fromRuntime;
    }
    return asPlainEnv(
      yield* Config.String(key).pipe(Config.map(unwrapRedactedMarker), Config.withDefault("")),
    );
  });

export const readRuntimeSecret = (
  key: string,
): Effect.Effect<Redacted.Redacted<string> | undefined, Config.ConfigError> =>
  Effect.gen(function* () {
    const runtime = yield* CurrentRuntimeContext;
    if (runtime !== undefined) {
      const rawRuntime = yield* runtime.get<unknown>(key);
      const fromRuntime = asSecretEnv(rawRuntime);
      if (fromRuntime !== undefined) return fromRuntime;
    }
    return asSecretEnv(
      yield* Config.String(key).pipe(Config.map(unwrapRedactedMarker), Config.withDefault("")),
    );
  });

export const resolveRuntimeCredentials = <E>(
  onMissing: (cause?: string) => E,
  tokenKeys?: BindingTokenEnvKeys,
): Effect.Effect<CredentialsConfig, E | Config.ConfigError> =>
  Effect.gen(function* () {
    const apiBaseUrl = (yield* readRuntimePlain("RAILWAY_API_URL")) ?? DEFAULT_API_BASE_URL;
    if (tokenKeys !== undefined) {
      const boundToken = yield* readRuntimeSecret(tokenKeys.token);
      if (boundToken !== undefined) {
        const boundKind = yield* readRuntimePlain(tokenKeys.tokenKind);
        const tokenKind: CredentialsConfig["tokenKind"] =
          boundKind === "account" || boundKind === "workspace" ? "account" : "project";
        return { token: boundToken, tokenKind, apiBaseUrl } satisfies CredentialsConfig;
      }
    }
    const projectToken = yield* readRuntimeSecret("RAILWAY_TOKEN");
    if (projectToken !== undefined) {
      return { token: projectToken, tokenKind: "project", apiBaseUrl } satisfies CredentialsConfig;
    }
    const movedProjectToken = yield* readRuntimeSecret("RAILWAY_PROJECT_TOKEN");
    if (movedProjectToken !== undefined) {
      return yield* Effect.fail(
        onMissing(
          "RAILWAY_PROJECT_TOKEN is no longer read; put the project token in RAILWAY_TOKEN.",
        ),
      );
    }
    const apiToken = yield* readRuntimeSecret("RAILWAY_API_TOKEN");
    if (apiToken !== undefined) {
      return { token: apiToken, tokenKind: "account", apiBaseUrl } satisfies CredentialsConfig;
    }
    if (!globalThis.__ALCHEMY_RUNTIME__) {
      const profileCredentials = yield* Effect.serviceOption(Credentials);
      if (Option.isSome(profileCredentials)) {
        return yield* profileCredentials.value;
      }
    }
    return yield* Effect.fail(onMissing());
  });

const makeRuntimeRailwayLayer = (resolved: CredentialsConfig) =>
  Layer.mergeAll(GraphQLLive, FetchHttpClient.layer).pipe(
    Layer.provideMerge(Layer.succeed(Credentials, Effect.succeed(resolved))),
  );

export type RuntimeRailwayServices = Layer.Success<ReturnType<typeof makeRuntimeRailwayLayer>>;

class CredentialsCacheKey implements Equal.Equal {
  constructor(
    readonly digest: string,
    readonly resolved: CredentialsConfig,
  ) {}

  [Equal.symbol](that: Equal.Equal): boolean {
    return that instanceof CredentialsCacheKey && this.digest === that.digest;
  }

  [Hash.symbol](): number {
    return Hash.string(this.digest);
  }
}

export const makeRuntimeRailwayResolver = Effect.gen(function* () {
  const scope = yield* Effect.scope;
  const sessionCache = yield* makeSandboxSessionCache;
  const contextCache = yield* Cache.makeWith(
    (entry: CredentialsCacheKey) =>
      Layer.buildWithScope(makeRuntimeRailwayLayer(entry.resolved), scope),
    {
      capacity: 8,
      timeToLive: (exit) => (Exit.isSuccess(exit) ? Duration.infinity : Duration.zero),
    },
  );
  return {
    sessionCache,
    resolve: <E>(
      onMissing: (cause?: string) => E,
      tokenKeys?: BindingTokenEnvKeys,
    ): Effect.Effect<Context.Context<RuntimeRailwayServices>, E | Config.ConfigError> =>
      Effect.gen(function* () {
        const resolved = yield* resolveRuntimeCredentials(onMissing, tokenKeys);
        const digest = yield* credentialDigestOf(resolved);
        return yield* Cache.get(contextCache, new CredentialsCacheKey(digest, resolved));
      }),
  };
});

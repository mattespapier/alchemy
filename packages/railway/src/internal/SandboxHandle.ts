import type { Credentials } from "@distilled.cloud/railway";
import type { RuntimeContext } from "alchemy/RuntimeContext";
import * as Sandbox from "alchemy/Sandbox";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as Stream from "effect/Stream";
import { sandboxCheckpointCreate } from "../GraphQL.ts";
import {
  SandboxFileError,
  SandboxPortNotExposed,
  type ConnectedSandbox,
  type RailwaySandbox,
  type RailwaySandboxError,
  type RailwaySandboxPort,
  type SandboxFiles,
  type SandboxInfo,
  type SandboxOperations,
  type SandboxProcess,
} from "../SandboxClient.ts";
import {
  evictSandboxSession,
  execKill,
  execLogsStream,
  execStart,
  execStdin,
  execWait,
  generateSessionName,
  runHttpExec,
  SERVER_TIMEOUT_GRACE_MS,
  type RuntimeRailwayServices,
  type SandboxHttpTarget,
  type SandboxKillSignal,
  type SandboxSessionCache,
} from "./SandboxHttp.ts";
import {
  createAndWaitSandbox,
  getSandboxById,
  isSandboxGone,
  resolveExecTimeout,
  sandboxDestroyQuery,
  sandboxHeartbeatQuery,
} from "./sandboxLifecycle.ts";

/** Internal runner supplied by `CreateSandboxHttp` / `ConnectSandboxHttp`. */
export type SandboxRunner = <A, E, R>(
  effect: Effect.Effect<A, E, R>,
) => Effect.Effect<A, E | RailwaySandboxError, Exclude<R, RuntimeRailwayServices> | RuntimeContext>;

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder();

const decodeBase64 = (
  target: SandboxHttpTarget,
  operation: string,
  path: string,
  b64: string,
): Effect.Effect<Uint8Array, SandboxFileError> =>
  Effect.try({
    try: () => {
      const clean = b64.replace(/\s+/g, "");
      if (clean.length === 0) return new Uint8Array(0);
      const binary = atob(clean);
      const out = new Uint8Array(binary.length);
      for (let i = 0; i < binary.length; i++) {
        out[i] = binary.charCodeAt(i);
      }
      return out;
    },
    catch: () =>
      new SandboxFileError({
        sandboxId: target.sandboxId,
        operation,
        path,
        detail: "invalid base64 payload returned by sandbox",
      }),
  });

const normalizePath = (p: string): string => p.replace(/\/{2,}/g, "/");

const toFileType = (raw: string): Sandbox.FileEntry["type"] =>
  raw === "file" || raw === "directory" || raw === "symlink" ? raw : "other";

const parseNulFileEntries = (bytes: Uint8Array): ReadonlyArray<Sandbox.FileEntry> => {
  const fields: Array<string> = [];
  let start = 0;
  for (let i = 0; i < bytes.length; i++) {
    if (bytes[i] === 0) {
      fields.push(utf8Decoder.decode(bytes.subarray(start, i)));
      start = i + 1;
    }
  }
  const entries: Array<Sandbox.FileEntry> = [];
  for (let i = 0; i + 2 < fields.length; i += 3) {
    const type = toFileType(fields[i]!);
    const trimmedSize = fields[i + 1]!.trim();
    const size = trimmedSize.length > 0 ? Number(trimmedSize) : Number.NaN;
    entries.push({
      path: normalizePath(fields[i + 2]!),
      type,
      ...(type === "file" && !Number.isNaN(size) ? { size } : {}),
    });
  }
  return entries;
};

const makeProcessHandle = (
  target: SandboxHttpTarget,
  sessionName: string,
  run: SandboxRunner,
  sessionCache: SandboxSessionCache,
  deadlineMs?: number,
): SandboxProcess => {
  const output: Stream.Stream<Sandbox.ProcessOutput, RailwaySandboxError, RuntimeContext> =
    Stream.unwrap(
      run(
        Effect.context<Credentials | HttpClient.HttpClient>().pipe(
          Effect.map((context) =>
            execLogsStream(target, sessionName, { cache: sessionCache }).pipe(
              Stream.provideContext(context),
              Stream.filter(
                (frame): frame is Extract<typeof frame, { readonly type: "stdout" | "stderr" }> =>
                  frame.type === "stdout" || frame.type === "stderr",
              ),
              Stream.map((frame): Sandbox.ProcessOutput => ({
                fd: frame.type,
                data: utf8Encoder.encode(frame.data),
              })),
            ),
          ),
        ),
      ),
    );

  return {
    id: sessionName,
    sessionName,
    output,
    write: (data) =>
      run(
        execStdin(target, sessionName, typeof data === "string" ? utf8Encoder.encode(data) : data, {
          cache: sessionCache,
        }),
      ),
    closeStdin: () =>
      run(
        execStdin(target, sessionName, new Uint8Array(0), {
          close: true,
          cache: sessionCache,
        }).pipe(
          Effect.catchIf(
            (err) => err._tag === "Railway.SandboxSessionConflict" && err.code === "exited",
            () => Effect.void,
          ),
        ),
      ),
    kill: (signal: SandboxKillSignal = "SIGTERM") =>
      run(
        execKill(target, sessionName, signal, sessionCache).pipe(
          Effect.asVoid,
          Effect.catchIf(
            (err) => err._tag === "Railway.SandboxSessionConflict" && err.code === "exited",
            () => Effect.void,
          ),
        ),
      ),
    wait: run(execWait(target, sessionName, { deadlineMs, cache: sessionCache })).pipe(
      Effect.map((status) => ({
        exitCode: status.exitCode ?? -1,
        timedOut: status.timedOut,
      })),
    ),
  };
};

const makeSandboxOperations = (
  resolveTarget: Effect.Effect<SandboxHttpTarget, RailwaySandboxError, RuntimeContext>,
  knownDomains: ReadonlyArray<SandboxInfo["domains"][number]> | undefined,
  run: SandboxRunner,
  sessionCache: SandboxSessionCache,
): SandboxOperations => {
  const withTarget = <A, E, R>(fn: (target: SandboxHttpTarget) => Effect.Effect<A, E, R>) =>
    Effect.flatMap(resolveTarget, (target) => run(fn(target)));

  const exec: SandboxOperations["exec"] = (command, options) =>
    Effect.flatMap(resolveExecTimeout(options?.timeout), ({ timeoutSec }) =>
      withTarget((target) =>
        runHttpExec(
          target,
          {
            command,
            cwd: options?.cwd,
            env: options?.env,
            stdin: options?.stdin,
            timeoutSec,
            maxOutputBytes: options?.maxOutputBytes,
            sessionName: options?.sessionName,
          },
          sessionCache,
        ),
      ),
    );

  const start: SandboxOperations["start"] = (command, options) =>
    Effect.flatMap(resolveExecTimeout(options?.timeout), ({ timeoutSec, timeoutMs }) =>
      Effect.flatMap(resolveTarget, (target) =>
        run(
          Effect.gen(function* () {
            const startedAt = yield* Clock.currentTimeMillis;
            const sessionName = options?.sessionName ?? (yield* generateSessionName());
            const deadlineMs =
              timeoutMs !== undefined ? startedAt + timeoutMs + SERVER_TIMEOUT_GRACE_MS : undefined;
            const started = yield* execStart(
              target,
              {
                command,
                cwd: options?.cwd,
                env: options?.env,
                stdin: options?.stdin ?? true,
                sessionName,
                timeoutSec,
              },
              sessionCache,
            );
            return { started, deadlineMs };
          }),
        ).pipe(
          Effect.map(({ started, deadlineMs }) =>
            makeProcessHandle(target, started.sessionName, run, sessionCache, deadlineMs),
          ),
        ),
      ),
    );

  const attach: SandboxOperations["attach"] = (sessionName) =>
    Effect.map(resolveTarget, (target) =>
      makeProcessHandle(target, sessionName, run, sessionCache),
    );

  const fileExec = (
    operation: string,
    path: string,
    command: Sandbox.Command,
    options?: { readonly stdin?: Uint8Array; readonly background?: boolean },
  ) =>
    withTarget((target) =>
      runHttpExec(
        target,
        {
          command,
          stdin: options?.stdin,
          background: options?.background,
        },
        sessionCache,
      ).pipe(
        Effect.flatMap((res) =>
          res.exitCode === 0
            ? Effect.succeed({ target, res })
            : Effect.fail(
                new SandboxFileError({
                  sandboxId: target.sandboxId,
                  operation,
                  path,
                  detail: res.stderr.trim() || `exited with code ${res.exitCode}`,
                }),
              ),
        ),
      ),
    );

  const files: SandboxFiles = {
    read: (path) =>
      fileExec("read", path, ["sh", "-c", 'base64 < "$1"', "_", path], {
        background: true,
      }).pipe(
        Effect.flatMap(({ target, res }) =>
          res.truncated
            ? Effect.fail(
                new SandboxFileError({
                  sandboxId: target.sandboxId,
                  operation: "read",
                  path,
                  detail: "file output exceeded Railway sandbox log buffer and was truncated",
                }),
              )
            : decodeBase64(target, "read", path, res.stdout),
        ),
      ),
    readText: (path) => files.read(path).pipe(Effect.map((bytes) => utf8Decoder.decode(bytes))),
    write: (path, data) =>
      fileExec(
        "write",
        path,
        [
          "sh",
          "-c",
          'dir=$(dirname -- "$1"; printf x) && dir=${dir%\nx} && mkdir -p -- "$dir" && cat > "$1"',
          "_",
          path,
        ],
        {
          stdin: typeof data === "string" ? utf8Encoder.encode(data) : data,
        },
      ).pipe(Effect.asVoid),
    stat: (path) =>
      fileExec("stat", path, [
        "sh",
        "-c",
        'p="$1"; if [ -L "$p" ]; then t=symlink; s=0; elif [ -d "$p" ]; then t=directory; s=0; elif [ -f "$p" ]; then t=file; s=$(wc -c < "$p") || exit 1; elif [ -e "$p" ]; then t=other; s=0; else echo "not found" >&2; exit 1; fi; printf "%s %s\\n" "$t" "$s"',
        "_",
        path,
      ]).pipe(
        Effect.map(({ res }) => {
          const [rawType = "other", rawSize] = res.stdout.trim().split(/\s+/);
          const type = toFileType(rawType);
          const size = rawSize !== undefined && rawSize.length > 0 ? Number(rawSize) : Number.NaN;
          return {
            path,
            type,
            ...(type === "file" && !Number.isNaN(size) ? { size } : {}),
          } satisfies Sandbox.FileEntry;
        }),
      ),
    list: (path) =>
      fileExec(
        "list",
        path,
        [
          "sh",
          "-c",
          'd="$1"; [ -d "$d" ] && [ -r "$d" ] || { echo "not a readable directory" >&2; exit 1; }; for e in "$d"/* "$d"/.[!.]* "$d"/..?*; do [ -e "$e" ] || [ -L "$e" ] || continue; if [ -L "$e" ]; then t=symlink; s=0; elif [ -d "$e" ]; then t=directory; s=0; elif [ -f "$e" ]; then t=file; s=$(wc -c < "$e" 2>/dev/null || echo ""); else t=other; s=0; fi; printf "%s\\0%s\\0%s\\0" "$t" "$s" "$e"; done | base64',
          "_",
          path,
        ],
        { background: true },
      ).pipe(
        Effect.flatMap(({ target, res }) =>
          res.truncated
            ? Effect.fail(
                new SandboxFileError({
                  sandboxId: target.sandboxId,
                  operation: "list",
                  path,
                  detail: "directory listing exceeded Railway sandbox log buffer and was truncated",
                }),
              )
            : decodeBase64(target, "list", path, res.stdout).pipe(Effect.map(parseNulFileEntries)),
        ),
      ),
    remove: (path) => fileExec("remove", path, ["rm", "-rf", "--", path]).pipe(Effect.asVoid),
    makeDir: (path) => fileExec("makeDir", path, ["mkdir", "-p", "--", path]).pipe(Effect.asVoid),
  };

  const getTcpPort: SandboxOperations["getTcpPort"] = (port) =>
    withTarget((target) =>
      Effect.gen(function* () {
        let match = knownDomains?.find((d) => d.port === port);
        if (match === undefined) {
          const live = yield* getSandboxById(target.environmentId, target.sandboxId);
          match = live?.domains.find((d) => d.port === port);
        }
        if (match === undefined) {
          return yield* new SandboxPortNotExposed({ sandboxId: target.sandboxId, port });
        }
        const client = yield* HttpClient.HttpClient;
        const domain = match.domain;
        const url = `https://${domain}`;
        return {
          port,
          domain,
          url,
          // A proxied HttpServerRequest carries the caller's `host` header; strip
          // it so Railway's edge proxy routes to the sandbox port's public domain.
          fetch: Sandbox.portFetch<RailwaySandboxError>((request) =>
            Effect.suspend(() => {
              const parsed = new URL(request.url, "http://port");
              return client.execute(
                request.pipe(
                  HttpClientRequest.setUrl(`${url}${parsed.pathname}${parsed.search}`),
                  HttpClientRequest.removeHeader("host"),
                ),
              );
            }),
          ),
        } satisfies RailwaySandboxPort;
      }),
    );

  const describe: SandboxOperations["describe"] = () =>
    withTarget((target) => getSandboxById(target.environmentId, target.sandboxId));

  const heartbeat: SandboxOperations["heartbeat"] = () =>
    withTarget((target) =>
      sandboxHeartbeatQuery(target.environmentId, target.sandboxId).pipe(
        Effect.map((s) => (s == null || isSandboxGone(s) ? undefined : s)),
      ),
    );

  const checkpoint: SandboxOperations["checkpoint"] = (name) =>
    withTarget((target) =>
      sandboxCheckpointCreate({
        environmentId: target.environmentId,
        sandboxId: target.sandboxId,
        name,
      }),
    );

  const fork: SandboxOperations["fork"] = (input) =>
    withTarget((target) =>
      createAndWaitSandbox(target.environmentId, {
        ...input,
        sourceSandboxId: target.sandboxId,
      }),
    ).pipe(Effect.map((forked) => makeSandboxClient(forked, run, sessionCache)));

  const destroy: SandboxOperations["destroy"] = () =>
    withTarget((target) =>
      sandboxDestroyQuery(target.environmentId, target.sandboxId).pipe(
        Effect.ensuring(evictSandboxSession(target, sessionCache)),
      ),
    ).pipe(Effect.asVoid);

  return {
    exec,
    start,
    attach,
    files,
    getTcpPort,
    describe,
    heartbeat,
    checkpoint,
    fork,
    destroy,
  };
};

/** Build a runtime handle for a Railway sandbox whose identity is already known. */
export const makeSandboxClient = (
  info: SandboxInfo,
  run: SandboxRunner,
  sessionCache: SandboxSessionCache,
): RailwaySandbox => ({
  ...makeSandboxOperations(
    Effect.succeed({ sandboxId: info.id, environmentId: info.environmentId }),
    info.domains,
    run,
    sessionCache,
  ),
  sandboxId: info.id,
  environmentId: info.environmentId,
  info,
});

/** Build a runtime handle for a stack-declared `Railway.Sandbox` whose IDs resolve at runtime. */
export const makeConnectedSandbox = (
  target: Effect.Effect<SandboxHttpTarget, RailwaySandboxError, RuntimeContext>,
  run: SandboxRunner,
  sessionCache: SandboxSessionCache,
): ConnectedSandbox => ({
  ...makeSandboxOperations(target, undefined, run, sessionCache),
  sandboxId: Effect.map(target, (t) => t.sandboxId),
  environmentId: Effect.map(target, (t) => t.environmentId),
});

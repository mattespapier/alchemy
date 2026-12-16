import type { RuntimeContext } from "alchemy/RuntimeContext";
import type * as Sandbox from "alchemy/Sandbox";
import type * as Config from "effect/Config";
import * as Data from "effect/Data";
import type * as Duration from "effect/Duration";
import type * as Effect from "effect/Effect";
import type * as Scope from "effect/Scope";
import type { CloudCheckpoint, sandboxCheckpointCreate } from "./GraphQL.ts";
import type { SandboxHttpRequestError, SandboxKillSignal } from "./internal/SandboxHttp.ts";
import type {
  buildSandboxTemplate,
  CloudSandbox,
  environmentSandboxes,
  getSandboxById,
  sandboxCreateQuery,
} from "./internal/sandboxLifecycle.ts";
import type {
  ExecOptions,
  ExecSandboxNotBound,
  ExecTokenMissing,
  SandboxExecTimeoutInvalid,
  SandboxFailed,
  SandboxIdleTimeoutInvalid,
  SandboxNotCreated,
  SandboxProps,
  SandboxTemplateBuildFailed,
} from "./Sandbox.ts";

export {
  SandboxHttpBadRequest,
  SandboxHttpError,
  SandboxHttpRateLimited,
  SandboxHttpUnauthorized,
  SandboxSessionConflict,
  SandboxSessionNotFound,
  type SandboxHttpRequestError,
  type SandboxKillSignal,
  type SandboxLogFrame,
} from "./internal/SandboxHttp.ts";

/** Options for binding {@link CreateSandbox} or {@link ConnectSandbox} to a runtime host. */
export type SandboxBindingOptions = ExecOptions;

/** A filesystem operation inside a Railway sandbox failed. */
export class SandboxFileError extends Data.TaggedError("Railway.SandboxFileError")<{
  readonly sandboxId: string;
  readonly operation: string;
  readonly path: string;
  readonly detail: string;
}> {
  override get message(): string {
    return `Railway sandbox ${this.sandboxId} files.${this.operation}(${JSON.stringify(this.path)}) failed: ${this.detail}`;
  }
}

/** No public domain was declared on the sandbox for the requested port. */
export class SandboxPortNotExposed extends Data.TaggedError("Railway.SandboxPortNotExposed")<{
  readonly sandboxId: string;
  readonly port: number;
}> {
  override get message(): string {
    return `Railway sandbox ${this.sandboxId} has no public domain published for port ${this.port}. Declare publicDomains: [{ port: ${this.port} }] with networkIsolation: "PRIVATE" when creating the sandbox.`;
  }
}

/**
 * A {@link CreateSandbox} client ran in a host whose variables lack the bound
 * Railway environment ID.
 */
export class SandboxEnvironmentNotBound extends Data.TaggedError(
  "Railway.SandboxEnvironmentNotBound",
)<{
  readonly binding: string;
  readonly variable: string;
}> {
  override get message(): string {
    return `Railway.CreateSandbox "${this.binding}" found no ${this.variable} in the host's environment. Deploy the host with the CreateSandbox binding.`;
  }
}

type SandboxGraphQLError =
  | Effect.Error<ReturnType<typeof sandboxCreateQuery>>
  | Effect.Error<ReturnType<typeof getSandboxById>>
  | Effect.Error<ReturnType<typeof environmentSandboxes>>
  | Effect.Error<ReturnType<typeof sandboxCheckpointCreate>>
  | Effect.Error<ReturnType<typeof buildSandboxTemplate>>;

/** Every typed error a Railway sandbox handle or binding call can fail with. */
export type RailwaySandboxError =
  | SandboxGraphQLError
  | SandboxHttpRequestError
  | SandboxFileError
  | SandboxPortNotExposed
  | SandboxFailed
  | SandboxNotCreated
  | SandboxExecTimeoutInvalid
  | SandboxIdleTimeoutInvalid
  | SandboxTemplateBuildFailed
  | ExecSandboxNotBound
  | ExecTokenMissing
  | SandboxEnvironmentNotBound
  | Config.ConfigError;

/** Live details of a Railway sandbox returned by `describe`, `list`, and `heartbeat`. */
export type SandboxInfo = CloudSandbox;

/** A command: a shell line or an argument vector. */
export type SandboxCommand = Sandbox.Command;

/** Options for `sandbox.exec`. */
export interface SandboxExecOptions extends Sandbox.ExecOptions {
  /** Cap captured stdout/stderr bytes on sync commands. */
  readonly maxOutputBytes?: number;
  /** Optional idempotency key for the Railway HTTP exec session. */
  readonly sessionName?: string;
}

/** Result of `sandbox.exec`. Non-zero exit codes are returned, not failed. */
export interface SandboxExecResult extends Sandbox.ExecResult {
  /** Railway HTTP exec session name. */
  readonly sessionName: string;
  /** Whether the command timed out before exiting. */
  readonly timedOut: boolean;
  /** Whether stdout or stderr exceeded `maxOutputBytes` or the sandbox log buffer. */
  readonly truncated: boolean;
}

/** Options for `sandbox.start`. */
export interface SandboxStartOptions {
  /** Working directory inside the sandbox. */
  readonly cwd?: string;
  /** Extra environment variables for the command. */
  readonly env?: Readonly<Record<string, string>>;
  /** Kill the command after this duration (`Duration.zero` disables timeout). */
  readonly timeout?: Duration.Input;
  /**
   * Keep stdin open for `process.write(...)` and `process.closeStdin()`.
   * @default true
   */
  readonly stdin?: boolean;
  /** Optional idempotency key for the Railway HTTP exec session. */
  readonly sessionName?: string;
}

/** A command started inside a Railway sandbox over the HTTPS Sandbox Gateway. */
export interface SandboxProcess extends Sandbox.Process<RailwaySandboxError> {
  /** Railway HTTP exec session name (same as `id`). */
  readonly sessionName: string;
  /** Close the command's stdin pipe (`POST /http/exec/{sessionName}/stdin?close=true`). */
  closeStdin(): Effect.Effect<void, RailwaySandboxError, RuntimeContext>;
  /** Signal the process (`SIGTERM`, `SIGKILL`, `SIGINT`, `SIGHUP`, or `SIGQUIT`). */
  kill(signal?: SandboxKillSignal): Effect.Effect<void, RailwaySandboxError, RuntimeContext>;
  /** Wait for the command to exit (handles waits longer than 60 seconds). */
  readonly wait: Effect.Effect<
    { readonly exitCode: number; readonly timedOut: boolean },
    RailwaySandboxError,
    RuntimeContext
  >;
}

/**
 * Filesystem operations inside a Railway sandbox over `/http/exec` and `/stdin`.
 * `files.read` base64-encodes through Railway's 1 MiB log buffer (~750 KB file
 * ceiling), and `files.write` sends the file body in one HTTP payload (1 MiB
 * gateway limit).
 */
export type SandboxFiles = Sandbox.Files<RailwaySandboxError, Sandbox.FileEntry>;

/** A published HTTPS port on a Railway sandbox (`publicDomains`). */
export interface RailwaySandboxPort extends Sandbox.SandboxPort<RailwaySandboxError> {
  /** Listening HTTP port inside the sandbox. */
  readonly port: number;
  /** Public Railway domain hostname assigned to this port. */
  readonly domain: string;
  /** Public `https://<domain>` URL. */
  readonly url: string;
}

/** Options for creating a Railway sandbox at runtime via {@link CreateSandbox}. */
export type CreateSandboxInput = Omit<SandboxProps, "environment">;

/** Options for `sandbox.fork(...)`. */
export type ForkSandboxInput = Omit<
  CreateSandboxInput,
  "sourceSandboxId" | "image" | "registryCredentials" | "template"
>;

/** Shared runtime operations on both {@link RailwaySandbox} and {@link ConnectedSandbox}. */
export interface SandboxOperations
  extends
    Sandbox.SandboxExec<RailwaySandboxError, SandboxExecResult, SandboxExecOptions>,
    Sandbox.SandboxProcesses<RailwaySandboxError, SandboxStartOptions>,
    Sandbox.SandboxFiles<RailwaySandboxError, Sandbox.FileEntry>,
    Sandbox.SandboxPorts<RailwaySandboxError, RailwaySandboxPort> {
  /** Run a shell line or argument vector to completion. Non-zero exits are returned, not failed. */
  exec(
    command: SandboxCommand,
    options?: SandboxExecOptions,
  ): Effect.Effect<SandboxExecResult, RailwaySandboxError, RuntimeContext>;
  /** Start a command and stream its NDJSON stdout/stderr frames. Closing the scope detaches. */
  start(
    command: SandboxCommand,
    options?: SandboxStartOptions,
  ): Effect.Effect<SandboxProcess, RailwaySandboxError, RuntimeContext | Scope.Scope>;
  /** Attach to an existing HTTP exec session by `sessionName`. */
  attach(
    sessionName: string,
  ): Effect.Effect<SandboxProcess, RailwaySandboxError, RuntimeContext | Scope.Scope>;
  /**
   * Binary-safe file operations over `/http/exec` and `/stdin` (~750 KB
   * `files.read` ceiling via base64 over Railway's 1 MiB log buffer; 1 MiB HTTP
   * payload ceiling on `files.write`).
   */
  readonly files: SandboxFiles;
  /** Reach a declared `publicDomains` HTTP port over HTTPS (`fetch` proxies client or server requests). */
  getTcpPort(port: number): Effect.Effect<RailwaySandboxPort, RailwaySandboxError, RuntimeContext>;
  /** Read current live sandbox status, image, domains, and metadata from Railway. */
  describe(): Effect.Effect<SandboxInfo | undefined, RailwaySandboxError, RuntimeContext>;
  /** Extend the sandbox's idle timeout from the current time. */
  heartbeat(): Effect.Effect<SandboxInfo | undefined, RailwaySandboxError, RuntimeContext>;
  /** Capture this sandbox's disk as a named checkpoint in its environment. */
  checkpoint(name: string): Effect.Effect<CloudCheckpoint, RailwaySandboxError, RuntimeContext>;
  /** Create an independent running fork of this sandbox's disk and return its handle. */
  fork(
    input?: ForkSandboxInput,
  ): Effect.Effect<RailwaySandbox, RailwaySandboxError, RuntimeContext>;
  /** Destroy this sandbox. Succeeds when already destroyed. */
  destroy(): Effect.Effect<void, RailwaySandboxError, RuntimeContext>;
}

/** A runtime handle to a Railway sandbox whose ID and environment ID are known. */
export interface RailwaySandbox extends SandboxOperations {
  readonly sandboxId: string;
  readonly environmentId: string;
  readonly info: SandboxInfo;
}

/**
 * A runtime handle to a `Railway.Sandbox` resource declared in the stack
 * (`ConnectSandbox`). Its IDs resolve at runtime from the host environment.
 */
export interface ConnectedSandbox extends SandboxOperations {
  readonly sandboxId: Effect.Effect<string, RailwaySandboxError, RuntimeContext>;
  readonly environmentId: Effect.Effect<string, RailwaySandboxError, RuntimeContext>;
}

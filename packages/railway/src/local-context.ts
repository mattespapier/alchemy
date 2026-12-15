import * as crypto from "node:crypto";
import { hashDockerBuildInputs, selectDockerBuildContext } from "@alchemy.run/docker/BuildHash";
import { dotAlchemyDirectory } from "alchemy/AlchemyContext";
import {
  type IgnoreRules,
  listFileSystemDirectory,
  normalizeRelativePath,
  parseIgnoreRules,
  walkIgnoring,
} from "alchemy/Util/Ignore";
import { initialCwd } from "alchemy/Util/Node";
import { sha256Object } from "alchemy/Util/sha256";
import { tarGzipDirectory } from "alchemy/Util/tarGzip";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";

const DEFAULT_DOCKERFILE = "Dockerfile";
const RAILWAY_BUILD_PLATFORM = "linux/amd64";
const MAX_CONTEXT_BYTES = 32 * 1024 * 1024;
const MAX_CONTEXT_ENTRIES = 10_000;
const TAR_BLOCK_BYTES = 512;
const SMALL_FILE_BYTES = 1024 * 1024;

export interface RailwayLocalContextSource {
  readonly context: string;
  readonly dockerfilePath?: string;
  readonly allowNoDockerfile?: boolean;
}

export class ServiceImageOrMainRequired extends Data.TaggedError(
  "Railway.ServiceImageOrMainRequired",
)<{ message: string }> {}

export class ServiceSourceInvalid extends Data.TaggedError("Railway.ServiceSourceInvalid")<{
  message: string;
}> {}

export class ServiceDockerfilePathInvalid extends Data.TaggedError(
  "Railway.ServiceDockerfilePathInvalid",
)<{ dockerfilePath: string; message: string }> {}

export class ServiceContextPathInvalid extends Data.TaggedError(
  "Railway.ServiceContextPathInvalid",
)<{ path: string; expected: "directory" | "file" }> {
  override get message() {
    return `Railway.Service expected ${this.path} to be an existing ${this.expected}`;
  }
}

export class ServiceDockerfileOutsideContext extends Data.TaggedError(
  "Railway.ServiceDockerfileOutsideContext",
)<{ context: string; dockerfile: string }> {
  override get message(): string {
    return `Dockerfile ${this.dockerfile} is outside the Railway.Service build context ${this.context}.`;
  }
}

export class ServiceContextSymlinkUnsupported extends Data.TaggedError(
  "Railway.ServiceContextSymlinkUnsupported",
)<{ path: string }> {
  override get message(): string {
    return `Railway.Service build context path ${this.path} is a symlink, which is not supported.`;
  }
}

export class ServiceContextPathUnsupported extends Data.TaggedError(
  "Railway.ServiceContextPathUnsupported",
)<{ path: string }> {
  override get message(): string {
    return `Railway.Service build context path ${this.path} has characters outside printable ASCII, which is not supported.`;
  }
}

export class ServiceContextTooLarge extends Data.TaggedError("Railway.ServiceContextTooLarge")<{
  limit: number;
  size: number;
}> {
  override get message(): string {
    return `Railway.Service build context is ${this.size} bytes, and the upload limit is ${this.limit} bytes or ${MAX_CONTEXT_ENTRIES} entries.`;
  }
}

export type RailwayServiceSource =
  | { readonly mode: "main"; readonly main: string }
  | {
      readonly mode: "context";
      readonly context: string;
      readonly dockerfilePath: string | undefined;
      readonly allowNoDockerfile: boolean;
    }
  | { readonly mode: "image"; readonly image: string }
  | { readonly mode: "repo"; readonly repo: string };

const nonEmpty = (value: string | undefined): value is string =>
  value !== undefined && value.length > 0;

export const resolveRailwayServiceSource = Effect.fn(function* (props: {
  readonly main?: string;
  readonly context?: string;
  readonly image?: string;
  readonly repo?: string;
  readonly dockerfilePath?: string;
  readonly website?: unknown;
}) {
  const main = nonEmpty(props.main) ? props.main : undefined;
  const context = nonEmpty(props.context) ? props.context : undefined;
  const image = nonEmpty(props.image) ? props.image : undefined;
  const repo = nonEmpty(props.repo) ? props.repo : undefined;
  const modes = [
    main === undefined ? undefined : "main",
    context === undefined ? undefined : "context",
    repo === undefined ? undefined : "repo",
    main === undefined && image !== undefined ? "image" : undefined,
  ].filter((mode): mode is RailwayServiceSource["mode"] => mode !== undefined);

  if (modes.length === 0) {
    return yield* new ServiceImageOrMainRequired({
      message: "Railway.Service requires `image`, `main`, `context`, or `repo`.",
    });
  }
  if (modes.length !== 1) {
    return yield* new ServiceSourceInvalid({
      message:
        "Railway.Service requires exactly one source: `main`, `context`, `image`, or `repo` (`image` may configure the base image for `main`).",
    });
  }
  switch (modes[0]) {
    case "main":
      return { mode: "main", main: main! } as const;
    case "context":
      return {
        mode: "context",
        context: context!,
        dockerfilePath: props.dockerfilePath,
        allowNoDockerfile: props.website !== undefined,
      } as const;
    case "image":
      return { mode: "image", image: image! } as const;
    case "repo":
      return { mode: "repo", repo: repo! } as const;
    default:
      return yield* new ServiceSourceInvalid({
        message: "Railway.Service source could not be resolved",
      });
  }
});

const containedRuntimeDirectory = Effect.fn(function* (context: string) {
  const path = yield* Path.Path;
  const runtime = path.resolve(initialCwd, yield* dotAlchemyDirectory);
  const relative = normalizeRelativePath(path.relative(context, runtime));
  return relative === "" ||
    relative === ".." ||
    relative.startsWith("../") ||
    path.isAbsolute(relative)
    ? undefined
    : relative;
});

const selectPlainBuildContext = Effect.fn(function* (context: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const ignoreFile = path.join(context, ".dockerignore");
  const hasIgnore = yield* fs.exists(ignoreFile);
  const rules = hasIgnore
    ? parseIgnoreRules(yield* fs.readFileString(ignoreFile), "dockerignore")
    : undefined;
  const runtimeDirectory = yield* containedRuntimeDirectory(context);
  return {
    context,
    dockerfilePath: undefined as string | undefined,
    runtimeDirectory,
    includes: (relativePath: string) => {
      const normalized = normalizeRelativePath(relativePath);
      if (
        runtimeDirectory !== undefined &&
        (normalized === runtimeDirectory || normalized.startsWith(`${runtimeDirectory}/`))
      ) {
        return false;
      }
      if (hasIgnore && normalized === ".dockerignore") return true;
      return rules === undefined || !rules.ignores(normalized);
    },
    rules,
    force: hasIgnore ? ([".dockerignore"] as ReadonlyArray<string>) : ([] as ReadonlyArray<string>),
  };
});

const resolveBuild = Effect.fn(function* (source: RailwayLocalContextSource) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const context = path.resolve(initialCwd, source.context);
  const explicitDockerfile = source.dockerfilePath !== undefined;
  const dockerfilePath = source.dockerfilePath ?? DEFAULT_DOCKERFILE;
  if (dockerfilePath.length === 0 || path.isAbsolute(dockerfilePath)) {
    return yield* new ServiceDockerfilePathInvalid({
      dockerfilePath,
      message: "Railway.Service `dockerfilePath` must be a non-empty path relative to `context`",
    });
  }
  if (!(yield* fs.exists(context))) {
    return yield* new ServiceContextPathInvalid({
      path: context,
      expected: "directory",
    });
  }
  const contextLink = yield* Effect.result(fs.readLink(context));
  if (Result.isSuccess(contextLink)) {
    return yield* new ServiceContextSymlinkUnsupported({ path: context });
  }
  const contextInfo = yield* fs.stat(context);
  if (contextInfo.type !== "Directory") {
    return yield* new ServiceContextPathInvalid({
      path: context,
      expected: "directory",
    });
  }
  const dockerfile = path.resolve(context, dockerfilePath);
  if (!(yield* fs.exists(dockerfile))) {
    if (!explicitDockerfile && source.allowNoDockerfile === true) {
      const selected = yield* selectPlainBuildContext(context);
      return {
        build: {
          context,
          dockerfile: undefined as string | undefined,
          platform: RAILWAY_BUILD_PLATFORM,
        },
        selected,
      };
    }
    return yield* new ServiceContextPathInvalid({
      path: dockerfile,
      expected: "file",
    });
  }
  const selected = yield* selectDockerBuildContext({ context, dockerfile });
  if (selected.dockerfilePath === undefined) {
    return yield* new ServiceDockerfileOutsideContext({
      context,
      dockerfile,
    });
  }
  const parts = selected.dockerfilePath.split("/");
  let current = context;
  for (const part of parts) {
    current = path.join(current, part);
    const currentLink = yield* Effect.result(fs.readLink(current));
    if (Result.isSuccess(currentLink)) {
      return yield* new ServiceContextSymlinkUnsupported({ path: current });
    }
  }
  const dockerfileInfo = yield* fs.stat(dockerfile);
  if (dockerfileInfo.type !== "File") {
    return yield* new ServiceContextPathInvalid({
      path: dockerfile,
      expected: "file",
    });
  }
  return {
    build: {
      context,
      dockerfile: dockerfile as string | undefined,
      platform: RAILWAY_BUILD_PLATFORM,
    },
    selected: {
      ...selected,
      runtimeDirectory: undefined as string | undefined,
    },
  };
});

const paddedTarBytes = (size: number) => Math.ceil(size / TAR_BLOCK_BYTES) * TAR_BLOCK_BYTES;

const fitsUstarPath = (relativePath: string) => {
  if (relativePath.length <= 100) return true;
  for (let index = relativePath.length - 101; index >= 1; index--) {
    if (relativePath[index] !== "/") continue;
    const nameLength = relativePath.length - index - 1;
    if (index <= 155 && nameLength > 0 && nameLength <= 100) return true;
  }
  return false;
};

const tarEntryBytes = (relativePath: string, type: "Directory" | "File", size: number) => {
  const tarPath = type === "Directory" ? `${relativePath}/` : relativePath;
  const longNameBytes = fitsUstarPath(tarPath)
    ? 0
    : TAR_BLOCK_BYTES + paddedTarBytes(tarPath.length + 1);
  return longNameBytes + TAR_BLOCK_BYTES + (type === "File" ? paddedTarBytes(size) : 0);
};

const checkContextLimit = (size: number, entries: number) =>
  size > MAX_CONTEXT_BYTES || entries > MAX_CONTEXT_ENTRIES
    ? Effect.fail(
        new ServiceContextTooLarge({
          limit: MAX_CONTEXT_BYTES,
          size,
        }),
      )
    : Effect.void;

const selectedEntries = Effect.fn(function* (selected: {
  context: string;
  includes: (relativePath: string) => boolean;
  rules: IgnoreRules | undefined;
  force: ReadonlyArray<string>;
  runtimeDirectory?: string | undefined;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const entries: Array<{
    entry: string;
    sourcePath: string;
    type: "Directory" | "File";
    mode: number;
    size: number;
  }> = [];
  let size = 2 * TAR_BLOCK_BYTES;
  let entryCount = 0;
  // Walk one level at a time so `.dockerignore`d directories (a pnpm
  // workspace's `node_modules`) are never read, and never follow a symlinked
  // directory: pnpm's links form cycles a recursive read loops through.
  const listDirectory = yield* listFileSystemDirectory(selected.context);
  const runtimeDirectory = selected.runtimeDirectory;
  const walked = yield* walkIgnoring({
    list:
      runtimeDirectory === undefined
        ? listDirectory
        : (directory: string) =>
            listDirectory(directory).pipe(
              Effect.map((children) =>
                children.filter(
                  (child) =>
                    (directory.length === 0 ? child.name : `${directory}/${child.name}`) !==
                    runtimeDirectory,
                ),
              ),
            ),
    rules: selected.rules,
    force: selected.force,
  });
  for (const { path: relative, type } of walked) {
    if (!selected.includes(relative)) continue;
    const sourcePath = path.join(selected.context, relative);
    if (/[^\x20-\x7e]/.test(relative)) {
      return yield* new ServiceContextPathUnsupported({ path: sourcePath });
    }
    if (type === "SymbolicLink") {
      return yield* new ServiceContextSymlinkUnsupported({ path: sourcePath });
    }
    if (type !== "Directory" && type !== "File") continue;
    const info = yield* fs.stat(sourcePath);
    const fileSize = Number(info.size);
    entryCount += 1;
    size += tarEntryBytes(relative, type, fileSize);
    yield* checkContextLimit(size, entryCount);
    entries.push({
      entry: relative,
      sourcePath,
      type,
      mode: info.mode & 0o7777,
      size: fileSize,
    });
  }
  return entries;
});

const codeHash = Effect.fn(function* (input: { context: string; dockerfilePath: string }) {
  const contextHash = yield* hashDockerBuildInputs(
    {
      context: input.context,
      dockerfile: input.dockerfilePath,
      platform: RAILWAY_BUILD_PLATFORM,
    },
    "effective",
  );
  return (yield* sha256Object({
    contextHash,
    dockerfilePath: input.dockerfilePath,
  })).slice(0, 16);
});

const plainCodeHash = Effect.fn(function* (
  entries: ReadonlyArray<{
    readonly entry: string;
    readonly sourcePath: string;
    readonly type: "Directory" | "File";
    readonly mode: number;
    readonly size: number;
  }>,
) {
  const fs = yield* FileSystem.FileSystem;
  const hasher = yield* Effect.sync(() => crypto.createHash("sha256"));
  for (const entry of entries) {
    yield* Effect.sync(() =>
      hasher.update(
        `${JSON.stringify({
          path: entry.entry,
          type: entry.type,
          mode: entry.mode,
          size: entry.type === "File" ? String(entry.size) : undefined,
        })}\0`,
      ),
    );
    if (entry.type === "File") {
      if (entry.size < SMALL_FILE_BYTES) {
        const bytes = yield* fs.readFile(entry.sourcePath);
        yield* Effect.sync(() => hasher.update(bytes));
      } else {
        yield* fs.stream(entry.sourcePath).pipe(
          Stream.runForEach((chunk) =>
            Effect.sync(() => {
              hasher.update(chunk);
            }),
          ),
        );
      }
    }
  }
  const contextHash = (yield* Effect.sync(() => hasher.digest("hex"))).slice(0, 32);
  return (yield* sha256Object({ contextHash, dockerfilePath: undefined })).slice(0, 16);
});

export const hashRailwayLocalContext = Effect.fn(function* (source: RailwayLocalContextSource) {
  const { build, selected } = yield* resolveBuild(source);
  const entries = yield* selectedEntries(selected);
  if (selected.dockerfilePath === undefined) {
    return yield* plainCodeHash(entries);
  }
  return yield* codeHash({
    context: build.context,
    dockerfilePath: selected.dockerfilePath,
  });
});

export const prepareRailwayLocalContext = Effect.fn(function* (source: RailwayLocalContextSource) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { selected } = yield* resolveBuild(source);
  const snapshot = yield* fs.makeTempDirectoryScoped({
    prefix: "alchemy-railway-context-",
  });
  const entries = yield* selectedEntries(selected);
  const copiedEntries: Array<{
    readonly entry: string;
    readonly sourcePath: string;
    readonly type: "Directory" | "File";
    readonly mode: number;
    readonly size: number;
  }> = [];
  let copiedSize = 2 * TAR_BLOCK_BYTES;
  let copiedEntriesCount = 0;
  for (const entry of entries) {
    const destination = path.join(snapshot, entry.entry);
    copiedEntriesCount += 1;
    if (entry.type === "Directory") {
      copiedSize += tarEntryBytes(entry.entry, entry.type, 0);
      yield* checkContextLimit(copiedSize, copiedEntriesCount);
      yield* fs.makeDirectory(destination, { recursive: true });
      yield* fs.chmod(destination, entry.mode);
      copiedEntries.push({
        entry: entry.entry,
        sourcePath: destination,
        type: entry.type,
        mode: entry.mode,
        size: 0,
      });
    } else {
      yield* fs.makeDirectory(path.dirname(destination), { recursive: true });
      const contents = yield* fs.readFile(entry.sourcePath);
      copiedSize += tarEntryBytes(entry.entry, entry.type, contents.byteLength);
      yield* checkContextLimit(copiedSize, copiedEntriesCount);
      yield* fs.writeFile(destination, contents);
      yield* fs.chmod(destination, entry.mode);
      copiedEntries.push({
        entry: entry.entry,
        sourcePath: destination,
        type: entry.type,
        mode: entry.mode,
        size: contents.byteLength,
      });
    }
  }
  const dockerfilePath = selected.dockerfilePath;
  // Hash the Dockerfile as written: the service id is not known yet, and
  // the rewrite below must never plan an update.
  const hash =
    dockerfilePath === undefined
      ? yield* plainCodeHash(copiedEntries)
      : yield* codeHash({ context: snapshot, dockerfilePath });
  const pack = Effect.fn(function* (serviceId: string) {
    if (dockerfilePath !== undefined) {
      const dockerfile = path.join(snapshot, dockerfilePath);
      const written = yield* fs.readFileString(dockerfile);
      const prefixed = prefixRailwayCacheMounts(written, serviceId);
      if (prefixed !== written) {
        const info = yield* fs.stat(dockerfile);
        const originalMode = info.mode & 0o7777;
        const wasReadOnly = (originalMode & 0o200) === 0;
        if (wasReadOnly) yield* fs.chmod(dockerfile, originalMode | 0o200);
        yield* fs.writeFileString(dockerfile, prefixed);
        if (wasReadOnly) yield* fs.chmod(dockerfile, originalMode);
      }
    }
    return yield* tarGzipDirectory(snapshot, { preserveMode: true });
  });
  return { codeHash: hash, dockerfilePath, pack };
});

/**
 * Railway accepts a BuildKit cache mount only when its id starts with
 * `s/<service id>-`, and variables can't be used in the id. Prefix each
 * cache mount's id, or key one without an id by its target as BuildKit
 * does. Ids that already start with `s/` and other mount types are kept.
 */
const prefixRailwayCacheMounts = (dockerfile: string, serviceId: string): string =>
  dockerfile.replaceAll(/--mount=([^\s\\]+)/g, (flag, spec: string) => {
    const fields = spec.split(",");
    const value = (key: string) =>
      fields.find((field) => field.startsWith(`${key}=`))?.slice(key.length + 1);
    if (value("type") !== "cache") return flag;
    const id = value("id");
    if (id !== undefined) {
      if (id.startsWith("s/")) return flag;
      const prefixed = fields.map((field) =>
        field.startsWith("id=") ? `id=s/${serviceId}-${id}` : field,
      );
      return `--mount=${prefixed.join(",")}`;
    }
    const target = value("target") ?? value("dst") ?? value("destination");
    return target === undefined ? flag : `--mount=${spec},id=s/${serviceId}-${target}`;
  });

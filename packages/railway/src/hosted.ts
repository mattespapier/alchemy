import { createRequire } from "node:module";
import * as Bundle from "alchemy/Bundle/Bundle";
import {
  matchesPackageRoot,
  normalizeInstallTargets,
  parsePackageRootFromSpecifier,
  resolvePackageInstallIdentity,
  type PackageInstall,
} from "alchemy/Bundle/InstalledPackages";
import { findCwdForBundle, getStableContextDir, resolveMainPath } from "alchemy/Bundle/TempRoot";
import { isScopeEjected, safeHttpEffect, serveAsRequestRoot, type HttpEffect } from "alchemy/Http";
import * as Output from "alchemy/Output";
import type { ResourceBinding } from "alchemy/Resource";
import { createContainerRuntimeContext, type HostRuntimeContext } from "alchemy/Runtime/Process";
import { envString, envStrings, isRedactedMarker } from "alchemy/RuntimeContext";
import { Self } from "alchemy/Self";
import { buildEventTelemetry } from "alchemy/Telemetry";
import {
  copyExtraFiles,
  contextRootOf,
  extraFileDestination,
  hashExtraFiles,
  isContextRootDest,
  posixRelUnder,
  resolveExtraSource,
  type ExtraFile,
} from "alchemy/Util/extraFiles";
import { sha256, sha256Object } from "alchemy/Util/sha256";
import * as Context from "effect/Context";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as EffectHttp from "effect/http/HttpEffect";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Redacted from "effect/Redacted";
import * as Scope from "effect/Scope";
import type * as rolldown from "rolldown";
import { sanitizeRailwayName } from "./Metadata.ts";
import type { MountSpec, ServiceBinding } from "./MountVolume.ts";
import type { serveRailwayRpc } from "./rpc-server.ts";
import { DEFAULT_RPC_PORT } from "./rpc-token.ts";

export type RailwayHostRuntimeContext = HostRuntimeContext;

/**
 * Container host. RPC wrapping lives in `Service.ts` so canvas Functions
 * do not pay for `rpc-server.ts` in the 96KB start command. The generated
 * Service entry is a shim that imports `@alchemy.run/railway/Bootstrap`
 * (Node HTTP) plus the user's `main` — see that module for why.
 */
export const createRailwayHostRuntimeContext = createContainerRuntimeContext;

/**
 * Function runtime: register the fetch handler on `globalThis` instead of
 * booting an HTTP server. The canvas wrapper `Bun.serve`s first so a
 * failed Effect import cannot 502 before the process is bound.
 */
export const createRailwayFunctionRuntimeContext =
  (type: string) =>
  (id: string): HostRuntimeContext => {
    const base = createContainerRuntimeContext(type)(id);
    const rc = {
      ...base,
      serve: ((handler, options) =>
        Effect.gen(function* () {
          if (!globalThis.__ALCHEMY_RUNTIME__) return;
          const callerContext = yield* Effect.context<never>();
          const runtimeContext = Option.isNone(
            Context.getOption(callerContext, HttpClient.HttpClient),
          )
            ? Context.add(
                callerContext,
                HttpClient.HttpClient,
                yield* Effect.provide(HttpClient.HttpClient, FetchHttpClient.layer),
              )
            : callerContext;
          const runPromise = Effect.runPromiseWith(runtimeContext);
          const serveRpc = (globalThis as { __R?: typeof serveRailwayRpc }).__R;
          // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion -- the host provides the request and scope at call time
          const http = handler as HttpEffect;
          const routed = serveRpc !== undefined ? serveRpc(options?.shape ?? {}, http) : http;
          const run = routed.pipe(safeHttpEffect, serveAsRequestRoot);
          (
            globalThis as typeof globalThis & {
              __aFF?: (request: Request) => Promise<Response>;
            }
          ).__aFF = (request: Request) => {
            const scope = Scope.makeUnsafe();
            const withoutBody = request.method === "HEAD";
            return runPromise(
              Effect.gen(function* () {
                const context = yield* Effect.context<never>();
                const telemetry = yield* buildEventTelemetry(context, scope, rc.telemetry);
                return yield* Effect.gen(function* () {
                  let response = yield* run;
                  if (!HttpServerResponse.omitsBody(response, withoutBody)) {
                    response = EffectHttp.scopeTransferToStream(response);
                  }
                  const responseContext = yield* Effect.context<never>();
                  return HttpServerResponse.toWeb(response, {
                    withoutBody,
                    context: responseContext,
                  });
                }).pipe(Effect.provideContext(telemetry));
              }).pipe(
                Effect.provideService(
                  HttpServerRequest.HttpServerRequest,
                  HttpServerRequest.fromWeb(request),
                ),
                Effect.provideService(Scope.Scope, scope),
                // The tracer ends the request span in a later macrotask, so close the scope after
                // it and after the reply unless HttpEffect ejected it to a streaming consumer.
                Effect.onExit((exit) =>
                  Exit.isSuccess(exit) && isScopeEjected(scope)
                    ? Effect.void
                    : Scope.close(scope, exit).pipe(
                        Effect.delay(0),
                        Effect.ignoreCause({ log: "Warn" }),
                        Effect.forkDetach,
                        Effect.asVoid,
                      ),
                ),
                // The error text can hold secrets, so it goes to the deploy logs and the caller
                // gets a fixed body.
                Effect.catchCause((cause) =>
                  Effect.logError(cause).pipe(
                    Effect.as(new Response("Internal Server Error", { status: 500 })),
                  ),
                ),
              ),
            );
          };
        })) as HostRuntimeContext["serve"],
      exports: Effect.sync(() => ({
        program: Effect.void,
      })),
    } as HostRuntimeContext;
    return rc;
  };

export const DEFAULT_BASE_IMAGE = "node:26-slim";
// Defined in rpc-token.ts so a canvas Function bundle never pulls in this module.
export const DEFAULT_PORT = DEFAULT_RPC_PORT;

export interface RailwayBuildOptions extends Bundle.BundleConfig {
  /**
   * Native or Node-only packages to install into the image with
   * `npm install` instead of bundling them. `pg` is CommonJS: Rolldown's
   * interop turns `Client` into a namespace (`The superclass is not a
   * constructor`). Same `build.install` shape as Lambda / Fly.
   *
   * ### Installing native packages
   * **Example:** Externalize and install `pg`
   * ```typescript
   * build: { install: ["pg"] }
   * ```
   */
  readonly install?: PackageInstall;
}

export type { ExtraFile };

export interface HostedProgramProps {
  main: string;
  handler?: string;
  port?: number;
  /**
   * Dockerfile `FROM` for the Effect-native image. Ignored for the
   * public-image path (`props.image` without `main`).
   *
   * @default "node:26-slim"
   */
  image?: string;
  env?: Record<string, any>;
  isExternal?: boolean;
  build?: RailwayBuildOptions;
  /**
   * Extra files/directories copied into `/app` after the bundled entry.
   * Hashed into `code.hash` so asset-only changes rebuild the image.
   */
  extraFiles?: ReadonlyArray<ExtraFile>;
}

const matchesConfiguredExternal = (
  external: rolldown.InputOptions["external"],
  moduleId: string,
  parentId: string | undefined,
  isResolved: boolean,
): boolean => {
  if (external === undefined) return false;
  if (typeof external === "function") {
    return external(moduleId, parentId, isResolved) === true;
  }
  const matchers = Array.isArray(external) ? external : [external];
  return matchers.some((matcher) =>
    typeof matcher === "string" ? matcher === moduleId : matcher.test(moduleId),
  );
};

export class ExtraFileMissing extends Data.TaggedError("Railway.ExtraFileMissing")<{
  source: string;
  dest: string;
}> {
  override get message(): string {
    return `Extra file ${this.source} (to be copied as ${this.dest}) does not exist.`;
  }
}

const dockerfileCopyLines = (files: ReadonlyArray<ExtraFile> | undefined) =>
  (files ?? []).flatMap((file) => {
    const dest = extraFileDestination(file.dest);
    if (isContextRootDest(dest)) return [];
    return [`COPY ${dest} /app/${dest}`];
  });

/**
 * The generated entry for `Railway.Service` containers: a shim importing
 * only `@alchemy.run/railway/Bootstrap` plus the user's `main` — see
 * that module for why the entry never imports alchemy's own dependencies.
 */
const makeNodeBootstrap =
  (handler: string) =>
  (importPath: string): string =>
    `
import { bootstrap } from "@alchemy.run/railway/Bootstrap";

globalThis.__ALCHEMY_RUNTIME__ = true;
const { ${handler}: entrypoint } = await import(${JSON.stringify(importPath)});

await bootstrap(entrypoint);
`;

/**
 * Inner Function module: builds the class layer so `serve` registers
 * `globalThis.__aFF`. The canvas wrapper listens first, then import()s
 * this file.
 */
const makeFunctionBootstrap =
  (handler: string) =>
  (importPath: string): string =>
    `
import { makeEntrypointLayer, RuntimeConfigProviderLive } from "alchemy/Runtime";
import { Stack } from "alchemy/Stack";
import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as FetchHttpClient from "effect/http/FetchHttpClient";

globalThis.__ALCHEMY_RUNTIME__ = true;
const { ${handler}: entrypoint } = await import(${JSON.stringify(importPath)});
const tag = Context.Service(${JSON.stringify(Self.key)});
const layer = makeEntrypointLayer(tag, entrypoint);
const platform = Layer.mergeAll(FetchHttpClient.layer, SecureRandom.layerWebCrypto);
const stack = Layer.effect(
  Stack,
  Effect.all([
    Config.String("ALCHEMY_STACK_NAME"),
    Config.String("ALCHEMY_STAGE")
  ]).pipe(
    Effect.map(([name, stage]) => ({
      name,
      stage,
      bindings: {},
      resources: {}
    }))
  )
);
await Effect.runPromise(
  tag.pipe(
    Effect.provide(
      layer.pipe(
        Layer.provideMerge(stack),
        Layer.provideMerge(platform),
        Layer.provideMerge(RuntimeConfigProviderLive),
      )
    )
  )
);
`;

/** Flatten a binding/env leaf into an env string. Unwraps Redacted. */
export const plainEnvValue = (value: unknown): string | undefined => {
  if (value === undefined || value === null) return undefined;
  if (Redacted.isRedacted(value)) return value.pipe(Redacted.value, plainEnvValue);
  if (typeof value === "string") {
    if (value.startsWith("{")) {
      try {
        const parsed: unknown = JSON.parse(value);
        if (isRedactedMarker(parsed) && typeof parsed.value === "string") {
          const inner = parsed.value;
          return inner.length > 0 ? inner : undefined;
        }
      } catch {
        // plain string that happens to start with `{`
      }
    }
    return value.length > 0 ? value : undefined;
  }
  if (typeof value === "number" || typeof value === "boolean") {
    return String(value);
  }
  return undefined;
};

/** A `packEnvValue` marker (`{"_tag":"Redacted","value":...}`). */
const isPackedRedacted = (value: unknown): value is string => {
  if (typeof value !== "string" || !value.startsWith("{")) return false;
  try {
    return isRedactedMarker(JSON.parse(value));
  } catch {
    return false;
  }
};

/**
 * Like {@link envString}, but `Redacted` leaves and packed markers stay
 * wrapped until `variableUpsert` unwraps them.
 */
const envVariableValue = (value: unknown): string | Redacted.Redacted<string> | undefined => {
  if (isPackedRedacted(value)) return Redacted.make(value);
  const text = envString(value);
  if (text === undefined) return undefined;
  return Redacted.isRedacted(value) ? Redacted.make(text) : text;
};

export const toEnvVariables = (
  env: Readonly<Record<string, unknown>> | undefined,
): Record<string, string | Redacted.Redacted<string>> =>
  Object.fromEntries(
    Object.entries(env ?? {}).flatMap(([key, value]) => {
      const variable = envVariableValue(value);
      return variable === undefined ? [] : [[key, variable]];
    }),
  );

/**
 * `env` as Railway variables. Bound values keep the runtime context's
 * packing, so its `get` can rebuild a `Redacted`.
 */
export const toEnvRecord = envStrings;

const coerceBindingId = (value: unknown): string | undefined => {
  const direct = plainEnvValue(value);
  if (direct !== undefined) return direct;
  if (value != null && typeof value === "object") {
    const record = value as { volumeId?: unknown; id?: unknown };
    return coerceBindingId(record.volumeId) ?? coerceBindingId(record.id);
  }
  return undefined;
};

export const collectBindingState = (bindings: readonly ResourceBinding<ServiceBinding>[]) => {
  const active = bindings.filter(
    (binding: ResourceBinding<ServiceBinding> & { action?: string }) => binding.action !== "delete",
  );
  const env = toEnvVariables(
    active
      .map((binding) => binding?.data?.env)
      .reduce<Record<string, any>>((acc, value) => ({ ...acc, ...value }), {}),
  );
  const mounts: MountSpec[] = [];
  const seen = new Set<string>();
  for (const binding of active) {
    for (const mount of binding?.data?.mounts ?? []) {
      const volumeId = coerceBindingId(mount.volumeId);
      if (volumeId === undefined) continue;
      const key = `${volumeId}:${mount.path}`;
      if (seen.has(key)) continue;
      seen.add(key);
      mounts.push({ volumeId, path: mount.path });
    }
  }
  const rawEndpoint = [...active]
    .reverse()
    .find((binding) => binding?.data?.privateEndpoint !== undefined)?.data?.privateEndpoint;
  const endpoint = Output.isLiteralExpr(rawEndpoint) ? rawEndpoint.value : rawEndpoint;
  const endpointString = plainEnvValue(endpoint);
  const privateEndpoint =
    endpoint === null
      ? null
      : endpointString !== undefined
        ? sanitizeRailwayName(endpointString)
        : undefined;
  return { env, mounts, privateEndpoint };
};

export class FunctionBundleNotSingleFile extends Data.TaggedError(
  "Railway.FunctionBundleNotSingleFile",
)<{
  files: readonly string[];
}> {
  override get message(): string {
    return `Railway Function bundle must be one file, but the bundler produced ${this.files.length}: ${this.files.join(", ")}.`;
  }
}

/**
 * Alchemy could not read the installed version of a package a Function's start
 * command must pin. Railway installs an unpinned import at npm `latest`.
 */
export class FunctionPinUnresolved extends Data.TaggedError("Railway.FunctionPinUnresolved")<{
  packageName: string;
}> {
  override get message(): string {
    return `Railway Function: could not read the installed version of "${this.packageName}" to pin it in the start command. Install it in the project that runs alchemy.`;
  }
}

const decodeBundleText = (content: string | Uint8Array): string =>
  typeof content === "string" ? content : new TextDecoder().decode(content);

const IMPORT_SPEC = /(?:from|import)\s*\(\s*["']([^"']+)["']|(?:from|import)\s+["']([^"']+)["']/g;

// The import scan reads the bundle's text, so it also matches plain strings.
const NPM_PACKAGE_NAME = /^(?:@[a-z0-9-~][a-z0-9-._~]*\/)?[a-z0-9-~][a-z0-9-._~]*$/;

const CANVAS_PINNED = new Set(["effect", "@effect/platform-bun"]);

/** Packages Railway must install; `@effect/platform-node` is stubbed. */
const skipCanvasPin = (root: string): boolean =>
  CANVAS_PINNED.has(root) ||
  root === "alchemy" ||
  root.startsWith("@effect/platform-node") ||
  root.startsWith("@distilled.cloud/");

const collectCanvasPackageRoots = (
  source: string,
  install: Readonly<Record<string, string>>,
): string[] => {
  const roots = new Set<string>(Object.keys(install));
  for (const match of source.matchAll(IMPORT_SPEC)) {
    const spec = match[1] ?? match[2];
    if (spec === undefined) continue;
    const root = parsePackageRootFromSpecifier(spec);
    if (root !== undefined && NPM_PACKAGE_NAME.test(root) && !skipCanvasPin(root)) roots.add(root);
  }
  return [...roots].sort();
};

const readPackageVersion = (
  name: string,
  bases: ReadonlyArray<string> = [import.meta.url],
): string | undefined => {
  for (const base of bases) {
    try {
      const req = createRequire(base);
      const version = (req(`${name}/package.json`) as { version?: string }).version;
      if (typeof version === "string" && version.length > 0) return version;
    } catch {
      continue;
    }
  }
  return undefined;
};

/**
 * Railway installs from the pins with no lockfile, so a range would resolve to
 * the newest release, which can need a newer `effect`.
 */
const readEffectDependencyVersions = (
  name: string,
  bases: ReadonlyArray<string> = [import.meta.url],
) =>
  Effect.gen(function* () {
    const { beside, deps } = yield* Effect.try({
      try: () => {
        for (const base of bases) {
          try {
            const req = createRequire(base);
            const manifestPath = req.resolve(`${name}/package.json`);
            const manifest = req(manifestPath) as { dependencies?: Record<string, string> };
            return {
              beside: createRequire(manifestPath),
              deps: Object.keys(manifest.dependencies ?? {})
                .filter((dep) => dep.startsWith("@effect/"))
                .sort(),
            };
          } catch {
            continue;
          }
        }
        throw new Error(`Could not resolve ${name}/package.json`);
      },
      catch: () => new FunctionPinUnresolved({ packageName: name }),
    });
    return yield* Effect.forEach(deps, (dep) =>
      Effect.try({
        try: () => (beside(`${dep}/package.json`) as { version?: unknown }).version,
        catch: () => new FunctionPinUnresolved({ packageName: dep }),
      }).pipe(
        Effect.flatMap((version) =>
          typeof version === "string" && version.length > 0
            ? Effect.succeed([dep, version] as const)
            : Effect.fail(new FunctionPinUnresolved({ packageName: dep })),
        ),
      ),
    );
  });

const pinImport = (name: string, version?: string): string => {
  const spec =
    version !== undefined && version.length > 0 && version !== "*" ? `${name}@${version}` : name;
  return `import ${JSON.stringify(spec)};`;
};

/** Path of the bundled module inside an uploaded Function image. */
export const FUNCTION_UPLOAD_MODULE_PATH = "/alchemy/i.mjs";

type CanvasModule = { readonly inline: string } | { readonly path: string };

const writeCanvasModule = (module: CanvasModule) =>
  `const u=new URL("./i.mjs",import.meta.url);
await Bun.write(u,${"inline" in module ? JSON.stringify(module.inline) : `Bun.file(${JSON.stringify(module.path)})`});`;

/**
 * Resolve static `import "pkg@version"` pins for a Canvas Function wrapper.
 * Railway's installer installs an unpinned import at npm `latest`, so `effect`
 * and the remaining externals are pinned once and shared by inline and upload wrappers.
 */
const resolveCanvasPins = (
  inner: string,
  install: Readonly<Record<string, string>> = {},
  bases: ReadonlyArray<string> = [import.meta.url],
) =>
  Effect.gen(function* () {
    const usesBun = inner.includes("@effect/platform-bun");
    const effectVersion = yield* Effect.sync(() => readPackageVersion("effect", bases));
    if (effectVersion === undefined) {
      return yield* new FunctionPinUnresolved({ packageName: "effect" });
    }
    const bunVersion = usesBun
      ? yield* Effect.sync(() => readPackageVersion("@effect/platform-bun", bases))
      : undefined;
    if (usesBun && bunVersion === undefined) {
      return yield* new FunctionPinUnresolved({ packageName: "@effect/platform-bun" });
    }
    const bunDependencyPins = usesBun
      ? yield* readEffectDependencyVersions("@effect/platform-bun", bases)
      : [];
    const pinnedBunDeps = new Set(bunDependencyPins.map(([dep]) => dep));
    return yield* Effect.sync(() => {
      const extraPins = collectCanvasPackageRoots(inner, install)
        .filter((name) => !pinnedBunDeps.has(name))
        .map((name) => {
          const requested = install[name];
          const version =
            requested !== undefined && requested !== "*"
              ? requested
              : readPackageVersion(name, bases);
          return pinImport(name, version);
        });
      return [
        pinImport("effect", effectVersion),
        ...(usesBun
          ? [
              pinImport("@effect/platform-bun", bunVersion),
              ...bunDependencyPins.map(([dep, version]) => pinImport(dep, version)),
            ]
          : []),
        ...extraPins,
      ].join("\n");
    });
  });

/**
 * Canvas wrapper that listens first, then import()s the bundled module.
 */
const renderCanvasListener = (pins: string, module: CanvasModule) => `${pins}
const g=globalThis,port=Number(process.env.PORT??3000);
const fail=()=>new Response("Internal Server Error",{status:500});
g.__aFF??=async()=>new Response("");
Bun.serve({hostname:"0.0.0.0",port,development:false,fetch:r=>g.__aFF(r),error(e){console.error(e);return fail();}});
try{
${writeCanvasModule(module)}
await import(u.href);
}catch(e){
console.error(e);
g.__aFF=async()=>fail();
}
`;

const resolveAsyncCanvasPins = (
  inner: string,
  install: Readonly<Record<string, string>> = {},
  bases: ReadonlyArray<string> = [import.meta.url],
) =>
  Effect.sync(() =>
    collectCanvasPackageRoots(inner, install)
      .map((name) => {
        const requested = install[name];
        const version =
          requested !== undefined && requested !== "*"
            ? requested
            : readPackageVersion(name, bases);
        return pinImport(name, version);
      })
      .join("\n"),
  );

/**
 * Canvas wrapper for async (non-Effect) Functions. No Effect pin, no
 * `__aFF` bridge — the user's `export default { fetch }` is the handler,
 * with `process.env` as the second argument (Cloudflare `env`).
 */
const renderAsyncCanvasListener = (pins: string, handler: string, module: CanvasModule) => {
  const handlerLit = JSON.stringify(handler);
  return `${pins}
const port=Number(process.env.PORT??3000);
const fail=()=>new Response("Internal Server Error",{status:500});
try{
${writeCanvasModule(module)}
const m=await import(u.href);
const e=m[${handlerLit}];
const f=typeof e==="function"?e:e?.fetch;
if(typeof f!=="function")throw new Error("async Function missing fetch");
Bun.serve({hostname:"0.0.0.0",port,development:false,fetch:r=>f(r,process.env),error(e){console.error(e);return fail();}});
}catch(e){
console.error(e);
Bun.serve({hostname:"0.0.0.0",port,fetch:fail});
}
`;
};

const isCanvasFunctionExternal = (moduleId: string): boolean => {
  if (moduleId.startsWith("@effect/platform-node")) return false;
  if (moduleId === "node:os") return false;
  return (
    moduleId === "effect" ||
    moduleId.startsWith("effect/") ||
    moduleId.startsWith("@effect/") ||
    moduleId.startsWith("node:") ||
    moduleId === "bun" ||
    moduleId.startsWith("bun:")
  );
};

const STUB_PLATFORM_NODE = "virtual:alchemy-stub-platform-node";

/** Functions run on Bun. Drop `@effect/platform-node` so Railway does not install it. */
const stubPlatformNodePlugin = (): rolldown.Plugin => ({
  name: "alchemy:stub-platform-node",
  resolveId: {
    filter: { id: /^@effect\/platform-node/ },
    handler() {
      return { id: STUB_PLATFORM_NODE, moduleSideEffects: false };
    },
  },
  load: {
    filter: { id: /^virtual:alchemy-stub-platform-node$/ },
    handler() {
      return { code: "export default {};\n", moduleType: "js" };
    },
  },
});

const STUB_NODE_OS = "virtual:alchemy-stub-node-os";

const stubNodeOsPlugin = (): rolldown.Plugin => ({
  name: "alchemy:stub-node-os",
  resolveId: {
    filter: { id: /^node:os$/ },
    handler() {
      return { id: STUB_NODE_OS, moduleSideEffects: false };
    },
  },
  load: {
    filter: { id: /^virtual:alchemy-stub-node-os$/ },
    handler() {
      return {
        code: [
          "export const homedir = () => '/';",
          "export const cpus = () => [];",
          "export const platform = () => 'linux';",
          "export const arch = () => 'x64';",
          "export const tmpdir = () => '/tmp';",
          "export const hostname = () => 'railway';",
          "export const type = () => 'Linux';",
          "export const release = () => '';",
          "export const endianness = () => 'LE';",
          "export default { homedir, cpus, platform, arch, tmpdir, hostname, type, release, endianness };",
          "",
        ].join("\n"),
        moduleType: "js",
      };
    },
  },
});

const createBundleProgram = (
  virtualEntryPlugin: (content: (importPath: string) => string) => rolldown.Plugin,
  options?: {
    output?: Partial<rolldown.OutputOptions>;
    /**
     * Extra unresolved specifiers to leave as imports. Canvas Functions
     * auto-install npm packages; leaving `effect` external keeps the
     * encoded start command smaller.
     */
    canvasExternals?: boolean;
    bootstrap?: (handler: string) => (importPath: string) => string;
    /**
     * Bundle `main` as the entry with no virtual bootstrap. Used for
     * async (non-Effect) canvas Functions (`isExternal`).
     */
    skipVirtualEntry?: boolean;
  },
) =>
  Effect.fn(function* (props: HostedProgramProps) {
    const handler = props.handler ?? "default";
    const realMain = yield* resolveMainPath(props.main);
    const cwd = yield* findCwdForBundle(realMain);
    const bootstrap = (options?.bootstrap ?? makeNodeBootstrap)(handler);
    const requested = yield* normalizeInstallTargets(props.build?.install);
    const installRoots = new Set(Object.keys(requested));
    const configuredExternal = props.build?.input?.external;
    const output = options?.output;
    const canvasExternals = options?.canvasExternals === true;

    const buildBundle = Effect.fn(function* (
      entry: string,
      plugins?: rolldown.RolldownPluginOption,
    ) {
      return yield* Bundle.build(
        {
          ...props.build?.input,
          input: entry,
          cwd,
          platform: "node",
          external: (moduleId, parentId, isResolved) => {
            if (moduleId === "bun" || moduleId.startsWith("bun:")) return true;
            if (canvasExternals && isCanvasFunctionExternal(moduleId)) {
              return true;
            }
            for (const root of installRoots) {
              if (matchesPackageRoot(moduleId, root)) return true;
            }
            return matchesConfiguredExternal(configuredExternal, moduleId, parentId, isResolved);
          },
          resolve: {
            // Hosted images run on Node but must still match the `bun`
            // export of workspace packages (`@distilled.cloud/*`, alchemy).
            // Those maps have no `node` condition — only `bun`/`worker`/
            // `default` — and `default` is `lib/` which is absent in a
            // source checkout. Leaving the specifier unresolved makes
            // rolldown treat it as external, so the container dies with
            // `ERR_MODULE_NOT_FOUND` (the Volume tutorial's FAILED deploy).
            conditionNames: canvasExternals
              ? ["bun", "import", "module", "default"]
              : [...Bundle.BUN_CONDITION_NAMES],
            ...props.build?.input?.resolve,
          },
          plugins: [
            canvasExternals ? stubPlatformNodePlugin() : undefined,
            canvasExternals ? stubNodeOsPlugin() : undefined,
            props.build?.input?.plugins,
            plugins,
          ],
        },
        {
          ...props.build?.output,
          ...output,
          format: "esm",
          sourcemap: output?.sourcemap ?? props.build?.output?.sourcemap ?? false,
          entryFileNames: "index.mjs",
          strictExecutionOrder: true,
          keepNames: !canvasExternals,
        },
        props.build,
      );
    });

    if (props.isExternal === true && options?.skipVirtualEntry !== true) {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const bytes = yield* fs.readFile(realMain);
      const hash = yield* sha256(bytes);
      return {
        files: [{ path: path.basename(realMain), content: bytes }],
        hash,
      };
    }

    const bundleOutput = yield* buildBundle(
      realMain,
      options?.skipVirtualEntry === true ? undefined : virtualEntryPlugin(bootstrap),
    );

    const files = bundleOutput.files.map((file) => ({
      path: file.path,
      content:
        typeof file.content === "string" ? new TextEncoder().encode(file.content) : file.content,
    }));

    return { files, hash: bundleOutput.hash };
  });

/**
 * Bundle an Effect-native Railway.Function into a single TypeScript/JS
 * file for the canvas function runtime. No registry.
 */
export const createRailwayFunctionSupport = ({
  stackName,
  stage,
  virtualEntryPlugin,
}: {
  stackName: string;
  stage: string;
  virtualEntryPlugin: (content: (importPath: string) => string) => rolldown.Plugin;
}) => {
  const alchemyEnv = {
    ALCHEMY_STACK_NAME: stackName,
    ALCHEMY_STAGE: stage,
    ALCHEMY_PHASE: "runtime",
    HOST: "0.0.0.0",
  };

  const bundleProgram = createBundleProgram(virtualEntryPlugin, {
    canvasExternals: true,
    bootstrap: makeFunctionBootstrap,
    output: {
      // dce-only (Bundle.build default) keeps `import … from "effect/…"`
      // readable so Railway's AST installer sees Effect 4 pins. Full
      // minify still 502s: npm `effect` is 3.x without those subpaths.
      codeSplitting: false,
    },
  });

  const asyncBundleProgram = createBundleProgram(virtualEntryPlugin, {
    canvasExternals: true,
    skipVirtualEntry: true,
    output: { codeSplitting: false },
  });

  const bundleToSource = Effect.fn(function* (props: HostedProgramProps) {
    const path = yield* Path.Path;
    const realMain = yield* resolveMainPath(props.main);
    const cwd = yield* findCwdForBundle(realMain);
    const bases = [path.join(cwd, "package.json"), import.meta.url];
    const bundled =
      props.isExternal === true ? yield* asyncBundleProgram(props) : yield* bundleProgram(props);
    if (bundled.files.length !== 1) {
      return yield* new FunctionBundleNotSingleFile({
        files: bundled.files.map((file) => file.path),
      });
    }
    const inner = decodeBundleText(bundled.files[0]!.content);
    const install = yield* normalizeInstallTargets(props.build?.install);
    const pins =
      props.isExternal === true
        ? yield* resolveAsyncCanvasPins(inner, install, bases)
        : yield* resolveCanvasPins(inner, install, bases);
    const render = (module: CanvasModule) =>
      props.isExternal === true
        ? renderAsyncCanvasListener(pins, props.handler ?? "default", module)
        : renderCanvasListener(pins, module);
    const source = render({ inline: inner });
    const hash = yield* sha256(source);
    const upload = {
      source: render({ path: FUNCTION_UPLOAD_MODULE_PATH }),
      module: inner,
    };
    return { source, hash, upload };
  });

  const hash = Effect.fn(function* (props: HostedProgramProps) {
    const bundled = yield* bundleToSource(props);
    return bundled.hash;
  });

  return { alchemyEnv, bundleProgram, bundleToSource, hash };
};

const generateDockerfile = (
  props: HostedProgramProps,
  hasChunks: boolean,
  install?: Record<string, string>,
  entryRel?: string,
) => {
  const port = props.port ?? DEFAULT_PORT;
  const lines = [`FROM ${props.image ?? DEFAULT_BASE_IMAGE}`, `WORKDIR /app`];
  if (install !== undefined && Object.keys(install).length > 0) {
    lines.push(
      `COPY package.json /app/package.json`,
      `RUN npm install --omit=dev --no-fund --no-audit`,
    );
  }
  if (props.isExternal === true) {
    lines.push(`COPY . /app`);
    const entry = entryRel !== undefined && entryRel.length > 0 ? entryRel : "serve-node.mjs";
    lines.push(
      `ENV PORT=${String(port)}`,
      `ENV HOST=0.0.0.0`,
      `EXPOSE ${String(port)}`,
      `ENTRYPOINT ["node", ${JSON.stringify(`/app/${entry}`)}]`,
    );
    return `${lines.join("\n")}\n`;
  }
  lines.push(`COPY index.mjs /app/index.mjs`);
  if (hasChunks) {
    lines.push(`COPY *.js /app/`);
  }
  lines.push(...dockerfileCopyLines(props.extraFiles));
  lines.push(
    `ENV PORT=${String(port)}`,
    `ENV HOST=0.0.0.0`,
    `EXPOSE ${String(port)}`,
    `ENTRYPOINT ["node", "/app/index.mjs"]`,
  );
  return `${lines.join("\n")}\n`;
};

const installManifest = (dependencies: Record<string, string>) =>
  `${JSON.stringify({ private: true, type: "module", dependencies }, null, 2)}\n`;

export const createRailwayHostedSupport = ({
  stackName,
  stage,
  virtualEntryPlugin,
  dotAlchemy,
}: {
  stackName: string;
  stage: string;
  virtualEntryPlugin: (content: (importPath: string) => string) => rolldown.Plugin;
  dotAlchemy: string;
}) => {
  const alchemyEnv = {
    ALCHEMY_STACK_NAME: stackName,
    ALCHEMY_STAGE: stage,
    ALCHEMY_PHASE: "runtime",
    HOST: "0.0.0.0",
  };

  const bundleProgram = createBundleProgram(virtualEntryPlugin);

  const computeCodeHash = Effect.fn(function* (props: HostedProgramProps) {
    const bundled = yield* bundleProgram(props);
    const realMain = yield* resolveMainPath(props.main);
    const cwd = yield* findCwdForBundle(realMain);
    const requested = yield* normalizeInstallTargets(props.build?.install);
    const identity =
      Object.keys(requested).length > 0
        ? yield* resolvePackageInstallIdentity({ cwd, requested })
        : undefined;
    const install =
      identity !== undefined && Object.keys(identity.resolved).length > 0
        ? identity.resolved
        : undefined;
    const packageJson = install === undefined ? undefined : installManifest(install);
    const path = yield* Path.Path;
    const extras = props.extraFiles ?? [];
    const root = contextRootOf(realMain, extras, path, (source) =>
      resolveExtraSource(source, path),
    );
    const entryRel =
      props.isExternal === true
        ? (posixRelUnder(root, realMain, path) ?? path.basename(realMain))
        : undefined;
    const dockerfile = generateDockerfile(props, bundled.files.length > 1, install, entryRel);
    const extraFiles = yield* hashExtraFiles(props.extraFiles);
    const codeHash = (yield* sha256Object({
      bundleHash: bundled.hash,
      dockerfile,
      packageJson,
      extraFiles,
      extraFilesIncludesNodeModules: true,
    })).slice(0, 16);
    return { bundled, dockerfile, codeHash, packageJson };
  });

  /**
   * Write the generated Dockerfile + bundled entry + extraFiles into a
   * stable context directory. Railway builds this; Alchemy does not.
   */
  const writeContext = Effect.fn(function* (input: {
    id: string;
    props: HostedProgramProps;
    hashed: {
      bundled: {
        files: ReadonlyArray<{ path: string; content: string | Uint8Array }>;
      };
      dockerfile: string;
      packageJson: string | undefined;
    };
  }) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const realMain = yield* resolveMainPath(input.props.main);
    const contextDir = yield* getStableContextDir(realMain, dotAlchemy, `${input.id}-image`);
    if (yield* fs.exists(contextDir)) {
      yield* fs.remove(contextDir, { recursive: true });
    }
    yield* fs.makeDirectory(contextDir, { recursive: true });
    const files: Array<{ path: string; content: string | Uint8Array }> = [
      { path: "Dockerfile", content: input.hashed.dockerfile },
      ...(input.props.isExternal === true
        ? []
        : input.hashed.bundled.files.map((file, index) => ({
            path: index === 0 ? "index.mjs" : file.path,
            content: file.content,
          }))),
    ];
    if (input.hashed.packageJson !== undefined) {
      files.push({
        path: "package.json",
        content: input.hashed.packageJson,
      });
    }
    for (const file of files) {
      const fullPath = path.join(contextDir, file.path);
      yield* fs.makeDirectory(path.dirname(fullPath), { recursive: true });
      if (typeof file.content === "string") {
        yield* fs.writeFileString(fullPath, file.content);
      } else {
        yield* fs.writeFile(fullPath, file.content);
      }
    }
    yield* copyExtraFiles(contextDir, input.props.extraFiles, {
      onMissing: (file) => new ExtraFileMissing(file),
    });
    if (input.props.isExternal === true) {
      const extras = input.props.extraFiles ?? [];
      const root = contextRootOf(realMain, extras, path, (source) =>
        resolveExtraSource(source, path),
      );
      const entryRel = posixRelUnder(root, realMain, path) ?? path.basename(realMain);
      const dest = path.join(contextDir, entryRel);
      if (!(yield* fs.exists(dest))) {
        yield* fs.makeDirectory(path.dirname(dest), { recursive: true });
        const contents = yield* fs.readFile(realMain);
        yield* fs.writeFile(dest, contents);
      }
    }
    return contextDir;
  });

  const hash = Effect.fn(function* (props: HostedProgramProps) {
    const { codeHash } = yield* computeCodeHash(props);
    return codeHash;
  });

  return {
    alchemyEnv,
    bundleProgram,
    computeCodeHash,
    writeContext,
    hash,
  };
};

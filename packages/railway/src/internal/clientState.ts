import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  Credentials,
  type Config as CredentialsConfig,
  Railway,
  type Environment as RailwayEnvironment,
  type Project as RailwayProject,
  type Service as RailwayService,
  type VolumeInstanceBackupScheduleKind,
} from "@distilled.cloud/railway";
import { sha256 } from "alchemy/Util/sha256";
import * as Cache from "effect/Cache";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Hash from "effect/Hash";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

class SingleflightKey<Arg> implements Equal.Equal {
  constructor(
    readonly scopedKey: string,
    readonly arg: Arg,
  ) {}

  [Equal.symbol](that: Equal.Equal): boolean {
    return that instanceof SingleflightKey && this.scopedKey === that.scopedKey;
  }

  [Hash.symbol](): number {
    return Hash.string(this.scopedKey);
  }
}

/**
 * Compute a SHA-256 hex digest identifying a resolved Railway `Credentials`
 * value (`apiBaseUrl`, `tokenKind`, and `token`) without retaining the raw
 * secret in memory.
 */
export const credentialDigestOf = (resolved: CredentialsConfig): Effect.Effect<string> =>
  sha256(`${resolved.apiBaseUrl}\0${resolved.tokenKind}\0${Redacted.value(resolved.token)}`);

/**
 * Construct an Effect `Cache`-backed in-flight request coalescer
 * (`timeToLive: () => Duration.zero`, `requireServicesAt: "lookup"`).
 *
 * Concurrent callers executing with the same SHA-256 `Credentials` digest and
 * logical key share a single pending lookup fiber with reference-counted
 * interruption (`effect/Cache`), so interrupting one awaiting fiber never
 * cancels other awaiting fibers. Entries evict immediately on completion
 * (`Duration.zero`), so sequential calls, `Effect.repeat`, and `Effect.retry`
 * always execute a fresh read, and callers with distinct `Credentials` never
 * share in-flight results.
 */
export const makeSingleflight = <Arg, A, E, R>(options: {
  readonly key: (arg: Arg) => string;
  readonly lookup: (arg: Arg) => Effect.Effect<A, E, R>;
  readonly capacity?: number;
}): Effect.Effect<(arg: Arg) => Effect.Effect<A, E, R>> =>
  Effect.gen(function* () {
    const cache = yield* Cache.makeWith(
      (entry: SingleflightKey<Arg>) => options.lookup(entry.arg),
      {
        capacity: options.capacity ?? 256,
        requireServicesAt: "lookup",
        timeToLive: () => Duration.zero,
      },
    );
    return Effect.fnUntraced(function* (arg: Arg) {
      const credentialsOption = yield* Effect.serviceOption(Credentials);
      if (Option.isNone(credentialsOption)) {
        return yield* Cache.get(
          cache,
          new SingleflightKey(`no-credentials\0${options.key(arg)}`, arg),
        );
      }
      const resolved = yield* Effect.result(credentialsOption.value);
      if (Result.isFailure(resolved)) {
        return yield* options.lookup(arg);
      }
      const digest = yield* credentialDigestOf(resolved.success);
      return yield* Cache.get(cache, new SingleflightKey(`${digest}\0${options.key(arg)}`, arg));
    });
  });

type KeyedLock = <A, E, R>(key: string, effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>;

const makeKeyedLockUnsafe = (): KeyedLock => {
  const gates = new Map<string, { readonly sem: Semaphore.Semaphore; active: number }>();
  return <A, E, R>(key: string, effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        const existing = gates.get(key);
        if (existing !== undefined) {
          existing.active += 1;
          return existing.sem;
        }
        const sem = Semaphore.makeUnsafe(1);
        gates.set(key, { sem, active: 1 });
        return sem;
      }),
      (sem) => Semaphore.withPermits(sem, 1)(effect),
      () =>
        Effect.sync(() => {
          const entry = gates.get(key);
          if (entry === undefined) return;
          if (entry.active <= 1) {
            gates.delete(key);
          } else {
            entry.active -= 1;
          }
        }),
    );
};

export interface VolumeScheduleSetter {
  readonly instanceId: string;
  readonly kinds: readonly VolumeInstanceBackupScheduleKind[];
}

export const queryEnvironmentConfig = Query.fn((args: { id: string; projectId?: string }) => ({
  config: Railway.environment({
    id: args.id,
    ...(args.projectId !== undefined && args.projectId.length > 0
      ? { projectId: args.projectId }
      : {}),
  }).config,
}));

export const queryIacPartials = Query.fn((id: string) => {
  const environment = Railway.environment({ id });
  return {
    deletedAt: environment.deletedAt,
    iacPartials: environment.iacPartials,
    configEtag: environment.configEtag,
  };
});

const claimEnvironmentFields = <E>(environment: Query<RailwayEnvironment, E>) => ({
  id: environment.id,
  name: environment.name,
  projectId: environment.projectId,
  isEphemeral: environment.isEphemeral,
  deletedAt: environment.deletedAt,
  iacPartials: environment.iacPartials,
});

export type RawClaimEnvironment = UnwrapPlan<ReturnType<typeof claimEnvironmentFields>>;

export const queryProjectClaimEnvironments = (projectId: string) =>
  Stream.runCollect(
    Query.items(
      Railway.project({ id: projectId })
        .environments({ first: 50 })
        .pipe(Query.map(claimEnvironmentFields)),
    ),
  ).pipe(Effect.map((items) => Array.from(items)));
const rawProjectFields = <E>(project: Query<RailwayProject, E>) => ({
  id: project.id,
  name: project.name,
  description: project.description,
  workspaceId: project.workspaceId,
  primaryEnvironmentId: project.primaryEnvironmentId,
  baseEnvironmentId: project.baseEnvironmentId,
  createdAt: project.createdAt,
  deletedAt: project.deletedAt,
});

const queryWorkspaceProjects = (workspaceId: string) =>
  Stream.runCollect(
    Query.items(
      Railway.projects({ workspaceId, first: 50, includeDeleted: false }).pipe(
        Query.map(rawProjectFields),
      ),
    ),
  ).pipe(Effect.map((items) => Array.from(items)));

export const queryWorkspaceProjectsWithEnvironments = (workspaceId: string) =>
  Stream.runCollect(
    Query.items(
      Railway.projects({ workspaceId, first: 50, includeDeleted: false }).pipe(
        Query.map((project) => ({
          ...rawProjectFields(project),
          environments: project.environments({ first: 50 }).pipe(Query.map(claimEnvironmentFields)),
        })),
      ),
    ),
  ).pipe(Effect.map((items) => Array.from(items)));

const rawServiceFields = <E>(service: Query<RailwayService, E>) => ({
  id: service.id,
  name: service.name,
  deletedAt: service.deletedAt,
});

const queryProjectServices = (projectId: string) =>
  Stream.runCollect(
    Query.items(
      Railway.project({ id: projectId }).services({ first: 50 }).pipe(Query.map(rawServiceFields)),
    ),
  ).pipe(Effect.map((items) => Array.from(items)));

// Railway enforces independent 1-per-30s workspace rate-limit buckets for
// `projectCreate` and `environmentCreate`, plus a workspace volume-create burst
// limit, so concurrent stacks and test files in one process contend for those
// windows across separate Layer instances. Lazily initialize each process-wide
// gate on first use (no module-top-level `Effect.runSync` on import) and key
// per credential digest so sibling stacks wait on the quota window rather than
// racing each other's retry budget.
let volumeCreateGate: KeyedLock | undefined;
export const withVolumeCreateGate: KeyedLock = (key, effect) =>
  Effect.suspend(() => (volumeCreateGate ??= makeKeyedLockUnsafe())(key, effect));

export type CreateGate = <A, E, R>(
  digest: string,
  run: (
    readLastAcceptedAt: Effect.Effect<number | undefined>,
    recordAcceptedAt: (acceptedAt: number) => Effect.Effect<void>,
  ) => Effect.Effect<A, E, R>,
) => Effect.Effect<A, E, R>;

const makeCreateGateUnsafe = (): CreateGate => {
  const createGateLock = makeKeyedLockUnsafe();
  const createTimestamps = new Map<string, number>();

  return <A, E, R>(
    digest: string,
    run: (
      readLastAcceptedAt: Effect.Effect<number | undefined>,
      recordAcceptedAt: (acceptedAt: number) => Effect.Effect<void>,
    ) => Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E, R> =>
    createGateLock(
      digest,
      run(
        Effect.sync(() => createTimestamps.get(digest)),
        (acceptedAt) =>
          Effect.sync(() => {
            createTimestamps.set(digest, acceptedAt);
          }),
      ),
    );
};

let projectCreateGate: CreateGate | undefined;
export const withProjectCreateGate: CreateGate = (digest, run) =>
  Effect.suspend(() => (projectCreateGate ??= makeCreateGateUnsafe())(digest, run));

let environmentCreateGate: CreateGate | undefined;
export const withEnvironmentCreateGate: CreateGate = (digest, run) =>
  Effect.suspend(() => (environmentCreateGate ??= makeCreateGateUnsafe())(digest, run));

export interface CachedSandboxSession {
  readonly token: Redacted.Redacted<string>;
  readonly baseUrl: string;
  readonly expiresAtMs: number;
}

export interface SandboxSessionCache {
  readonly entries: Ref.Ref<ReadonlyMap<string, CachedSandboxSession>>;
  readonly withKeyLock: KeyedLock;
}

export const makeSandboxSessionCache: Effect.Effect<SandboxSessionCache> = Effect.map(
  Ref.make<ReadonlyMap<string, CachedSandboxSession>>(new Map()),
  (entries): SandboxSessionCache => ({
    entries,
    withKeyLock: makeKeyedLockUnsafe(),
  }),
);

interface RailwayClientStateShape {
  readonly readEnvironmentConfig: typeof queryEnvironmentConfig;
  readonly readIacPartials: typeof queryIacPartials;
  readonly readProjectClaimEnvironments: typeof queryProjectClaimEnvironments;
  readonly readWorkspaceProjects: typeof queryWorkspaceProjects;
  readonly readWorkspaceProjectsWithEnvironments: typeof queryWorkspaceProjectsWithEnvironments;
  readonly readProjectServices: typeof queryProjectServices;
  readonly getEnvWriteSeq: (environmentId: string) => Effect.Effect<number>;
  readonly bumpEnvWriteSeq: (environmentId: string) => Effect.Effect<void>;
  readonly withEnvironmentConfigLock: KeyedLock;
  readonly withKeyedLock: KeyedLock;
  readonly withVolumeAttachLock: KeyedLock;
  readonly withVolumeScheduleLock: KeyedLock;
  readonly withVariableLock: KeyedLock;
  readonly observedForeignPartials: Ref.Ref<Readonly<Record<string, string>>>;
  readonly variableClaims: Ref.Ref<Readonly<Record<string, ReadonlyArray<string>>>>;
  readonly hydratedVariableStacks: Ref.Ref<Readonly<Record<string, boolean>>>;
  readonly volumeScheduleSetters: Ref.Ref<
    Readonly<Record<string, Readonly<Record<string, VolumeScheduleSetter>>>>
  >;
  readonly sandboxSessionCache: SandboxSessionCache;
}

export class RailwayClientState extends Context.Service<
  RailwayClientState,
  RailwayClientStateShape
>()("Railway::ClientState") {}

export const RailwayClientStateLive = Layer.effect(
  RailwayClientState,
  Effect.gen(function* () {
    const envWriteSeq = yield* Ref.make<Readonly<Record<string, number>>>({});
    const getEnvWriteSeq = (environmentId: string) =>
      Ref.get(envWriteSeq).pipe(
        Effect.map((table) => (Object.hasOwn(table, environmentId) ? table[environmentId]! : 0)),
      );
    const bumpEnvWriteSeq = (environmentId: string) =>
      environmentId.length === 0
        ? Effect.void
        : Ref.update(envWriteSeq, (table) => ({
            ...table,
            [environmentId]: (Object.hasOwn(table, environmentId) ? table[environmentId]! : 0) + 1,
          }));

    const readEnvironmentConfigBySeq = yield* makeSingleflight({
      key: (args: { readonly id: string; readonly projectId?: string; readonly seq: number }) =>
        `${args.id}\0${args.projectId ?? ""}\0${args.seq}`,
      lookup: (args: { readonly id: string; readonly projectId?: string; readonly seq: number }) =>
        queryEnvironmentConfig(
          args.projectId !== undefined
            ? { id: args.id, projectId: args.projectId }
            : { id: args.id },
        ),
    });
    const readEnvironmentConfig: typeof queryEnvironmentConfig = (args) =>
      getEnvWriteSeq(args.id).pipe(
        Effect.flatMap((seq) => readEnvironmentConfigBySeq({ ...args, seq })),
      );
    const readIacPartialsBySeq = yield* makeSingleflight({
      key: (args: { readonly id: string; readonly seq: number }) => `${args.id}\0${args.seq}`,
      lookup: (args: { readonly id: string; readonly seq: number }) => queryIacPartials(args.id),
    });
    const readIacPartials: typeof queryIacPartials = (id: string) =>
      getEnvWriteSeq(id).pipe(Effect.flatMap((seq) => readIacPartialsBySeq({ id, seq })));
    const readProjectClaimEnvironments = yield* makeSingleflight({
      key: (projectId: string) => projectId,
      lookup: queryProjectClaimEnvironments,
    });
    const readWorkspaceProjects = yield* makeSingleflight({
      key: (workspaceId: string) => workspaceId,
      lookup: queryWorkspaceProjects,
      capacity: 64,
    });
    const readWorkspaceProjectsWithEnvironments = yield* makeSingleflight({
      key: (workspaceId: string) => workspaceId,
      lookup: queryWorkspaceProjectsWithEnvironments,
      capacity: 64,
    });
    const readProjectServices = yield* makeSingleflight({
      key: (projectId: string) => projectId,
      lookup: queryProjectServices,
    });

    const rawEnvironmentConfigLock = makeKeyedLockUnsafe();
    const withEnvironmentConfigLock: KeyedLock = (key, effect) => {
      const targetEnvId = key.startsWith("staging:") ? key.slice("staging:".length) : key;
      return rawEnvironmentConfigLock(
        key,
        effect.pipe(Effect.ensuring(bumpEnvWriteSeq(targetEnvId))),
      );
    };
    const withKeyedLock = makeKeyedLockUnsafe();
    const withVolumeAttachLock = makeKeyedLockUnsafe();
    const withVolumeScheduleLock = makeKeyedLockUnsafe();
    const withVariableLock = makeKeyedLockUnsafe();

    const observedForeignPartials = yield* Ref.make<Readonly<Record<string, string>>>({});
    const variableClaims = yield* Ref.make<Readonly<Record<string, ReadonlyArray<string>>>>({});
    const hydratedVariableStacks = yield* Ref.make<Readonly<Record<string, boolean>>>({});
    const volumeScheduleSetters = yield* Ref.make<
      Readonly<Record<string, Readonly<Record<string, VolumeScheduleSetter>>>>
    >({});
    const sandboxSessionCache = yield* makeSandboxSessionCache;

    return {
      readEnvironmentConfig,
      readIacPartials,
      readProjectClaimEnvironments,
      readWorkspaceProjects,
      readWorkspaceProjectsWithEnvironments,
      readProjectServices,
      getEnvWriteSeq,
      bumpEnvWriteSeq,
      withEnvironmentConfigLock,
      withKeyedLock,
      withVolumeAttachLock,
      withVolumeScheduleLock,
      withVariableLock,
      observedForeignPartials,
      variableClaims,
      hydratedVariableStacks,
      volumeScheduleSetters,
      sandboxSessionCache,
    };
  }),
);

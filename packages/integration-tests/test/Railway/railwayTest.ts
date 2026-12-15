import * as Railway from "@alchemy.run/railway";
import type { Project } from "@alchemy.run/railway/Project";
import { Environment } from "@alchemy.run/railway/ProjectEnvironment";
import type { Limit, TestOptions } from "@alchemy.run/test";
import * as Test from "@alchemy.run/test/Alchemy";
import * as Alchemy from "alchemy";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Schedule from "effect/Schedule";
import * as Semaphore from "effect/Semaphore";
import { railwayApi } from "./limit.ts";
import { partitionLeftovers, readPartitionContents } from "./partitionLeftovers.ts";
import { suiteProject, suiteProjectAttributes } from "./suiteProject.ts";

/**
 * How many tests that create a Railway environment run at once, across all
 * files.
 *
 * Railway allows one environment create per 30 seconds per workspace, and a
 * test waiting at the provider's create gate spends its own timeout, while
 * time queued for a slot does not count. Two slots keep a test at most one
 * create behind. The `0-` prefix sorts before `railway-api` so a test queued
 * for a create slot does not hold an API permit while waiting. Every Railway
 * suite that creates an environment uses {@link makeRailwayTest}, and an
 * environment create made by hand goes through `waitOutEnvironmentCreateRateLimit`.
 */
export const environmentCreate: Limit = {
  label: "0-railway:environment-create",
  permits: 2,
};

/**
 * Cap simultaneous shared `Partition` environments across files so a full
 * standalone `pnpm test:integration` run does not open dozens of environments
 * inside `alchsuite-testlive` at once.
 */
const MAX_ACTIVE_PARTITIONS = 4;
const activePartitionsGate = Semaphore.makeUnsafe(MAX_ACTIVE_PARTITIONS);
// Pace beforeAll PartitionStack deploys one at a time so shared-partition files do not pile onto test.provider cases at the 30s workspace create gate.
const partitionCreateGate = Semaphore.makeUnsafe(1);
const PARTITION_QUEUE_TIMEOUT_MS = 7_200_000;
const PARTITION_DEPLOY_TIMEOUT = "5 minutes";
const DEFAULT_CASE_TIMEOUT_MS = 120_000;
const ABANDONED_SETTLE_MS = 12_000;

const withLimits = (
  options: TestOptions | undefined,
  ...limits: ReadonlyArray<Limit | string>
): TestOptions => {
  if (options === undefined) return { exclusive: limits };
  if (typeof options === "number") return { timeout: options, exclusive: limits };
  const own = options.exclusive;
  if (own === true) return options;
  if (own === undefined || own === false) return { ...options, exclusive: limits };
  return { ...options, exclusive: [...(Array.isArray(own) ? own : [own]), ...limits] };
};

const caseTimeoutMs = (options: TestOptions | undefined): number =>
  typeof options === "number" ? options : (options?.timeout ?? DEFAULT_CASE_TIMEOUT_MS);

const buildRailwayTest = (
  options: Test.MakeOptions,
  trackAttempt?: <A, E, R>(
    timeoutMs: number,
    effect: Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E, R>,
) => {
  const raw = Test.make(options);
  const base = raw.test.provider;
  const wrapProviderFn = (
    fn: Parameters<typeof base>[1],
    opts: TestOptions | undefined,
  ): Parameters<typeof base>[1] => {
    if (trackAttempt === undefined) return fn;
    const timeoutMs = caseTimeoutMs(opts);
    return (stack) => trackAttempt(timeoutMs, fn(stack));
  };
  const wrapTestEff = <A, R>(
    eff: Test.TestEffect<A, R>,
    opts: TestOptions | undefined,
  ): Test.TestEffect<A, R> => {
    if (trackAttempt === undefined) return eff;
    const timeoutMs = caseTimeoutMs(opts);
    return trackAttempt(timeoutMs, eff);
  };
  const provider = ((name, fn, opts) =>
    base(
      name,
      wrapProviderFn(fn, opts),
      withLimits(opts, environmentCreate, railwayApi),
    )) as typeof base;
  provider.skip = base.skip;
  provider.skipIf = (condition) => (name, fn, opts) =>
    base.skipIf(condition)(
      name,
      condition ? fn : wrapProviderFn(fn, opts),
      condition ? opts : withLimits(opts, environmentCreate, railwayApi),
    );
  provider.todo = base.todo;
  const wrappedTest = ((name, eff, opts) =>
    raw.test(name, wrapTestEff(eff, opts), withLimits(opts, railwayApi))) as typeof raw.test;
  wrappedTest.skip = raw.test.skip;
  wrappedTest.skipIf = (condition) => (name, eff, opts) =>
    raw.test.skipIf(condition)(
      name,
      condition ? eff : wrapTestEff(eff, opts),
      condition ? opts : withLimits(opts, railwayApi),
    );
  wrappedTest.only = (name, eff, opts) =>
    raw.test.only(name, wrapTestEff(eff, opts), withLimits(opts, railwayApi));
  wrappedTest.todo = raw.test.todo;
  const test = Object.assign(wrappedTest, { provider });
  const beforeAll: typeof raw.beforeAll = (eff, opts) =>
    raw.beforeAll(eff, withLimits(opts, environmentCreate, railwayApi));
  const afterAll = ((eff, opts) =>
    raw.afterAll(eff, withLimits(opts, railwayApi))) as typeof raw.afterAll;
  afterAll.skipIf = (predicate) => (eff, opts) =>
    raw.afterAll.skipIf(predicate)(eff, predicate ? opts : withLimits(opts, railwayApi));
  return {
    railway: { ...raw, test, beforeAll, afterAll } as Test.TestApi,
    raw,
    base,
    wrapProviderFn,
  };
};

/**
 * `Test.make` for a Railway suite whose stacks create environments: every
 * `test.provider` case and `beforeAll` hook holds a permit of
 * {@link environmentCreate}. Plain `test`
 * cases, which only drive what a `beforeAll` deployed, take none.
 */
export const makeRailwayTest = (options: Test.MakeOptions): Test.TestApi =>
  buildRailwayTest(options).railway;

/**
 * The suite project and a file's shared Partition, typed both as the
 * resources a stack program passes on and as the attributes a test body
 * reads.
 */
export interface SharedPartition {
  readonly project: Project["Attributes"];
  readonly environment: Environment["Attributes"];
}

/** A {@link makeRailwayTest} API whose file shares one Partition environment. */
export interface RailwayPartitionTestApi extends Test.TestApi {
  /**
   * The file's shared Partition and the suite project. Yield it inside an
   * {@link RailwayPartitionTestApi.inPartition} case, in place of
   * `suitePartition`; the environment is not a resource of the case's stack,
   * so the case's destroy leaves it.
   */
  readonly partition: Effect.Effect<
    SharedPartition,
    never,
    Effect.Services<typeof suiteProjectAttributes>
  >;
  /**
   * `test.provider` for a case that runs in {@link partition}. The file's
   * such cases run one at a time, so no two of them deploy into the
   * environment at once (Railway holds one operation lock per environment),
   * and they take no create slot unless their options pass
   * {@link environmentCreate}, for a case that creates an environment besides
   * the Partition.
   * Once a case's body passes, the case fails if the Partition still holds a
   * service, volume, bucket, shared variable or sandbox
   * ({@link partitionLeftovers}).
   */
  readonly inPartition: Test.TestApi["test"]["provider"];
}

class PartitionNotEmpty extends Data.TaggedError("PartitionNotEmpty")<{
  readonly partition: string;
  readonly left: ReadonlyArray<string>;
}> {
  override get message() {
    return `the case left ${this.left.join(", ")} in the shared Partition ${this.partition}; its destroy did not remove them`;
  }
}

const PARTITION_READS = 10;
const PARTITION_READ_GAP = "3 seconds";

// Railway can take seconds to drop a deleted instance, so a non-empty Partition is read again.
const expectPartitionEmpty = (environmentId: string, projectId: string) =>
  readPartitionContents(environmentId, projectId).pipe(
    Effect.flatMap((contents) => {
      const left = partitionLeftovers(contents);
      return left.length === 0
        ? Effect.void
        : Effect.fail(new PartitionNotEmpty({ partition: environmentId, left }));
    }),
    Effect.retry({
      while: (error) => error._tag === "PartitionNotEmpty",
      times: PARTITION_READS - 1,
      schedule: Schedule.spaced(PARTITION_READ_GAP),
    }),
  );

export interface RailwayPartitionOptions {
  /**
   * Deploy a dedicated ephemeral `Railway.Project` for the file instead of
   * `alchsuite-testlive` so `afterAll` deletes the project and any project-level
   * bucket shells created during the file.
   */
  readonly ownProject?: boolean;
}

/**
 * {@link makeRailwayTest} plus one Partition environment for the whole file,
 * deployed in a slotted `beforeAll` and destroyed in `afterAll`, for its
 * {@link RailwayPartitionTestApi.inPartition} cases.
 *
 * Sharing one environment saves the 30-second-per-workspace create gate. A
 * case keeps its own Partition, through `suitePartition` and `test.provider`,
 * when it changes state the whole environment shares: it forks, renames
 * or deletes an environment, writes the environment's config or
 * shared variables, claims addresses in its IaC partials, or counts what the
 * environment holds.
 *
 * `name` names the file's partition stack, unique among the files of the
 * suite, such as `Service` for `Service.test.ts`.
 */
export const makeRailwayPartitionTest = (
  options: Test.MakeOptions,
  name: string,
  partitionOptions?: RailwayPartitionOptions,
): RailwayPartitionTestApi => {
  let holdsPartitionPermit = false;
  let fileAbandoned = false;
  let activeAttempts = 0;
  type AttemptState = {
    closed: boolean;
    timer?: ReturnType<typeof setTimeout>;
  };

  const releasePermit = Effect.suspend(() => {
    if (!holdsPartitionPermit) return Effect.void;
    holdsPartitionPermit = false;
    return activePartitionsGate.release(1).pipe(Effect.asVoid);
  });

  const scheduleAbandonedRelease = () => {
    if (!fileAbandoned || activeAttempts > 0 || !holdsPartitionPermit) return;
    const settle = setTimeout(() => {
      if (fileAbandoned && activeAttempts === 0 && holdsPartitionPermit) {
        Effect.runFork(releasePermit);
      }
    }, 1_000);
    settle.unref?.();
  };

  const armAttemptWatchdog = (attempt: AttemptState, timeoutMs: number) => {
    if (attempt.timer !== undefined) clearTimeout(attempt.timer);
    attempt.timer = setTimeout(() => {
      if (attempt.closed) return;
      attempt.closed = true;
      fileAbandoned = true;
      activeAttempts = Math.max(0, activeAttempts - 1);
      scheduleAbandonedRelease();
    }, timeoutMs + ABANDONED_SETTLE_MS);
    attempt.timer.unref?.();
  };

  // The test runner skips `afterAll` once any timed-out attempt's interrupt exceeds its
  // grace window; tracking each invocation's own AttemptState returns the partition permit
  // even when concurrent cases run in the same file and `afterAll` is skipped.
  const trackAttempt = <A, E, R>(
    timeoutMs: number,
    effect: Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E, R> =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        const attempt: AttemptState = { closed: false };
        activeAttempts += 1;
        armAttemptWatchdog(attempt, timeoutMs);
        return attempt;
      }),
      () => effect,
      (attempt) =>
        Effect.sync(() => {
          if (attempt.closed) return;
          attempt.closed = true;
          if (attempt.timer !== undefined) clearTimeout(attempt.timer);
          activeAttempts = Math.max(0, activeAttempts - 1);
          scheduleAbandonedRelease();
        }),
    );

  const { railway: api, raw, base, wrapProviderFn } = buildRailwayTest(options, trackAttempt);

  const PartitionStack = Alchemy.Stack(
    `RailwayPartition${name}`,
    { providers: Railway.providers(), state: Alchemy.localState() },
    Effect.gen(function* () {
      const project = partitionOptions?.ownProject
        ? yield* Railway.Project("Project")
        : yield* suiteProject;
      const environment = yield* Environment("Partition", { project });
      return { project, environment };
    }),
  );

  // Wait for an active-partition slot before acquiring any API or create permit.
  const deployed = raw.beforeAll(
    Effect.uninterruptibleMask((restore) =>
      restore(activePartitionsGate.take(1)).pipe(
        Effect.flatMap(() => {
          holdsPartitionPermit = true;
          return restore(
            partitionCreateGate.withPermits(1)(
              api.deploy(PartitionStack).pipe(Effect.timeout(PARTITION_DEPLOY_TIMEOUT)),
            ),
          ).pipe(Effect.onExit((exit) => (Exit.isSuccess(exit) ? Effect.void : releasePermit)));
        }),
      ),
    ),
    { exclusive: false, timeout: PARTITION_QUEUE_TIMEOUT_MS },
  );

  raw.afterAll(
    process.env.NO_DESTROY
      ? releasePermit
      : api.destroy(PartitionStack).pipe(Effect.ensuring(releasePermit)),
    { exclusive: railwayApi, timeout: 300_000 },
  );

  const partition = Effect.gen(function* () {
    const out = yield* deployed;
    if (out === undefined) {
      return yield* Effect.die(`the shared Partition of ${name} was not deployed`);
    }
    const project = partitionOptions?.ownProject ? out.project : yield* suiteProjectAttributes;
    return { project, environment: out.environment };
  });
  const exclusive = `railway:partition:${name}`;
  const inFile = (opts: TestOptions | undefined): TestOptions =>
    withLimits(opts, exclusive, railwayApi);
  // A delete bug fails the case here instead of hiding behind afterAll's environment delete.
  const checked =
    (fn: Parameters<typeof base>[1]): Parameters<typeof base>[1] =>
    (stack) =>
      fn(stack).pipe(
        Effect.andThen(partition),
        Effect.flatMap(({ project, environment }) =>
          expectPartitionEmpty(environment.environmentId, project.projectId),
        ),
      );
  const inPartition = ((caseName, fn, opts) =>
    base(caseName, wrapProviderFn(checked(fn), opts), inFile(opts))) as typeof base;
  inPartition.skip = base.skip;
  inPartition.skipIf = (condition) => (caseName, fn, opts) =>
    base.skipIf(condition)(
      caseName,
      condition ? checked(fn) : wrapProviderFn(checked(fn), opts),
      condition ? opts : inFile(opts),
    );
  inPartition.todo = base.todo;
  return { ...api, partition, inPartition };
};

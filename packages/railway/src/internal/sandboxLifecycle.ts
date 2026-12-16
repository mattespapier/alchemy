import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  Railway,
  type Sandbox as RailwaySandbox,
  type SandboxCreateInput,
  type SandboxFailureReason,
  type SandboxTemplateInput,
} from "@distilled.cloud/railway";
import * as Output from "alchemy/Output";
import { CurrentRuntimeContext, sanitizeKey } from "alchemy/RuntimeContext";
import * as Data from "effect/Data";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import { BATCH_PAGE, collect, waitUntilDeleted } from "../GraphQL.ts";
import type { ExecOptions, Sandbox, SandboxProps, SandboxTemplate } from "../Sandbox.ts";
import type { BindingTokenEnvKeys } from "./SandboxHttp.ts";

const sandboxFields = <E>(sandbox: Query<RailwaySandbox, E>) => ({
  id: sandbox.id,
  environmentId: sandbox.environmentId,
  region: sandbox.region,
  status: sandbox.status,
  image: sandbox.image,
  failureReason: sandbox.failureReason,
  idleTimeoutMinutes: sandbox.idleTimeoutMinutes,
  networkIsolation: sandbox.networkIsolation,
  createdAt: sandbox.createdAt,
  domains: sandbox.domains.pipe(
    Query.map((domain) => ({ prefix: domain.prefix, port: domain.port, domain: domain.domain })),
  ),
});

export type CloudSandbox = UnwrapPlan<ReturnType<typeof sandboxFields>>;

export class SandboxNotCreated extends Data.TaggedError("Railway.SandboxNotCreated")<{
  environmentId: string;
}> {
  override get message(): string {
    return `Railway did not return a sandbox in environment ${this.environmentId} after creating it.`;
  }
}

export class SandboxFailed extends Data.TaggedError("Railway.SandboxFailed")<{
  sandboxId: string;
  status: string;
  failureReason?: SandboxFailureReason;
}> {
  override get message(): string {
    return this.failureReason !== undefined
      ? `Railway sandbox ${this.sandboxId} failed with status ${this.status} (${this.failureReason}).`
      : `Railway sandbox ${this.sandboxId} failed with status ${this.status}.`;
  }
}

/** `idleTimeoutMinutes` outside the valid `0` or `1..120` whole-minute range. */
export class SandboxIdleTimeoutInvalid extends Data.TaggedError(
  "Railway.SandboxIdleTimeoutInvalid",
)<{ idleTimeoutMinutes: number }> {
  override get message(): string {
    return `Railway sandbox idleTimeoutMinutes must be a whole number from 0 to 120 (0 disables idle teardown), got ${this.idleTimeoutMinutes}.`;
  }
}

export class SandboxTemplateBuildFailed extends Data.TaggedError(
  "Railway.SandboxTemplateBuildFailed",
)<{ environmentId: string; templateId: string }> {
  override get message(): string {
    return `Railway failed to build sandbox template ${this.templateId} in environment ${this.environmentId}.`;
  }
}

const EXEC_MAX_TIMEOUT_SEC = 604_800;

/** Command timeout outside Railway's valid 0 to 604800 second range (0 disables timeout). */
export class SandboxExecTimeoutInvalid extends Data.TaggedError(
  "Railway.SandboxExecTimeoutInvalid",
)<{ timeoutSec: number }> {
  override get message(): string {
    return `Railway sandbox exec timeout must be a whole number from 0 to ${EXEC_MAX_TIMEOUT_SEC} seconds (0 disables timeout), got ${this.timeoutSec}.`;
  }
}

export const isSandboxGone = (sandbox: CloudSandbox | undefined) =>
  sandbox === undefined || sandbox.status === "DESTROYED";

export const validateIdleTimeoutMinutes = (
  idleTimeoutMinutes: number | undefined,
): Effect.Effect<void, SandboxIdleTimeoutInvalid> => {
  if (idleTimeoutMinutes === undefined) return Effect.void;
  if (!Number.isInteger(idleTimeoutMinutes) || idleTimeoutMinutes < 0 || idleTimeoutMinutes > 120) {
    return Effect.fail(new SandboxIdleTimeoutInvalid({ idleTimeoutMinutes }));
  }
  return Effect.void;
};

export const unwrapVariables = (
  vars: Record<string, string | Redacted.Redacted<string>>,
): Record<string, string> =>
  Object.fromEntries(
    Object.entries(vars).map(([key, value]) => [
      key,
      Redacted.isRedacted(value) ? Redacted.value(value) : value,
    ]),
  );

export const toTemplateInput = (template: SandboxTemplate): SandboxTemplateInput => ({
  ...(template.region !== undefined ? { region: template.region } : {}),
  ...(template.instructions !== undefined ? { instructions: [...template.instructions] } : {}),
  ...(template.name !== undefined ? { name: template.name } : {}),
  ...(template.variables !== undefined
    ? { variables: Redacted.make(unwrapVariables(template.variables)) }
    : {}),
});

export const environmentSandboxes = (environmentId: string) =>
  collect(Railway.sandboxes({ environmentId, first: BATCH_PAGE }).pipe(Query.map(sandboxFields)));

const readSandbox = Query.fn((environmentId: string, id: string) =>
  Railway.sandbox({ environmentId, id }).pipe(Query.map(sandboxFields)),
);

/** Railway answers a missing sandbox with `null`, not an error. */
export const getSandboxById = (environmentId: string, sandboxId: string) =>
  readSandbox(environmentId, sandboxId).pipe(
    Effect.map((sandbox) => (sandbox == null || isSandboxGone(sandbox) ? undefined : sandbox)),
  );

export const waitUntilSandboxRunning = (environmentId: string, sandboxId: string) =>
  getSandboxById(environmentId, sandboxId).pipe(
    Effect.repeat({
      until: (sandbox) =>
        sandbox !== undefined &&
        (sandbox.status === "RUNNING" ||
          sandbox.status === "FAILED" ||
          sandbox.status === "DESTROYING"),
      times: 10,
      schedule: Schedule.spaced("6 seconds"),
    }),
    Effect.flatMap((sandbox) => {
      if (sandbox === undefined) {
        return Effect.fail(new SandboxFailed({ sandboxId, status: "missing" }));
      }
      if (sandbox.status !== "RUNNING") {
        return Effect.fail(
          new SandboxFailed({
            sandboxId,
            status: sandbox.status,
            ...(sandbox.failureReason != null ? { failureReason: sandbox.failureReason } : {}),
          }),
        );
      }
      return Effect.succeed(sandbox);
    }),
  );

export const waitUntilGone = (environmentId: string, sandboxId: string) =>
  waitUntilDeleted(
    "Sandbox",
    sandboxId,
    getSandboxById(environmentId, sandboxId).pipe(Effect.map((sandbox) => sandbox === undefined)),
    10,
  );

const sandboxTemplateBuild = Query.fn((environmentId: string, input: SandboxTemplateInput) => {
  const build = Railway.sandboxTemplateBuildMutation({ environmentId, input });
  return { id: build.id, status: build.status };
});

const sandboxTemplateBuildStatus = Query.fn((environmentId: string, id: string) => {
  const build = Railway.sandboxTemplateBuild({ environmentId, id });
  return { id: build.id, status: build.status };
});

/**
 * Railway keys a recipe build by its content, so a recipe already built is READY
 * at once.
 */
export const buildSandboxTemplate = (environmentId: string, input: SandboxTemplateInput) =>
  Effect.gen(function* () {
    const started = yield* sandboxTemplateBuild(environmentId, input);
    if (started.status === "READY") return started.id;
    if (started.status === "FAILED") {
      return yield* new SandboxTemplateBuildFailed({ environmentId, templateId: started.id });
    }
    yield* sandboxTemplateBuildStatus(environmentId, started.id).pipe(
      Effect.repeat({
        until: (build) => build.status === "READY" || build.status === "FAILED",
        times: 30,
        schedule: Schedule.spaced("3 seconds"),
      }),
      Effect.filterOrFail(
        (build) => build.status === "READY",
        () => new SandboxTemplateBuildFailed({ environmentId, templateId: started.id }),
      ),
    );
    return started.id;
  });

export const sandboxHeartbeatQuery = Query.fn((environmentId: string, id: string) =>
  Railway.sandboxHeartbeat({ environmentId, id }).pipe(Query.map(sandboxFields)),
);

export const sandboxCreateQuery = Query.fn((input: SandboxCreateInput) =>
  sandboxFields(Railway.sandboxCreate({ input })),
);

export const sandboxDestroyQuery = Query.fn((environmentId: string, id: string) =>
  Railway.sandboxDestroy({ environmentId, id }).pipe(Query.map(sandboxFields)),
);

/**
 * Validate inputs, build template instructions when present, create a Railway
 * sandbox, wait until `RUNNING`, and roll back the orphan sandbox on failure.
 */
export const createAndWaitSandbox = <E = never, R = never, E2 = never, R2 = never>(
  environmentId: string,
  input?: Omit<SandboxProps, "environment">,
  hooks?: {
    readonly onCreated?: (created: CloudSandbox) => Effect.Effect<void, E, R>;
    readonly onRollback?: (created: CloudSandbox) => Effect.Effect<void, E2, R2>;
  },
) =>
  Effect.gen(function* () {
    yield* validateIdleTimeoutMinutes(input?.idleTimeoutMinutes);
    if (input?.template?.instructions !== undefined && input.template.instructions.length > 0) {
      const template = toTemplateInput(input.template);
      const region = input.template.region ?? input.region;
      yield* buildSandboxTemplate(environmentId, {
        ...template,
        ...(region !== undefined ? { region } : {}),
      });
    }
    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const created = yield* restore(
          sandboxCreateQuery({
            environmentId,
            ...(input?.image !== undefined ? { image: input.image } : {}),
            ...(input?.registryCredentials !== undefined
              ? {
                  registryCredentials: {
                    username: input.registryCredentials.username,
                    password: input.registryCredentials.password,
                  },
                }
              : {}),
            ...(input?.idleTimeoutMinutes !== undefined
              ? { idleTimeoutMinutes: input.idleTimeoutMinutes }
              : {}),
            ...(input?.networkIsolation !== undefined
              ? { networkIsolation: input.networkIsolation }
              : {}),
            ...(input?.region !== undefined ? { region: input.region } : {}),
            ...(input?.publicDomains !== undefined
              ? { publicDomains: [...input.publicDomains] }
              : {}),
            ...(input?.resources !== undefined ? { resources: input.resources } : {}),
            ...(input?.sourceSandboxId !== undefined
              ? { sourceSandboxId: input.sourceSandboxId }
              : {}),
            ...(input?.template !== undefined ? { template: toTemplateInput(input.template) } : {}),
            ...(input?.variables !== undefined
              ? { variables: Redacted.make(unwrapVariables(input.variables)) }
              : {}),
          }),
        );
        if (isSandboxGone(created)) {
          return yield* new SandboxNotCreated({ environmentId });
        }
        return yield* restore(
          Effect.gen(function* () {
            if (hooks?.onCreated !== undefined) {
              yield* hooks.onCreated(created);
            }
            if (created.status === "RUNNING") return created;
            if (created.status === "FAILED" || created.status === "DESTROYING") {
              return yield* new SandboxFailed({
                sandboxId: created.id,
                status: created.status,
                ...(created.failureReason != null ? { failureReason: created.failureReason } : {}),
              });
            }
            return yield* waitUntilSandboxRunning(environmentId, created.id);
          }),
        ).pipe(
          Effect.onExit((exit) =>
            Exit.isSuccess(exit)
              ? Effect.void
              : Effect.uninterruptible(
                  sandboxDestroyQuery(environmentId, created.id).pipe(
                    Effect.andThen(
                      hooks?.onRollback !== undefined ? hooks.onRollback(created) : Effect.void,
                    ),
                    Effect.catchCause((cause) =>
                      Effect.logWarning(
                        `Failed to roll back orphan Railway sandbox ${created.id}`,
                        cause,
                      ),
                    ),
                  ),
                ),
          ),
        );
      }),
    );
  });

export const validateTimeoutSec = (
  timeoutSec: number | undefined,
): Effect.Effect<number | undefined, SandboxExecTimeoutInvalid> => {
  if (timeoutSec === undefined) return Effect.succeed(undefined);
  if (!Number.isInteger(timeoutSec) || timeoutSec < 0 || timeoutSec > EXEC_MAX_TIMEOUT_SEC) {
    return Effect.fail(new SandboxExecTimeoutInvalid({ timeoutSec }));
  }
  return Effect.succeed(timeoutSec);
};

export const resolveExecTimeout = (
  input: Duration.Input | undefined,
): Effect.Effect<
  { readonly timeoutSec: number | undefined; readonly timeoutMs: number | undefined },
  SandboxExecTimeoutInvalid
> => {
  if (input === undefined) {
    return Effect.succeed({ timeoutSec: undefined, timeoutMs: undefined });
  }
  if (typeof input === "number" && (Number.isNaN(input) || input < 0)) {
    return Effect.fail(new SandboxExecTimeoutInvalid({ timeoutSec: input }));
  }
  const parsed = Duration.fromInput(input);
  if (Option.isNone(parsed)) {
    return Effect.fail(new SandboxExecTimeoutInvalid({ timeoutSec: Number.NaN }));
  }
  const duration = parsed.value;
  if (!Duration.isFinite(duration) || Duration.isZero(duration)) {
    return Effect.succeed({ timeoutSec: 0, timeoutMs: undefined });
  }
  const ms = Duration.toMillis(duration);
  if (ms < 0) {
    return Effect.fail(new SandboxExecTimeoutInvalid({ timeoutSec: ms / 1000 }));
  }
  const timeoutSec = Math.max(1, Math.ceil(ms / 1000));
  return Effect.map(validateTimeoutSec(timeoutSec), (valid) => ({
    timeoutSec: valid,
    timeoutMs: Math.ceil(ms),
  }));
};

/**
 * The host env keys that carry one Sandbox's id, environment id, and optional
 * per-binding token and token kind.
 */
export const sandboxEnvKeys = (sandbox: Pick<Sandbox, "LogicalId">) => {
  const key = sanitizeKey(sandbox.LogicalId).toUpperCase();
  return {
    sandboxId: `RAILWAY_SANDBOX_${key}_ID`,
    environmentId: `RAILWAY_SANDBOX_${key}_ENVIRONMENT_ID`,
    token: `RAILWAY_SANDBOX_${key}_TOKEN`,
    tokenKind: `RAILWAY_SANDBOX_${key}_TOKEN_KIND`,
  };
};

/**
 * Bind plain and optional secret environment values onto the active host via
 * `CurrentRuntimeContext` so credentials participate in `Gateway` secret
 * isolation regardless of Layer order.
 */
export const bindSandboxHostEnv = Effect.fn(function* (
  entries: Readonly<Record<string, unknown>>,
  tokenKeys: BindingTokenEnvKeys,
  options?: ExecOptions,
) {
  const runtime = yield* CurrentRuntimeContext;
  if (runtime === undefined) return;
  const allEntries: Readonly<Record<string, unknown>> =
    options?.token !== undefined
      ? {
          ...entries,
          [tokenKeys.token]: options.token,
          [tokenKeys.tokenKind]: options.tokenKind ?? "project",
        }
      : entries;
  for (const [key, value] of Object.entries(allEntries)) {
    if (value !== undefined) {
      yield* runtime.set(key, Output.asOutput(value));
    }
  }
});

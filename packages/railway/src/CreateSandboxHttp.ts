import * as Output from "alchemy/Output";
import { sanitizeKey } from "alchemy/RuntimeContext";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { CreateSandbox, type CreateSandboxClient } from "./CreateSandbox.ts";
import { environmentIdOf } from "./GraphQL.ts";
import { makeSandboxClient, type SandboxRunner } from "./internal/SandboxHandle.ts";
import {
  evictSandboxSession,
  makeRuntimeRailwayResolver,
  readRuntimePlain,
  resourceLogicalId,
} from "./internal/SandboxHttp.ts";
import {
  bindSandboxHostEnv,
  createAndWaitSandbox,
  environmentSandboxes,
  getSandboxById,
  isSandboxGone,
  sandboxDestroyQuery,
} from "./internal/sandboxLifecycle.ts";
import { ExecTokenMissing, type SandboxEnvironment } from "./Sandbox.ts";
import {
  SandboxEnvironmentNotBound,
  type CreateSandboxInput,
  type SandboxBindingOptions,
} from "./SandboxClient.ts";

const envKeysFor = (label: string) => {
  const key = sanitizeKey(label).toUpperCase();
  return {
    environmentId: `RAILWAY_SANDBOX_ENV_${key}_ID`,
    token: `RAILWAY_SANDBOX_ENV_${key}_TOKEN`,
    tokenKind: `RAILWAY_SANDBOX_ENV_${key}_TOKEN_KIND`,
  };
};

const bindingLabelOf = (environment: SandboxEnvironment, nextAnonymous: () => string): string => {
  const logicalId = resourceLogicalId(environment);
  if (logicalId !== undefined) return logicalId;
  const idField: unknown = environment.environmentId;
  if (Output.isPropExpr(idField) || Output.isNamedExpr(idField)) {
    return idField.toString();
  }
  const directId = environmentIdOf(environment);
  return directId !== undefined ? `ENV_${directId}` : nextAnonymous();
};

/**
 * HTTPS Sandbox Gateway and GraphQL implementation of {@link CreateSandbox}.
 *
 * @layer
 * @product Sandbox
 * @provides Railway.CreateSandbox
 */
export const CreateSandboxHttp = Layer.effect(
  CreateSandbox,
  Effect.gen(function* () {
    const runtime = yield* makeRuntimeRailwayResolver;
    let anonymousCount = 0;
    const nextAnonymous = () => {
      anonymousCount += 1;
      return anonymousCount === 1 ? "DEFAULT" : `DEFAULT_${anonymousCount}`;
    };

    return Effect.fn(function* (environment: SandboxEnvironment, options?: SandboxBindingOptions) {
      const label = bindingLabelOf(environment, nextAnonymous);
      const keys = envKeysFor(label);
      const tokenKeys = { token: keys.token, tokenKind: keys.tokenKind };

      if (!globalThis.__ALCHEMY_RUNTIME__) {
        yield* bindSandboxHostEnv(
          { [keys.environmentId]: environment.environmentId },
          tokenKeys,
          options,
        );
      }

      const resolveEnvId = Effect.gen(function* () {
        const fromRuntime = yield* readRuntimePlain(keys.environmentId);
        if (fromRuntime !== undefined) return fromRuntime;
        if (!globalThis.__ALCHEMY_RUNTIME__) {
          const direct = environmentIdOf(environment);
          if (direct !== undefined) return direct;
        }
        return yield* new SandboxEnvironmentNotBound({
          binding: label,
          variable: keys.environmentId,
        });
      });

      const run: SandboxRunner = (effect) =>
        Effect.flatMap(
          runtime.resolve(
            (cause) =>
              new ExecTokenMissing({ sandbox: label, binding: "Railway.CreateSandbox", cause }),
            tokenKeys,
          ),
          (services) => effect.pipe(Effect.provideContext(services)),
        );

      const client: CreateSandboxClient = {
        create: (input?: CreateSandboxInput) =>
          Effect.flatMap(resolveEnvId, (environmentId) =>
            run(createAndWaitSandbox(environmentId, input)),
          ).pipe(Effect.map((created) => makeSandboxClient(created, run, runtime.sessionCache))),
        get: (sandboxId: string) =>
          Effect.flatMap(resolveEnvId, (environmentId) =>
            run(getSandboxById(environmentId, sandboxId)),
          ).pipe(
            Effect.map((found) =>
              found !== undefined ? makeSandboxClient(found, run, runtime.sessionCache) : undefined,
            ),
          ),
        list: () =>
          Effect.flatMap(resolveEnvId, (environmentId) =>
            run(environmentSandboxes(environmentId)).pipe(
              Effect.map((rows) =>
                rows.filter((row) => !isSandboxGone(row) && row.status !== "DESTROYING"),
              ),
            ),
          ),
        destroy: (sandboxId: string) =>
          Effect.flatMap(resolveEnvId, (environmentId) =>
            run(
              sandboxDestroyQuery(environmentId, sandboxId).pipe(
                Effect.ensuring(
                  evictSandboxSession({ sandboxId, environmentId }, runtime.sessionCache),
                ),
              ),
            ),
          ).pipe(Effect.asVoid),
      };
      return client;
    });
  }),
);

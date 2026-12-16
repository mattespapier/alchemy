import * as Output from "alchemy/Output";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { ConnectSandbox } from "./ConnectSandbox.ts";
import { environmentIdOf, idOf } from "./GraphQL.ts";
import { makeConnectedSandbox, type SandboxRunner } from "./internal/SandboxHandle.ts";
import {
  makeRuntimeRailwayResolver,
  readRuntimePlain,
  resourceLogicalId,
} from "./internal/SandboxHttp.ts";
import { bindSandboxHostEnv, sandboxEnvKeys } from "./internal/sandboxLifecycle.ts";
import {
  ExecSandboxNotBound,
  ExecTokenMissing,
  type Sandbox,
  type SandboxIdentity,
} from "./Sandbox.ts";
import type { SandboxBindingOptions } from "./SandboxClient.ts";

const bindingLabelOf = (
  sandbox: Sandbox | SandboxIdentity,
  nextAnonymous: () => string,
): string => {
  const logicalId = resourceLogicalId(sandbox);
  if (logicalId !== undefined) return logicalId;
  const idField: unknown = sandbox.sandboxId;
  if (Output.isPropExpr(idField) || Output.isNamedExpr(idField)) {
    return idField.toString();
  }
  const directId = idOf(sandbox, "sandboxId");
  return directId !== undefined ? `ID_${directId}` : nextAnonymous();
};

/**
 * HTTPS Sandbox Gateway and GraphQL implementation of {@link ConnectSandbox}.
 *
 * @layer
 * @product Sandbox
 * @provides Railway.ConnectSandbox
 */
export const ConnectSandboxHttp = Layer.effect(
  ConnectSandbox,
  Effect.gen(function* () {
    const runtime = yield* makeRuntimeRailwayResolver;
    let anonymousCount = 0;
    const nextAnonymous = () => {
      anonymousCount += 1;
      return anonymousCount === 1 ? "DEFAULT" : `DEFAULT_${anonymousCount}`;
    };

    return Effect.fn(function* (
      sandbox: Sandbox | SandboxIdentity,
      options?: SandboxBindingOptions,
    ) {
      const logicalId = bindingLabelOf(sandbox, nextAnonymous);
      const keys = sandboxEnvKeys({ LogicalId: logicalId });
      const tokenKeys = { token: keys.token, tokenKind: keys.tokenKind };

      if (!globalThis.__ALCHEMY_RUNTIME__) {
        yield* bindSandboxHostEnv(
          {
            [keys.sandboxId]: sandbox.sandboxId,
            [keys.environmentId]: sandbox.environmentId,
          },
          tokenKeys,
          options,
        );
      }

      const target = Effect.gen(function* () {
        const sandboxId =
          (yield* readRuntimePlain(keys.sandboxId)) ??
          (!globalThis.__ALCHEMY_RUNTIME__ ? idOf(sandbox, "sandboxId") : undefined);
        const environmentId =
          (yield* readRuntimePlain(keys.environmentId)) ??
          (!globalThis.__ALCHEMY_RUNTIME__ ? environmentIdOf(sandbox) : undefined);
        if (sandboxId === undefined || environmentId === undefined) {
          return yield* new ExecSandboxNotBound({
            sandbox: logicalId,
            binding: "Railway.ConnectSandbox",
            variables: [keys.sandboxId, keys.environmentId],
          });
        }
        return { sandboxId, environmentId };
      });

      const run: SandboxRunner = (effect) =>
        Effect.flatMap(
          runtime.resolve(
            (cause) =>
              new ExecTokenMissing({
                sandbox: logicalId,
                binding: "Railway.ConnectSandbox",
                cause,
              }),
            tokenKeys,
          ),
          (services) => effect.pipe(Effect.provideContext(services)),
        );

      return makeConnectedSandbox(target, run, runtime.sessionCache);
    });
  }),
);

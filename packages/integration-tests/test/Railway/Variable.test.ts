import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwaySdk } from "@distilled.cloud/railway";
import * as Drift from "alchemy/Drift";
import * as Provider from "alchemy/Provider";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import { expectSettled } from "./expectSettled.ts";
import { environmentCreate, makeRailwayPartitionTest } from "./railwayTest.ts";
import {
  deleteVariable,
  readVariables,
  VALUE_A,
  VALUE_B,
  waitUntilVariableGone,
} from "./variableQueries.ts";

const { partition: sharedPartition, inPartition } = makeRailwayPartitionTest(
  { providers: Railway.providers() },
  "Variable",
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const matchesPlain = (observed: string | undefined, expected: string) => observed === expected;

inPartition(
  "create, update, list, and delete a variable",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const variable = yield* Railway.Variable("DbUrl", {
            project,
            environment,
            value: VALUE_A,
          });
          return { project, environment, variable };
        }),
      );

      expect(created.variable.projectId).toEqual(created.project.projectId);
      expect(created.variable.environmentId).toEqual(created.environment.environmentId);
      expect(created.variable.serviceId).toBeUndefined();
      expect(created.variable.name).toEqual(expect.any(String));
      expect(created.variable.name.length).toBeGreaterThan(0);
      expect(created.variable.digest).toEqual(expect.any(String));
      expect(created.variable.digest.length).toBeGreaterThan(0);
      expect(Object.hasOwn(created.variable, "value")).toBe(false);

      const fetched = yield* readVariables(
        created.variable.projectId,
        created.variable.environmentId,
      );
      expect(Object.hasOwn(fetched, created.variable.name)).toBe(true);
      expect(matchesPlain(fetched[created.variable.name], Redacted.value(VALUE_A))).toBe(true);

      const provider = yield* Provider.findProvider(Railway.Variable);
      const listed = yield* provider.list();
      const found = listed.find(
        (variable) =>
          variable.projectId === created.variable.projectId &&
          variable.environmentId === created.variable.environmentId &&
          variable.name === created.variable.name,
      );
      expect(found).toBeDefined();
      expect(found?.digest).toEqual(created.variable.digest);
      expect(found !== undefined && Object.hasOwn(found, "value")).toBe(false);

      const updated = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const variable = yield* Railway.Variable("DbUrl", {
            project,
            environment,
            value: VALUE_B,
          });
          return { project, environment, variable };
        }),
      );

      expect(updated.variable.projectId).toEqual(created.variable.projectId);
      expect(updated.variable.environmentId).toEqual(created.variable.environmentId);
      expect(updated.variable.name).toEqual(created.variable.name);
      expect(updated.variable.digest).toEqual(expect.any(String));
      expect(updated.variable.digest).not.toEqual(created.variable.digest);
      expect(Object.hasOwn(updated.variable, "value")).toBe(false);

      const refetched = yield* readVariables(
        updated.variable.projectId,
        updated.variable.environmentId,
      );
      expect(Object.hasOwn(refetched, updated.variable.name)).toBe(true);
      expect(matchesPlain(refetched[updated.variable.name], Redacted.value(VALUE_B))).toBe(true);
      expect(matchesPlain(refetched[updated.variable.name], Redacted.value(VALUE_A))).toBe(false);

      yield* stack.destroy();

      const variableGone = yield* waitUntilVariableGone(
        created.variable.projectId,
        created.variable.environmentId,
        created.variable.name,
      );
      expect(variableGone).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:variable",
      "live",
    ],
    timeout: 120_000,
  },
);

const renameProgram = (name: string) =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const variable = yield* Railway.Variable("Renamed", {
      project,
      environment,
      name,
      value: VALUE_A,
    });
    return { project, environment, variable };
  });

inPartition(
  "a renamed Variable replaces its key: the new name holds the value and the old one is gone",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const first = yield* stack.deploy(renameProgram("ALCHEMY_RENAME_FROM"));
      expect(first.variable.name).toEqual("ALCHEMY_RENAME_FROM");

      const renamed = yield* stack.deploy(renameProgram("ALCHEMY_RENAME_TO"));
      expect(renamed.variable.name).toEqual("ALCHEMY_RENAME_TO");
      const vars = yield* readVariables(renamed.variable.projectId, renamed.variable.environmentId);
      expect(vars.ALCHEMY_RENAME_TO).toEqual(Redacted.value(VALUE_A));
      expect(
        yield* waitUntilVariableGone(
          first.variable.projectId,
          first.variable.environmentId,
          "ALCHEMY_RENAME_FROM",
        ),
      ).toEqual("gone");

      yield* stack.destroy();
      expect(
        yield* waitUntilVariableGone(
          renamed.variable.projectId,
          renamed.variable.environmentId,
          "ALCHEMY_RENAME_TO",
        ),
      ).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:variable", "live"],
    timeout: 120_000,
  },
);

const hasKey = (vars: Record<string, string>, name: string) => Object.hasOwn(vars, name);

// The partition stays declared in both deploys so its delete never races the move.
const environmentFallbackProgram = (placement: "partition" | "omitted") =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const token = yield* Railway.Variable("Token", {
      project,
      ...(placement === "partition" ? { environment } : {}),
      value: VALUE_A,
    });
    return { project, environment, token };
  });

inPartition(
  "a Variable whose environment is removed moves to its project's primary environment",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const staged = yield* stack.deploy(environmentFallbackProgram("partition"));
      expect(staged.token.environmentId).toEqual(staged.environment.environmentId);

      const moved = yield* stack.deploy(environmentFallbackProgram("omitted"));
      const { projectId, name } = moved.token;
      const primary = yield* readVariables(projectId, moved.project.environmentId);
      const partition = yield* readVariables(projectId, moved.environment.environmentId);
      expect({
        environmentId: moved.token.environmentId,
        inPrimary: hasKey(primary, name),
        inPartition: hasKey(partition, name),
      }).toEqual({
        environmentId: moved.project.environmentId,
        inPrimary: true,
        inPartition: false,
      });
      yield* expectSettled(stack, environmentFallbackProgram("omitted"));

      yield* stack.destroy();
      expect(yield* waitUntilVariableGone(projectId, moved.project.environmentId, name)).toEqual(
        "gone",
      );
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:variable",
      "live",
    ],
    timeout: 120_000,
    exclusive: "railway:suite-primary",
  },
);

const serviceFallbackProgram = (scope: "service" | "omitted") =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const api = yield* Railway.Service("Api", {
      project,
      environment,
      image: "hashicorp/http-echo",
      port: 5678,
      publicDomain: false,
    });
    const token = yield* Railway.Variable("ApiToken", {
      project,
      environment,
      ...(scope === "service" ? { service: api } : {}),
      value: VALUE_A,
    });
    return { project, environment, api, token };
  });

inPartition(
  "a Variable whose service is removed becomes a shared variable",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const scoped = yield* stack.deploy(serviceFallbackProgram("service"));
      expect(scoped.token.serviceId).toEqual(scoped.api.serviceId);

      const provider = yield* Provider.findProvider(Railway.Variable);
      const found = (yield* provider.list()).find(
        (variable) =>
          variable.projectId === scoped.token.projectId &&
          variable.environmentId === scoped.token.environmentId &&
          variable.name === scoped.token.name,
      );
      expect(found?.serviceId).toEqual(scoped.api.serviceId);
      expect(found?.digest).toEqual(scoped.token.digest);

      const plan = yield* stack.plan(serviceFallbackProgram("omitted"));
      expect(plan.resources.ApiToken?.action).toEqual("replace");

      const shared = yield* stack.deploy(serviceFallbackProgram("omitted"));
      const { projectId, environmentId, name } = shared.token;
      const sharedVars = yield* readVariables(projectId, environmentId);
      const serviceVars = yield* readVariables(projectId, environmentId, shared.api.serviceId);
      expect({
        serviceId: shared.token.serviceId,
        inShared: hasKey(sharedVars, name),
        inService: hasKey(serviceVars, name),
      }).toEqual({ serviceId: undefined, inShared: true, inService: false });
      yield* expectSettled(stack, serviceFallbackProgram("omitted"));

      yield* stack.destroy();
      expect(yield* waitUntilVariableGone(projectId, environmentId, name)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:variable",
      "live",
    ],
    timeout: 120_000,
  },
);

const duplicateKeyProgram = Effect.gen(function* () {
  const { project, environment } = yield* sharedPartition;
  const alpha = yield* Railway.Variable("Alpha", {
    project,
    environment,
    name: "DUPLICATE_KEY",
    value: VALUE_A,
  });
  const beta = yield* Railway.Variable("Beta", {
    project,
    environment,
    name: "DUPLICATE_KEY",
    value: VALUE_B,
  });
  return { project, environment, alpha, beta };
});

inPartition(
  "two Variables declaring one key fail with a conflict",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const refused = yield* stack.deploy(duplicateKeyProgram).pipe(Effect.flip);
      expect(refused).toMatchObject({ _tag: "Railway.VariableConflict" });

      yield* stack.destroy();
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:variable",
      "live",
    ],
    timeout: 120_000,
  },
);

inPartition(
  "a Variable deleted outside alchemy reads missing and a forced redeploy writes it again",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = Effect.gen(function* () {
        const { project, environment } = yield* sharedPartition;
        const variable = yield* Railway.Variable("Greeting", {
          project,
          environment,
          value: VALUE_A,
        });
        return { variable };
      });
      const created = yield* stack.deploy(program);
      const { projectId, environmentId, name } = created.variable;

      yield* deleteVariable({ projectId, environmentId, name });
      expect(yield* waitUntilVariableGone(projectId, environmentId, name)).toEqual("gone");
      const detected = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(detected.resources.Greeting?.action).toEqual("missing");

      yield* stack.deploy(program, { force: true });
      expect((yield* readVariables(projectId, environmentId))[name]).toEqual(
        Redacted.value(VALUE_A),
      );

      yield* stack.destroy();
      expect(yield* waitUntilVariableGone(projectId, environmentId, name)).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:variable",
      "live",
    ],
    timeout: 120_000,
  },
);

// Railway's API has no seal mutation; environmentPatchCommit with `isSealed: true` seals a variable
// the way the dashboard does.
const sealVariables = Query.fn(
  (environmentId: string, serviceId: string, sharedName: string, serviceName: string) =>
    RailwaySdk.environmentPatchCommit({
      environmentId,
      patch: {
        sharedVariables: { [sharedName]: { value: Redacted.value(VALUE_A), isSealed: true } },
        services: {
          [serviceId]: {
            variables: { [serviceName]: { value: Redacted.value(VALUE_A), isSealed: true } },
          },
        },
      },
    }),
);

const environmentConfig = Query.fn((id: string) => ({
  config: RailwaySdk.environment({ id }).config,
}));

const configVariableNames = (environmentId: string, serviceId: string) =>
  environmentConfig(environmentId).pipe(
    Effect.map(({ config }) => ({
      shared: Object.keys(config.sharedVariables ?? {}),
      service: Object.keys(config.services?.[serviceId]?.variables ?? {}),
    })),
  );

const sealedProgram = Effect.gen(function* () {
  const { project, environment } = yield* sharedPartition;
  const api = yield* Railway.Service("Api", {
    project,
    environment,
    image: "hashicorp/http-echo",
    port: 5678,
    publicDomain: false,
  });
  const shared = yield* Railway.Variable("SealedShared", {
    project,
    environment,
    value: VALUE_A,
  });
  const scoped = yield* Railway.Variable("SealedScoped", {
    project,
    environment,
    service: api,
    value: VALUE_A,
  });
  return { project, environment, api, shared, scoped };
});

inPartition(
  "a Variable sealed outside alchemy reads present, lists, settles, and is deleted",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(sealedProgram);
      const { projectId, environmentId } = created.shared;
      const serviceId = created.api.serviceId;
      yield* sealVariables(environmentId, serviceId, created.shared.name, created.scoped.name);

      // Railway applies the patch shortly after the commit returns.
      const shown = yield* Effect.all({
        shared: readVariables(projectId, environmentId).pipe(
          Effect.map((vars) => hasKey(vars, created.shared.name)),
        ),
        service: readVariables(projectId, environmentId, serviceId).pipe(
          Effect.map((vars) => hasKey(vars, created.scoped.name)),
        ),
      }).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (seen) => !seen.shared && !seen.service,
          times: 10,
        }),
      );
      expect(shown).toEqual({ shared: false, service: false });

      const variableProvider = yield* Provider.findProvider(Railway.Variable);
      const listed = yield* variableProvider.list();
      const listedFor = (name: string, scope: string | undefined) =>
        listed.find(
          (variable) =>
            variable.environmentId === environmentId &&
            variable.serviceId === scope &&
            variable.name === name,
        ) !== undefined;
      expect({
        shared: listedFor(created.shared.name, undefined),
        service: listedFor(created.scoped.name, serviceId),
      }).toEqual({ shared: true, service: true });

      yield* expectSettled(stack, sealedProgram);

      yield* stack.destroy();
      const remaining = yield* configVariableNames(environmentId, serviceId).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (names) =>
            !names.shared.includes(created.shared.name) &&
            !names.service.includes(created.scoped.name),
          times: 10,
        }),
      );
      expect({
        shared: remaining.shared.includes(created.shared.name),
        service: remaining.service.includes(created.scoped.name),
      }).toEqual({ shared: false, service: false });
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:variable",
      "live",
    ],
    timeout: 120_000,
  },
);

const moveProgram = (target: "partition" | "created") =>
  Effect.gen(function* () {
    const { project, environment: partition } = yield* sharedPartition;
    const created =
      target === "created" ? yield* Railway.Environment("Moved", { project }) : undefined;
    const environment = created ?? partition;
    const api = yield* Railway.Service("Api", {
      project,
      environment,
      image: "hashicorp/http-echo",
      port: 5678,
      publicDomain: false,
    });
    const token = yield* Railway.Variable("ApiToken", {
      project,
      environment,
      service: api,
      value: VALUE_A,
    });
    return { created, api, token };
  });

inPartition(
  "a Variable moved with its Service to an environment created in the same deploy is written there",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      yield* stack.deploy(moveProgram("partition"));
      const moved = yield* stack.deploy(moveProgram("created"));
      const { projectId, name } = moved.token;
      const environmentId = moved.created?.environmentId ?? "";
      const serviceVars = yield* readVariables(projectId, environmentId, moved.api.serviceId);
      expect(serviceVars[name]).toEqual(Redacted.value(VALUE_A));

      yield* stack.destroy();
      expect(
        yield* waitUntilVariableGone(projectId, environmentId, name, moved.api.serviceId),
      ).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:variable",
      "live",
    ],
    timeout: 240_000,
    exclusive: environmentCreate,
  },
);

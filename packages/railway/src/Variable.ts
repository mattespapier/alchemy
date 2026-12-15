import { Query } from "@distilled.cloud/core/query";
import { Railway, type VariableUpsertInput } from "@distilled.cloud/railway";
import { Unowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Output from "alchemy/Output";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import { Stack } from "alchemy/Stack";
import { isActionState, State } from "alchemy/State/State";
import { unwrapRedacted } from "alchemy/Util/data";
import { sha256 } from "alchemy/Util/sha256";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Ref from "effect/Ref";
import {
  collect,
  serviceInstancesIn,
  waitUntilDeleted,
  idPending,
  placementChanged,
  environmentIdOf,
  idOf,
  projectIdOf,
} from "./GraphQL.ts";
import { RailwayClientState } from "./internal/clientState.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { refuseRacedCreate } from "./internal/racedCreate.ts";
import { createRailwayName, matchesAlchemyPhysicalName } from "./Metadata.ts";
import { listInOwnedProjects, type Project, type ProjectRef } from "./Project.ts";
import type { Providers } from "./Providers.ts";
import { retryDeleteOnShortRateLimit } from "./transient.ts";

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Project(...)` and `Project(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

/**
 * Environment identity a Variable is stored in. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`,
 * or an `{ environmentId }` stub.
 */
export type VariableEnvironment = { readonly environmentId: string };

/**
 * Service identity a Variable can be scoped to. Accepts a
 * `Railway.Service` or a `{ serviceId }` stub.
 */
export type VariableService = { readonly serviceId: string };

export interface VariableProps {
  /**
   * Parent Railway Project. Changing it replaces the variable.
   * Also accepts a {@link ProjectRef} (`{ projectId, environmentId }`) for a
   * project made outside this stack.
   */
  project: Ref<Project | ProjectRef>;
  /**
   * Environment to store the variable in. Accepts a `Railway.Project`
   * (primary environment), a `Railway.Environment`, or `{ environmentId }`.
   * Defaults to the project's primary environment, or the supplied
   * `ProjectRef.environmentId`. Changing it replaces the variable.
   */
  environment?: Ref<VariableEnvironment>;
  /**
   * Service to scope the variable to. Omit for a shared (project-level)
   * variable. Accepts a `Railway.Service` or `{ serviceId }`. Changing it
   * replaces the variable.
   */
  service?: Ref<VariableService>;
  /**
   * Variable name (the env-var name services see). Stored as-is when set
   * by the user (case-sensitive). If omitted, a unique name is generated
   * from the stack, stage and logical ID. Changing it replaces the
   * variable.
   */
  name?: string;
  /**
   * Variable value. Wrap secrets with `Redacted.make(...)` so they are
   * never logged. May also be a `Railway.ref(...)` template
   * (`${{Db.DATABASE_URL}}`, `${{shared.NAME}}`); Railway stores the
   * template and interpolates it at build/runtime. Updated in place via
   * `variableUpsert`. Never persisted in attributes.
   */
  value: Redacted.Redacted<string> | string;
}

export type Variable = Resource<
  "Railway.Variable",
  VariableProps,
  {
    /** Parent Railway project id. */
    projectId: string;
    /** Environment the variable lives in. */
    environmentId: string;
    /** Service the variable is scoped to, if any. */
    serviceId: string | undefined;
    /** Variable name (unique per project + environment + service). */
    name: string;
    /**
     * Unsalted sha256 of the current value, to detect changes without storing the
     * plaintext. It is not encryption: anyone with state access can test guesses,
     * so restrict state like the secret. For a sealed variable it is the digest of
     * the value Alchemy last wrote, or `"sealed"`.
     */
    digest: string;
  },
  never,
  Providers
>;

const resolveVariableProps = (
  props: VariableProps | Effect.Effect<VariableProps, never, Providers>,
): Effect.Effect<VariableProps, never, Providers> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const project = Effect.isEffect(resolved.project)
      ? yield* resolved.project as Effect.Effect<Project | ProjectRef, never, Providers>
      : resolved.project;
    const environment =
      resolved.environment === undefined
        ? undefined
        : Effect.isEffect(resolved.environment)
          ? yield* resolved.environment as Effect.Effect<VariableEnvironment, never, Providers>
          : resolved.environment;
    const service =
      resolved.service === undefined
        ? undefined
        : Effect.isEffect(resolved.service)
          ? yield* resolved.service as Effect.Effect<VariableService, never, Providers>
          : resolved.service;
    return { ...resolved, project, environment, service };
  });

const VariableResource = Resource<Variable>("Railway.Variable");

/**
 * A Railway.Variable is a project- or service-scoped env var. Railway
 * injects it into services in that environment. The plaintext is never
 * stored in attributes.
 *
 * @see https://docs.railway.com/guides/variables
 *
 * ### Create a Variable
 * Wrap the value with `Redacted.make` so it is never logged. Omit `name`
 * and Alchemy generates an ownership-stamped name. Shared (no `service`)
 * variables apply to every service in the environment.
 *
 * **Example:** Generated name
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const dbUrl = yield* Railway.Variable("DatabaseUrl", {
 *   project: site,
 *   value: Redacted.make("postgres://…"),
 * });
 * ```
 *
 * :::caution[Changing `project` replaces the Variable]
 * The value is created on the new Project. The old name is deleted.
 * :::
 *
 * ### Env-var name
 * `name` is the env-var services see. It is stored as-is
 * (case-sensitive).
 *
 * **Example:** Explicit name
 * ```typescript
 * export const Site = Railway.Project("Site");
 * export const ApiToken = Railway.Variable("ApiToken", {
 *   project: Site,
 *   name: "API_TOKEN",
 *   value: Redacted.make("sk_live_…"),
 * });
 * ```
 *
 * :::caution[Changing `name` replaces the Variable]
 * Railway cannot rename a variable. Alchemy creates the new name, then
 * deletes the old one.
 * :::
 *
 * ### Environment
 * Defaults to the Project's primary environment. Pass a
 * `Railway.Environment` (or `{ environmentId }`) to target another one.
 *
 * **Example:** Extra environment
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const staging = yield* Railway.Environment("Staging", { project: site });
 * const token = yield* Railway.Variable("StagingToken", {
 *   project: site,
 *   environment: staging,
 *   value: Redacted.make("sk_staging_…"),
 * });
 * ```
 *
 * :::caution[Changing `environment` replaces the Variable]
 * The value is created in the new environment. The old name is deleted.
 * :::
 *
 * ### Service-scoped
 * Pass `service` to attach the variable to one service instead of the
 * shared project set.
 *
 * **Example:** Service variable
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 * });
 * const token = yield* Railway.Variable("ApiToken", {
 *   project: site,
 *   service: api,
 *   name: "API_TOKEN",
 *   value: Redacted.make("sk_live_…"),
 * });
 * ```
 *
 * ### Variable references
 * `value` may be a `Railway.ref(resource, key)` template instead of a
 * plaintext secret. Upsert stores `${{LogicalName.KEY}}` (or
 * `${{shared.NAME}}`) — not a resolved URI. Railway interpolates it.
 * Next to {@link ConnectPostgres}: use `ConnectPostgres` for a typed
 * client inside an Effect-native Service; use `Railway.ref` when you
 * want Railway's own `${{Db.DATABASE_URL}}` interpolation (IaC
 * `db.env.DATABASE_URL`).
 *
 * **Example:** Reference Postgres DATABASE_URL
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const db = yield* Railway.Postgres("Db", { project: site });
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 * });
 * const databaseUrl = yield* Railway.Variable("DatabaseUrl", {
 *   project: site,
 *   service: api,
 *   name: "DATABASE_URL",
 *   value: Railway.ref(db, "DATABASE_URL"),
 * });
 * ```
 *
 * **Example:** Shared variable
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const api = yield* Railway.Service("Api", { project: site, image: "hashicorp/http-echo" });
 * yield* Railway.Variable("SentryDsn", {
 *   project: site,
 *   name: "SENTRY_DSN",
 *   value: Redacted.make("https://…"),
 * });
 * yield* Railway.Variable("ApiSentry", {
 *   project: site,
 *   service: api,
 *   name: "SENTRY_DSN",
 *   value: Railway.ref("shared", "SENTRY_DSN"),
 * });
 * ```
 *
 * ### Rotate the value
 * Updating `value` is in place via `variableUpsert`. Deploys are skipped
 * (`skipDeploys: true`); the Service resource owns deploys.
 *
 * **Example:** New value
 * ```typescript
 * export const Site = Railway.Project("Site");
 * export const ApiToken = Railway.Variable("ApiToken", {
 *   project: Site,
 *   name: "API_TOKEN",
 *   value: Redacted.make("sk_live_rotated"),
 * });
 * ```
 *
 * ### Sealed variables <!-- api-prose -->
 * Railway never returns a sealed variable's value. A deploy with an unchanged
 * `value` leaves it alone, and a changed `value` is written over it. It stays
 * sealed.
 *
 * ### Railway Infrastructure as Code ownership <!-- api-prose -->
 * Alchemy claims a shared variable at `sharedVariable.<name>` under this
 * stage's named partial, `alchemy-<stack>-<stage>-<hash>`. An address another
 * partial claims fails with `Railway.OwnershipConflict` on tracked or
 * unobserved writes; an existing shared variable with no state under a foreign
 * partial fails with `OwnedBySomeoneElse` unless taken over with `--adopt`
 * (or `adopt(true)`), which moves the claim to this stage. Destroy releases
 * the claim. A service-scoped variable writes to a service covered by its own
 * `service.<name>` claim, so targeting a foreign-owned service fails with
 * `OwnedBySomeoneElse` unless you pass `--adopt` or wrap the Variable in
 * `adopt(true)`.
 *
 * ### Module-scope declarations
 * Declare the Project once. Pass it into every child. Resource-valued
 * props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope Variable
 * ```typescript
 * // src/secrets.ts
 * import * as Railway from "@alchemy.run/railway";
 * import * as Redacted from "effect/Redacted";
 *
 * export const Site = Railway.Project("Site");
 * export const ApiToken = Railway.Variable("ApiToken", {
 *   project: Site,
 *   name: "API_TOKEN",
 *   value: Redacted.make("sk_live_…"),
 * });
 * ```
 *
 * @resource
 * @product Service
 */
export const Variable: typeof VariableResource = Object.assign(
  (id: string, props: VariableProps | Effect.Effect<VariableProps, never, Providers>) =>
    VariableResource(id, resolveVariableProps(props)),
  VariableResource,
);

/** Railway accepted the upsert but the variable was not there when read back. */
export class VariableNotCreated extends Data.TaggedError("Railway.VariableNotCreated")<{
  projectId: string;
  environmentId: string;
  variableName: string;
}> {
  override get message(): string {
    return `Railway did not return variable "${this.variableName}" in project ${this.projectId}, environment ${this.environmentId} after setting it.`;
  }
}

/**
 * Two Railway.Variable declarations in one deploy set the same key in the same
 * scope.
 */
export class VariableConflict extends Data.TaggedError("Railway.VariableConflict")<{
  /** Railway project id. */
  projectId: string;
  /** Environment the key is set in. */
  environmentId: string;
  /** Service the key is scoped to, or `undefined` for a shared variable. */
  serviceId: string | undefined;
  /** The variable key both declarations set. */
  variableName: string;
}> {
  override get message(): string {
    const scope = this.serviceId === undefined ? "shared" : `service ${this.serviceId}`;
    return `Another Railway.Variable already sets "${this.variableName}" (${scope}) in project ${this.projectId}, environment ${this.environmentId}. Give each declaration its own name.`;
  }
}

/** The Variable was declared without the project it belongs to. */
export class VariableProjectRequired extends Data.TaggedError("Railway.VariableProjectRequired")<{
  message: string;
}> {}

/** No environment could be resolved for the Variable from `environment` or `project`. */
export class VariableEnvironmentRequired extends Data.TaggedError(
  "Railway.VariableEnvironmentRequired",
)<{ message: string }> {}

const digestOf = (plain: string) => sha256(plain);

const persistedClaimKeyOf = (
  stack: { readonly name: string; readonly stage: string },
  row: { readonly attr?: unknown },
): string | undefined => {
  const attr = row.attr as
    | {
        projectId?: string;
        environmentId?: string;
        serviceId?: string;
        name?: string;
      }
    | undefined;
  if (
    attr?.projectId === undefined ||
    attr.environmentId === undefined ||
    attr.name === undefined
  ) {
    return undefined;
  }
  return variableClaimKey(stack, attr.projectId, attr.environmentId, attr.serviceId, attr.name);
};

const variableClaimKey = (
  stack: { readonly name: string; readonly stage: string } | undefined,
  projectId: string,
  environmentId: string,
  serviceId: string | undefined,
  name: string,
) => {
  const prefix = stack !== undefined ? `${stack.name}/${stack.stage}/` : "";
  return `${prefix}${projectId}/${environmentId}/${serviceId ?? "shared"}/${name}`;
};

const claimOwnerToken = (fqn: string, instanceId: string) => `${fqn}\n${instanceId}`;

const claimFqnOf = (token: string) => {
  const sep = token.indexOf("\n");
  return sep === -1 ? token : token.slice(0, sep);
};

const releaseVariableClaim = (key: string, match: (token: string) => boolean) =>
  Effect.serviceOption(RailwayClientState).pipe(
    Effect.flatMap(
      Option.match({
        onNone: () => Effect.void,
        onSome: (clientState) =>
          clientState.withVariableLock(
            key,
            Ref.update(clientState.variableClaims, (claims) => {
              const current = Object.hasOwn(claims, key) ? claims[key] : undefined;
              if (current === undefined) return claims;
              const remaining = current.filter((token) => !match(token));
              if (remaining.length === current.length) return claims;
              if (remaining.length > 0) return { ...claims, [key]: remaining };
              const { [key]: _removed, ...rest } = claims;
              return rest;
            }),
          ),
      }),
    ),
  );

const resolveName = (id: string, name: string | undefined, existing?: string) =>
  Effect.gen(function* () {
    if (name !== undefined) return name;
    if (existing !== undefined) return existing;
    return yield* createRailwayName(id);
  });

const toAttrs = (input: {
  projectId: string;
  environmentId: string;
  serviceId: string | undefined;
  name: string;
  digest: string;
}): Variable["Attributes"] => input;

const asVariableMap = (variables: unknown): Record<string, string> => {
  // distilled marks the variables map sensitive, so it arrives as Redacted.
  const value = Redacted.isRedacted(variables) ? Redacted.value(variables) : variables;
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return {};
  }
  const out: Record<string, string> = {};
  for (const [key, item] of Object.entries(value)) {
    if (typeof item === "string") {
      out[key] = item;
    }
  }
  return out;
};

const readVariables = Query.fn((projectId: string, environmentId: string, serviceId?: string) =>
  Railway.variables({
    projectId,
    environmentId,
    ...(serviceId !== undefined ? { serviceId } : {}),
    unrendered: true,
  }),
);

const variableUpsert = Query.fn((input: VariableUpsertInput) => Railway.variableUpsert({ input }));

const variableDelete = retryDeleteOnShortRateLimit(
  Query.fn(
    (input: { projectId: string; environmentId: string; name: string; serviceId?: string }) =>
      Railway.variableDelete({ input }),
  ),
);

interface EnvironmentVariableRow {
  name: string;
  serviceId: string | null;
  isSealed: boolean;
}

const readEnvironmentVariables = (projectId: string, environmentId: string) =>
  collect(
    Railway.environment({ id: environmentId, projectId })
      .variables({ first: 100 })
      .pipe(
        Query.map((variable) => ({
          name: variable.name,
          serviceId: variable.serviceId,
          isSealed: variable.isSealed,
        })),
      ),
  ).pipe(
    Effect.map((items): ReadonlyArray<EnvironmentVariableRow> => items),
    Effect.catchTag("RailwayNotFound", () =>
      Effect.succeed([] as ReadonlyArray<EnvironmentVariableRow>),
    ),
  );

/** A sealed variable maps to `null`: Railway lists it but never returns its value. */
type VariableMap = Record<string, string | null>;

const readValueMap = (projectId: string, environmentId: string, serviceId?: string) =>
  readVariables(projectId, environmentId, serviceId).pipe(
    Effect.map(asVariableMap),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed({} as Record<string, string>)),
  );

const withSealed = (
  values: Record<string, string>,
  rows: ReadonlyArray<EnvironmentVariableRow>,
  serviceId: string | undefined,
): VariableMap => {
  const out: VariableMap = { ...values };
  for (const row of rows) {
    if (row.isSealed && (row.serviceId ?? undefined) === serviceId && out[row.name] === undefined) {
      out[row.name] = null;
    }
  }
  return out;
};

// The sealed list is read only when the key has no value.
const getValue = (projectId: string, environmentId: string, name: string, serviceId?: string) =>
  Effect.gen(function* () {
    const values = yield* readValueMap(projectId, environmentId, serviceId);
    if (values[name] !== undefined) return values[name];
    const rows = yield* readEnvironmentVariables(projectId, environmentId);
    return withSealed({}, rows, serviceId)[name];
  });

const SEALED_DIGEST = "sealed";

/**
 * The ownership target for a shared variable. A service-scoped variable
 * returns `undefined` because ownership is checked against its target service.
 */
const sharedTarget = (
  environmentId: string,
  serviceId: string | undefined,
  name: string,
  fqn?: string,
) =>
  serviceId === undefined
    ? ({
        kind: "sharedVariable",
        environmentId,
        name,
        ...(fqn !== undefined ? { creator: { fqn } } : {}),
      } as const)
    : undefined;

const upsertVariable = (input: {
  projectId: string;
  environmentId: string;
  name: string;
  value: string | Redacted.Redacted<string>;
  serviceId?: string;
}) =>
  variableUpsert({
    projectId: input.projectId,
    environmentId: input.environmentId,
    name: input.name,
    value: Redacted.isRedacted(input.value) ? input.value : Redacted.make(input.value),
    skipDeploys: true,
    ...(input.serviceId !== undefined ? { serviceId: input.serviceId } : {}),
  });

export const VariableProvider = () =>
  Provider.succeed(Variable, {
    stables: ["projectId", "environmentId", "serviceId", "name"],
    nuke: {
      dependsOn: [
        "Railway.Service",
        "Railway.Function",
        "Railway.Postgres",
        "Railway.MySQL",
        "Railway.Redis",
        "Railway.Mongo",
        "Railway.Template",
        "Railway.Environment",
        "Railway.Project",
      ],
    },

    diff: Effect.fn(function* ({ id, news, olds, output }) {
      if (news === undefined || output === undefined) return undefined;
      if (Output.isExpr(news)) return { action: "replace" as const, deleteFirst: true };
      const service = "service" in news ? news.service : undefined;
      const serviceChanged = idOf(service, "serviceId") !== output.serviceId;
      if (idPending(service, "serviceId") || placementChanged(news, output) || serviceChanged) {
        return { action: "replace" as const };
      }
      const name = "name" in news ? news.name : undefined;
      if (!isResolved(name)) {
        return { action: "replace" as const, deleteFirst: true };
      }
      const desiredName = yield* resolveName(
        id,
        name,
        olds?.name === undefined ? output.name : undefined,
      );
      if (desiredName !== output.name) {
        return { action: "replace" as const };
      }
      return undefined;
    }),

    read: Effect.fn(function* ({ id, olds, output, previous }) {
      const projectId =
        output?.projectId ?? (olds !== undefined ? projectIdOf(olds.project) : undefined);
      const environmentId =
        output?.environmentId ??
        (olds !== undefined
          ? (environmentIdOf(olds.environment) ?? environmentIdOf(olds.project))
          : undefined);
      if (projectId === undefined || environmentId === undefined) {
        return undefined;
      }
      const name = yield* resolveName(id, olds?.name, output?.name);
      const serviceId =
        output?.serviceId ?? (olds !== undefined ? idOf(olds.service, "serviceId") : undefined);
      const value = yield* getValue(projectId, environmentId, name, serviceId);
      if (value === undefined) return undefined;
      const digest = value === null ? (output?.digest ?? SEALED_DIGEST) : yield* digestOf(value);
      const attrs = toAttrs({ projectId, environmentId, serviceId, name, digest });
      if (output !== undefined) return attrs;
      const shared = sharedTarget(environmentId, serviceId, name);
      if (shared !== undefined) {
        const judged = yield* ownership.judgeFound(shared, attrs);
        if (judged !== undefined) return judged;
      }
      const isPrevious =
        previous?.projectId === projectId &&
        previous.environmentId === environmentId &&
        previous.serviceId === serviceId &&
        previous.name === name;
      return isPrevious || (olds?.name === undefined && matchesAlchemyPhysicalName(name))
        ? attrs
        : Unowned(attrs);
    }),

    list: () =>
      listInOwnedProjects("sharedVariable", ({ project, environmentIds, owns }) =>
        Effect.gen(function* () {
          const instancesByEnvironment = yield* serviceInstancesIn(
            project.projectId,
            environmentIds,
            (instance) => ({
              serviceId: instance.serviceId,
              serviceName: instance.serviceName,
            }),
          );
          const nested = yield* Effect.forEach(environmentIds, (environmentId, index) =>
            Effect.gen(function* () {
              const instances = instancesByEnvironment[index] ?? [];
              const ownedServiceIds = new Set(
                instances
                  .filter((instance) =>
                    owns(
                      "service",
                      { id: instance.serviceId, name: instance.serviceName },
                      environmentId,
                    ),
                  )
                  .map((instance) => instance.serviceId),
              );
              const rows = yield* readEnvironmentVariables(project.projectId, environmentId);
              // Values are read only in a scope that holds a claimed shared key or an Alchemy-named service key.
              const namesByScope = new Map<string | undefined, string[]>();
              for (const row of rows) {
                const serviceId = row.serviceId ?? undefined;
                const owned =
                  serviceId !== undefined
                    ? ownedServiceIds.has(serviceId) && matchesAlchemyPhysicalName(row.name)
                    : owns("sharedVariable", row, environmentId);
                if (!owned) continue;
                const names = namesByScope.get(serviceId);
                if (names === undefined) {
                  namesByScope.set(serviceId, [row.name]);
                } else {
                  names.push(row.name);
                }
              }
              const perScope = yield* Effect.forEach([...namesByScope], ([serviceId, names]) =>
                readValueMap(project.projectId, environmentId, serviceId).pipe(
                  Effect.map((values) => withSealed(values, rows, serviceId)),
                  Effect.flatMap((vars) =>
                    Effect.forEach(
                      names.filter((name) => vars[name] !== undefined),
                      (name) =>
                        (vars[name] === null
                          ? Effect.succeed(SEALED_DIGEST)
                          : digestOf(vars[name]!)
                        ).pipe(
                          Effect.map((digest) =>
                            toAttrs({
                              projectId: project.projectId,
                              environmentId,
                              serviceId,
                              name,
                              digest,
                            }),
                          ),
                        ),
                    ),
                  ),
                ),
              );
              return perScope.flat();
            }),
          );
          return nested.flat();
        }),
      ),

    reconcile: Effect.fn(function* ({ id, fqn, instanceId, news, olds, output }) {
      const props = news ?? ({} as VariableProps);
      const projectId = projectIdOf(props.project) ?? output?.projectId;
      if (projectId === undefined) {
        return yield* new VariableProjectRequired({
          message: "Variable requires a resolved Railway.Project",
        });
      }
      const environmentId =
        environmentIdOf(props.environment) ??
        environmentIdOf(props.project) ??
        output?.environmentId;
      if (environmentId === undefined) {
        return yield* new VariableEnvironmentRequired({
          message:
            "Variable requires a Railway environment (pass environment or a Project with environmentId)",
        });
      }
      const serviceId = idOf(props.service, "serviceId");
      const name = yield* resolveName(
        id,
        props.name,
        olds === undefined || olds.name === undefined ? output?.name : undefined,
      );
      const desiredPlain = unwrapRedacted(props.value);

      const stackOpt = yield* Effect.serviceOption(Stack);
      const stack = Option.getOrUndefined(stackOpt);
      const stateServiceOpt = yield* Effect.serviceOption(State);
      const stateService = Option.getOrUndefined(stateServiceOpt);
      const key = variableClaimKey(stack, projectId, environmentId, serviceId, name);
      const ownerToken = claimOwnerToken(fqn, instanceId);
      const clientStateOpt = yield* Effect.serviceOption(RailwayClientState);
      const clientState = Option.getOrUndefined(clientStateOpt);
      let addedClaim = false;
      if (clientState !== undefined) {
        if (stack !== undefined && stateService !== undefined) {
          const stackKey = `${stack.name}\0${stack.stage}`;
          const hydrated = yield* Ref.get(clientState.hydratedVariableStacks);
          if (!Object.hasOwn(hydrated, stackKey)) {
            yield* clientState.withKeyedLock(
              `variable-index:${stackKey}`,
              Effect.gen(function* () {
                const already = yield* Ref.get(clientState.hydratedVariableStacks);
                if (Object.hasOwn(already, stackKey)) return;
                const state = yield* stateService;
                const persisted: Record<string, Array<string>> = {};
                for (const otherFqn of yield* state.list({
                  stack: stack.name,
                  stage: stack.stage,
                })) {
                  const row = yield* state.get({
                    stack: stack.name,
                    stage: stack.stage,
                    fqn: otherFqn,
                  });
                  if (!row || isActionState(row) || row.resourceType !== "Railway.Variable") {
                    continue;
                  }
                  if (row.status === "deleting") continue;
                  const persistedKey = persistedClaimKeyOf(stack, row);
                  if (persistedKey === undefined) continue;
                  const token = claimOwnerToken(otherFqn, row.instanceId);
                  const existing = persisted[persistedKey];
                  if (existing === undefined) {
                    persisted[persistedKey] = [token];
                  } else if (!existing.includes(token)) {
                    existing.push(token);
                  }
                }
                yield* Ref.update(clientState.variableClaims, (claims) => {
                  const merged: Record<string, ReadonlyArray<string>> = { ...claims };
                  for (const [persistedKey, tokens] of Object.entries(persisted)) {
                    const existing = Object.hasOwn(merged, persistedKey)
                      ? merged[persistedKey]!
                      : [];
                    merged[persistedKey] = [
                      ...existing,
                      ...tokens.filter((token) => !existing.includes(token)),
                    ];
                  }
                  return merged;
                });
                yield* Ref.update(clientState.hydratedVariableStacks, (stacks) => ({
                  ...stacks,
                  [stackKey]: true,
                }));
              }),
            );
          }
        }
        const claim = yield* clientState.withVariableLock(
          key,
          Effect.gen(function* () {
            const claims = yield* Ref.get(clientState.variableClaims);
            const holders = Object.hasOwn(claims, key) ? claims[key]! : [];
            const otherHolders = holders.filter((holder) => claimFqnOf(holder) !== fqn);
            const stale = new Set<string>();
            if (otherHolders.length > 0 && stack !== undefined && stateService !== undefined) {
              const state = yield* stateService;
              for (const holder of otherHolders) {
                const row = yield* state.get({
                  stack: stack.name,
                  stage: stack.stage,
                  fqn: claimFqnOf(holder),
                });
                if (
                  !row ||
                  isActionState(row) ||
                  row.status === "deleting" ||
                  ((row.status === "created" || row.status === "updated") &&
                    persistedClaimKeyOf(stack, row) !== key)
                ) {
                  stale.add(holder);
                }
              }
            }
            return yield* Ref.modify(
              clientState.variableClaims,
              (
                current,
              ): readonly [
                { readonly conflict: string | undefined; readonly addedClaim: boolean },
                Readonly<Record<string, ReadonlyArray<string>>>,
              ] => {
                const live = Object.hasOwn(current, key) ? current[key]! : [];
                const next = stale.size > 0 ? live.filter((holder) => !stale.has(holder)) : live;
                const pruned = next.length !== live.length;
                const conflict = next.find((holder) => claimFqnOf(holder) !== fqn);
                if (conflict !== undefined) {
                  return [
                    { conflict, addedClaim: false },
                    pruned ? { ...current, [key]: next } : current,
                  ];
                }
                if (next.includes(ownerToken)) {
                  return [
                    { conflict: undefined, addedClaim: false },
                    pruned ? { ...current, [key]: next } : current,
                  ];
                }
                return [
                  { conflict: undefined, addedClaim: true },
                  { ...current, [key]: [...next, ownerToken] },
                ];
              },
            );
          }),
        );
        if (claim.conflict !== undefined) {
          return yield* new VariableConflict({
            projectId,
            environmentId,
            serviceId,
            variableName: name,
          });
        }
        addedClaim = claim.addedClaim;
      } else if (stack !== undefined && stateService !== undefined) {
        const state = yield* stateService;
        for (const otherFqn of yield* state.list({ stack: stack.name, stage: stack.stage })) {
          if (otherFqn === fqn) continue;
          const row = yield* state.get({ stack: stack.name, stage: stack.stage, fqn: otherFqn });
          if (!row || isActionState(row) || row.resourceType !== "Railway.Variable") continue;
          if (row.status === "deleting") continue;
          if (
            row.attr?.projectId === projectId &&
            row.attr?.environmentId === environmentId &&
            row.attr?.serviceId === serviceId &&
            row.attr?.name === name
          ) {
            return yield* new VariableConflict({
              projectId,
              environmentId,
              serviceId,
              variableName: name,
            });
          }
        }
      }
      return yield* Effect.gen(function* () {
        const adoptTarget = yield* ownership.resolveAdopt(fqn);
        yield* ownership.beforeWriteToService(
          { environmentId, serviceId, resourceType: "Railway.Variable" },
          { adopt: adoptTarget },
        );
        const shared = sharedTarget(environmentId, serviceId, name, fqn);
        const resolveOrCreate = Effect.gen(function* () {
          let found =
            output !== undefined
              ? yield* getValue(
                  output.projectId,
                  output.environmentId,
                  output.name,
                  output.serviceId,
                )
              : undefined;
          if (
            found === undefined &&
            (output === undefined ||
              output.projectId !== projectId ||
              output.environmentId !== environmentId ||
              output.name !== name ||
              output.serviceId !== serviceId)
          ) {
            found = yield* getValue(projectId, environmentId, name, serviceId);
          }
          if (
            output === undefined &&
            found !== undefined &&
            (props.name !== undefined || !matchesAlchemyPhysicalName(name)) &&
            !adoptTarget
          ) {
            return yield* refuseRacedCreate(
              { id: `${environmentId}/${serviceId ?? "shared"}/${name}` },
              {
                name,
                resourceType: "Railway.Variable",
                logicalId: id,
              },
            );
          }

          let createdThisRun = false;
          if (found === undefined) {
            yield* upsertVariable({
              projectId,
              environmentId,
              name,
              value: props.value,
              serviceId,
            });
            found = yield* getValue(projectId, environmentId, name, serviceId);
            createdThisRun = true;
          }
          if (found === undefined) {
            return yield* new VariableNotCreated({ projectId, environmentId, variableName: name });
          }

          let current = found;
          const desiredDigest = yield* digestOf(desiredPlain);
          if (current === null) {
            if (!createdThisRun && output?.digest !== desiredDigest) {
              yield* upsertVariable({
                projectId,
                environmentId,
                name,
                value: props.value,
                serviceId,
              });
            }
            return toAttrs({ projectId, environmentId, serviceId, name, digest: desiredDigest });
          }

          if (!createdThisRun && current !== desiredPlain) {
            yield* upsertVariable({
              projectId,
              environmentId,
              name,
              value: props.value,
              serviceId,
            });
            current = (yield* getValue(projectId, environmentId, name, serviceId)) ?? desiredPlain;
          }

          const digest = current === desiredPlain ? desiredDigest : yield* digestOf(current);
          return toAttrs({ projectId, environmentId, serviceId, name, digest });
        });
        return yield* shared === undefined
          ? resolveOrCreate
          : ownership.withCreateClaim(shared, { output, olds })(resolveOrCreate);
      }).pipe(
        Effect.onExit((exit) =>
          Exit.isSuccess(exit) || !addedClaim
            ? Effect.void
            : releaseVariableClaim(key, (token) => token === ownerToken),
        ),
      );
    }),

    delete: Effect.fn(function* ({ fqn, instanceId, output, force }) {
      const stackOpt = yield* Effect.serviceOption(Stack);
      const stack = Option.getOrUndefined(stackOpt);
      const key = variableClaimKey(
        stack,
        output.projectId,
        output.environmentId,
        output.serviceId,
        output.name,
      );
      const ownerToken = claimOwnerToken(fqn, instanceId);
      if (
        output.projectId.length === 0 ||
        output.environmentId.length === 0 ||
        output.name.length === 0
      ) {
        yield* releaseVariableClaim(key, (token) => token === ownerToken);
        return;
      }
      yield* ownership.beforeWriteToService(
        {
          environmentId: output.environmentId,
          serviceId: output.serviceId,
          resourceType: "Railway.Variable",
        },
        { adopt: true, force },
      );
      const shared = sharedTarget(output.environmentId, output.serviceId, output.name);
      if (shared !== undefined) yield* ownership.beforeDelete(shared, { force });
      yield* variableDelete({
        projectId: output.projectId,
        environmentId: output.environmentId,
        name: output.name,
        ...(output.serviceId !== undefined ? { serviceId: output.serviceId } : {}),
      }).pipe(Effect.catchTag("RailwayNotFound", () => Effect.void));
      yield* waitUntilDeleted(
        "Variable",
        `${output.environmentId}/${output.serviceId ?? "shared"}/${output.name}`,
        getValue(output.projectId, output.environmentId, output.name, output.serviceId).pipe(
          Effect.map((value) => value === undefined),
        ),
      );
      yield* releaseVariableClaim(key, (token) => token === ownerToken);
      if (shared !== undefined) yield* ownership.afterDelete(shared, { force });
    }),
  });

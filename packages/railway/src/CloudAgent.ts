import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  Railway,
  type CloudAgent as RailwayCloudAgent,
  type CloudAgentStatus,
} from "@distilled.cloud/railway";
import { Unowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Output from "alchemy/Output";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import { yieldDeclared } from "alchemy/Util/effect";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import { waitUntilDeleted, idPending, environmentIdOf, projectIdOf } from "./GraphQL.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { resolveRacedCreate } from "./internal/racedCreate.ts";
import { createRailwayName, matchesAlchemyPhysicalName, sanitizeRailwayName } from "./Metadata.ts";
import { listInOwnedProjects } from "./Project.ts";
import type { Providers } from "./Providers.ts";
import { retryDeleteOnShortRateLimit } from "./transient.ts";

const agentFields = <E>(agent: Query<RailwayCloudAgent, E>) => ({
  id: agent.id,
  name: agent.name,
  environmentId: agent.environmentId,
  projectId: agent.projectId,
  status: agent.status,
  domain: agent.domain,
  domains: agent.domains.pipe(
    Query.map((item) => ({ domain: item.domain, port: item.port, prefix: item.prefix })),
  ),
  consoleTargetId: agent.consoleTargetId,
  createdAt: agent.createdAt,
});
type CloudRow = UnwrapPlan<ReturnType<typeof agentFields>>;

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Project(...)` and `Project(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

/**
 * Environment identity a cloud agent is created in. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`,
 * or an `{ environmentId }` stub.
 */
export type CloudAgentEnvironment = { readonly environmentId: string; readonly projectId?: string };

export interface CloudAgentProps {
  /**
   * Environment the agent VM lives in. Accepts a `Railway.Project`
   * (primary environment), a `Railway.Environment`, or `{ environmentId }`.
   * Changing it replaces the agent.
   */
  environment: Ref<CloudAgentEnvironment>;
  /**
   * Agent name. Unique per environment for this user. Changing it
   * replaces the agent because Railway has no rename API.
   *
   * @default generated from the stack, stage and logical ID
   */
  name?: string;
  /**
   * Variables written to the agent at create time. Values may be
   * Railway reference templates (`Railway.ref(...)`). Railway cannot
   * update them on a VM, so changing them replaces the agent. Never
   * persisted in attributes.
   */
  variables?: Record<string, string>;
}

export type CloudAgent = Resource<
  "Railway.CloudAgent",
  CloudAgentProps,
  {
    /** Railway cloud agent id. */
    cloudAgentId: string;
    /** Physical agent name. */
    name: string;
    /** Environment the agent lives in. */
    environmentId: string;
    /** Parent Railway project id. */
    projectId: string;
    /** Observed lifecycle status (`STARTING`, `RUNNING`, `SLEEPING`, …). */
    status: CloudAgentStatus;
    /**
     * Public hostname serving port 8080. Stable across sleep and wake;
     * `undefined` while the machine is asleep.
     */
    domain: string | undefined;
    /** Every public domain on the machine, one per port. */
    domains: ReadonlyArray<{ domain: string; port: number; prefix: string }>;
    /** Console / exec target id. `undefined` while unavailable. */
    consoleTargetId: string | undefined;
    /** RFC3339 creation timestamp. */
    createdAt: string;
  },
  never,
  Providers
>;

const resolveCloudAgentProps = (
  props: CloudAgentProps | Effect.Effect<CloudAgentProps, never, Providers>,
): Effect.Effect<CloudAgentProps, never, Providers> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const environment = yield* yieldDeclared(resolved.environment);
    return { ...resolved, environment };
  });

const CloudAgentResource = Resource<CloudAgent>("Railway.CloudAgent");

/**
 * A Railway.CloudAgent is a persistent coding-agent VM in an
 * environment. Sleep keeps the disk; wake re-runs the entrypoint.
 * Cloud agents are Priority Boarding and bill at VM rates while
 * running.
 *
 * @see https://docs.railway.com/cloud-agents
 *
 * ### Create a CloudAgent
 * Pass the Project (or an Environment). Alchemy generates a unique
 * name unless you pass one. `domain` is the public URL for port 8080.
 *
 * **Example:** Next to a Project
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const agent = yield* Railway.CloudAgent("Coder", {
 *   environment: site,
 * });
 * ```
 *
 * :::caution[Changing `environment`, `name` or `variables` replaces the agent]
 * Railway has no cloud-agent update API. Changing `variables` with an explicit
 * `name` deletes the old VM first to free the name; other replacements create
 * the new VM first, then delete the old one. The disk is not copied.
 * :::
 *
 * ### A stable name
 * Pass `name` when you need a stable agent name. Changing it later
 * replaces the agent.
 *
 * **Example:** Explicit name
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const agent = yield* Railway.CloudAgent("Coder", {
 *   environment: site,
 *   name: "reviews",
 * });
 * ```
 *
 * ### Variables
 * `variables` are written when the agent is created. Railway cannot
 * update them on an existing VM, so changing them replaces the agent.
 * Values may reference other services via `Railway.ref`. Railway resolves a
 * ref by service name, so the database below sets `name` to its logical id.
 *
 * **Example:** Variables at create
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const db = yield* Railway.Postgres("Db", { project: site, name: "Db" });
 * const agent = yield* Railway.CloudAgent("Coder", {
 *   environment: site,
 *   variables: {
 *     DATABASE_URL: Railway.ref(db, "DATABASE_URL"),
 *   },
 * });
 * ```
 *
 * ### Sleep and wake
 * Sleep stops compute billing and keeps the disk. Wake re-runs the
 * entrypoint with files in place. These are not reconciler steps —
 * call {@link sleepCloudAgent} / {@link wakeCloudAgent}.
 *
 * **Example:** Sleep then wake
 * ```typescript
 * const cloudAgentId = "ca_123";
 * yield* Railway.sleepCloudAgent(cloudAgentId);
 * yield* Railway.wakeCloudAgent(cloudAgentId);
 * ```
 *
 * ### Railway Infrastructure as Code ownership <!-- api-prose -->
 * Alchemy claims the agent at `cloudAgent.<cloudAgentId>` under this stage's
 * named partial, `alchemy-<stack>-<stage>-<hash>`. An existing agent with no
 * state under another partial's claim is taken over only with `--adopt`,
 * which also moves the claim to this stage. Destroy releases the claim.
 *
 * ### Module-scope declarations
 * Resource-valued props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope CloudAgent
 * ```typescript
 * // src/agent.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Coder = Railway.CloudAgent("Coder", {
 *   environment: Site,
 * });
 * ```
 *
 * @resource
 * @product Cloud Agent
 */
export const CloudAgent: typeof CloudAgentResource = Object.assign(
  (id: string, props: CloudAgentProps | Effect.Effect<CloudAgentProps, never, Providers>) =>
    CloudAgentResource(id, resolveCloudAgentProps(props)),
  CloudAgentResource,
);

export class CloudAgentNotCreated extends Data.TaggedError("Railway.CloudAgentNotCreated")<{
  resourceName: string;
  environmentId: string;
}> {
  override get message(): string {
    return `Railway did not return a cloud agent named "${this.resourceName}" in environment ${this.environmentId} after creating it.`;
  }
}

export class CloudAgentEnvironmentRequired extends Data.TaggedError(
  "Railway.CloudAgentEnvironmentRequired",
)<{ message: string }> {}

const toAttrs = (
  agent: CloudRow,
  fallback?: { name?: string; environmentId?: string; projectId?: string },
): CloudAgent["Attributes"] => ({
  cloudAgentId: agent.id,
  name: agent.name || fallback?.name || "",
  environmentId: agent.environmentId || fallback?.environmentId || "",
  projectId: agent.projectId || fallback?.projectId || "",
  status: agent.status,
  domain: agent.domain ?? undefined,
  domains: agent.domains.map((item) => ({
    domain: item.domain,
    port: item.port,
    prefix: item.prefix,
  })),
  consoleTargetId: agent.consoleTargetId ?? undefined,
  createdAt: agent.createdAt,
});

const resolveName = (id: string, name: string | undefined, existing?: string) =>
  Effect.gen(function* () {
    if (name !== undefined) return sanitizeRailwayName(name);
    if (existing !== undefined) return existing;
    return yield* createRailwayName(id);
  });

/** Variables in key order, so reordering them is not a change. */
const varsKey = (vars: Record<string, string> | undefined) =>
  vars === undefined || Object.keys(vars).length === 0
    ? undefined
    : JSON.stringify(Object.entries(vars).sort(([a], [b]) => a.localeCompare(b)));

const isGone = (agent: CloudRow | undefined) => agent === undefined || agent.status === "DELETING";

const cloudAgents = Query.fn((environmentId: string) =>
  Railway.cloudAgents({ environmentId, mine: true }).pipe(Query.map(agentFields)),
);

const cloudAgentCreate = Query.fn(
  (input: { environmentId: string; name: string; variables?: Record<string, string> }) =>
    agentFields(
      Railway.cloudAgentCreate({
        input: {
          environmentId: input.environmentId,
          name: input.name,
          ...(input.variables !== undefined ? { variables: Redacted.make(input.variables) } : {}),
        },
      }),
    ),
);

const cloudAgentSleep = Query.fn((id: string) => agentFields(Railway.cloudAgentSleep({ id })));

const cloudAgentWake = Query.fn((id: string) => agentFields(Railway.cloudAgentWake({ id })));

const cloudAgentDelete = retryDeleteOnShortRateLimit(
  Query.fn((id: string) => Railway.cloudAgentDelete({ id })),
);

const findById = (environmentId: string, id: string) =>
  cloudAgents(environmentId).pipe(Effect.map((items) => items.find((agent) => agent.id === id)));

const findByName = (environmentId: string, name: string) =>
  cloudAgents(environmentId).pipe(
    Effect.map((items) => items.find((agent) => !isGone(agent) && agent.name === name)),
  );

const waitUntilGone = (environmentId: string, cloudAgentId: string) =>
  waitUntilDeleted(
    "CloudAgent",
    cloudAgentId,
    findById(environmentId, cloudAgentId).pipe(Effect.map((agent) => isGone(agent))),
  );

const cloudAgentIdOf = (agent: { readonly cloudAgentId: string } | string): string =>
  typeof agent === "string" ? agent : agent.cloudAgentId;

/**
 * Sleep a running cloud agent. Compute billing stops; the disk is
 * kept. Waking re-runs the entrypoint.
 */
export const sleepCloudAgent = Effect.fn(function* (
  agent: { readonly cloudAgentId: string } | string,
) {
  return yield* cloudAgentSleep(cloudAgentIdOf(agent));
});

/**
 * Wake a sleeping cloud agent. Crashed or failed agents cannot be
 * woken — create a new one instead.
 */
export const wakeCloudAgent = Effect.fn(function* (
  agent: { readonly cloudAgentId: string } | string,
) {
  return yield* cloudAgentWake(cloudAgentIdOf(agent));
});

export const CloudAgentProvider = () =>
  Provider.succeed(CloudAgent, {
    stables: ["cloudAgentId", "environmentId", "projectId", "createdAt"],
    nuke: { dependsOn: ["Railway.Project", "Railway.Environment"] },

    diff: Effect.fn(function* ({ id, news, olds, output }) {
      if (news === undefined || output === undefined) return undefined;
      if (Output.isExpr(news) || !("environment" in news)) {
        return { action: "replace" as const };
      }
      const { environment, ...rest } = news;
      if (idPending(environment, "environmentId")) {
        return { action: "replace" as const };
      }
      const nextEnvironmentId = environmentIdOf(environment);
      const environmentChanged =
        nextEnvironmentId !== undefined && nextEnvironmentId !== output.environmentId;
      if (environmentChanged) {
        return { action: "replace" as const };
      }
      if (!isResolved<Omit<CloudAgentProps, "environment">>(rest)) {
        const sameOrUnknownExplicitName =
          rest.name !== undefined &&
          (!isResolved(rest.name) || sanitizeRailwayName(rest.name) === output.name);
        return sameOrUnknownExplicitName
          ? { action: "replace" as const, deleteFirst: true }
          : { action: "replace" as const };
      }
      const desiredName = yield* resolveName(
        id,
        rest.name,
        olds?.name === undefined ? output.name : undefined,
      );
      const nameChanged = desiredName !== output.name;
      const variablesChanged =
        olds !== undefined && varsKey(rest.variables) !== varsKey(olds.variables);
      if (nameChanged) {
        return { action: "replace" as const };
      }
      if (variablesChanged) {
        return rest.name !== undefined
          ? { action: "replace" as const, deleteFirst: true }
          : { action: "replace" as const };
      }
      return { action: "noop" as const };
    }),

    read: Effect.fn(function* ({ id, olds, output, previous }) {
      const name = yield* resolveName(id, olds?.name, output?.name);
      const environmentId =
        output?.environmentId ??
        (olds !== undefined ? environmentIdOf(olds.environment) : undefined);
      if (environmentId === undefined) return undefined;
      const found =
        output?.cloudAgentId !== undefined && output.cloudAgentId.length > 0
          ? yield* findById(environmentId, output.cloudAgentId)
          : yield* findByName(environmentId, name);
      if (found === undefined || isGone(found)) return undefined;
      const attrs = toAttrs(found, {
        name,
        environmentId,
        projectId:
          output?.projectId ?? (olds !== undefined ? projectIdOf(olds.environment) : undefined),
      });
      if (output !== undefined) return attrs;
      const judged = yield* ownership.judgeFound(
        { kind: "cloudAgent", environmentId, name, id: found.id },
        attrs,
      );
      if (judged !== undefined) return judged;
      if (previous?.cloudAgentId === found.id) return attrs;
      return olds?.name === undefined && matchesAlchemyPhysicalName(found.name)
        ? attrs
        : Unowned(attrs);
    }),

    list: () =>
      listInOwnedProjects(
        "cloudAgent",
        ({ project, environmentIds, owns }) =>
          Effect.forEach(environmentIds, (environmentId) =>
            cloudAgents(environmentId).pipe(
              // A workspace without Priority Boarding has no agents for nuke to delete.
              Effect.catchTag(["RailwayForbidden", "RailwayPlanLimitExceeded"], () =>
                Effect.succeed([] as CloudRow[]),
              ),
              Effect.map((agents) =>
                agents
                  .filter(
                    (agent) =>
                      !isGone(agent) &&
                      owns("cloudAgent", { id: agent.id, name: agent.name ?? "" }, environmentId),
                  )
                  .map((agent) => toAttrs(agent, { environmentId, projectId: project.projectId })),
              ),
            ),
          ).pipe(Effect.map((nested) => nested.flat())),
        (row) => row.cloudAgentId,
      ),

    reconcile: Effect.fn(function* ({ id, fqn, news, olds, output }) {
      const props = news;
      const environmentId = environmentIdOf(props.environment) ?? output?.environmentId;
      if (environmentId === undefined) {
        return yield* new CloudAgentEnvironmentRequired({
          message: "CloudAgent requires a resolved Railway.Project or Railway.Environment",
        });
      }
      const name = yield* resolveName(
        id,
        props.name,
        olds === undefined || olds.name === undefined ? output?.name : undefined,
      );
      const projectId = projectIdOf(props.environment) ?? output?.projectId ?? "";
      const reconcile = { output, olds };
      const owned = {
        kind: "cloudAgent",
        environmentId,
        name,
        creator: { fqn, userGiven: props.name !== undefined },
      } as const;
      const gateColdAgent = (found: CloudRow) =>
        resolveRacedCreate(found, {
          target: { ...owned, id: found.id },
          generated:
            (output?.cloudAgentId === undefined || output.cloudAgentId.length === 0) &&
            props.name === undefined,
          resourceType: "Railway.CloudAgent",
          logicalId: id,
          reconcile,
        });

      const hasRecordedId = output?.cloudAgentId !== undefined && output.cloudAgentId.length > 0;
      const byId = hasRecordedId ? yield* findById(environmentId, output.cloudAgentId) : undefined;
      const liveById = byId !== undefined && !isGone(byId) ? byId : undefined;

      let current: CloudRow;
      if (liveById !== undefined) {
        yield* ownership.beforeCreate({ ...owned, id: liveById.id }, reconcile);
        current = liveById;
      } else {
        let found: CloudRow | undefined;
        if (!hasRecordedId) {
          const byName = yield* findByName(environmentId, name);
          found = byName === undefined ? undefined : yield* gateColdAgent(byName);
        }

        if (found === undefined || isGone(found)) {
          const created = yield* cloudAgentCreate({
            environmentId,
            name,
            ...(props.variables !== undefined ? { variables: props.variables } : {}),
          }).pipe(
            Effect.catchTag("RailwayValidationError", (error) =>
              findByName(environmentId, name).pipe(
                Effect.flatMap((existing) =>
                  existing !== undefined ? gateColdAgent(existing) : Effect.fail(error),
                ),
              ),
            ),
          );
          found = !isGone(created) ? created : yield* findByName(environmentId, name);
        }
        if (found === undefined || isGone(found)) {
          return yield* new CloudAgentNotCreated({ resourceName: name, environmentId });
        }
        current = found;
        yield* ownership.afterCreate({ ...owned, id: output?.cloudAgentId }, current.id, reconcile);
      }

      return toAttrs(current, { name, environmentId, projectId });
    }),

    delete: Effect.fn(function* ({ output, force }) {
      const cloudAgentId = output.cloudAgentId;
      if (cloudAgentId.length === 0) return;
      const owned = {
        kind: "cloudAgent",
        environmentId: output.environmentId,
        name: output.name,
        id: cloudAgentId,
      } as const;
      yield* ownership.beforeDelete(owned, { force });
      let present = output.environmentId.length === 0;
      if (!present) {
        const found = yield* findById(output.environmentId, cloudAgentId);
        present = !isGone(found);
      }
      if (present) {
        yield* cloudAgentDelete(cloudAgentId);
        if (output.environmentId.length > 0) {
          yield* waitUntilGone(output.environmentId, cloudAgentId);
        }
      }
      yield* ownership.afterDelete(owned, { force });
    }),
  });

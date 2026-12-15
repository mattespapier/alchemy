import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import { Railway, type Environment as RailwayEnvironment } from "@distilled.cloud/railway";
import { Unowned, stripUnowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Output from "alchemy/Output";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import {
  collect,
  deleteResendingOnGatewayError,
  environmentVolumes,
  failNothingFound,
  isOutcomeUnknown,
  waitUntilDeleted,
  idPending,
  projectIdOf,
} from "./GraphQL.ts";
import { deleteVolumeIfOrphaned } from "./internal/environmentVolume.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { refuseRacedCreate } from "./internal/racedCreate.ts";
import {
  createRailwayEnvironmentName,
  matchesAlchemyEnvironmentName,
  matchesAlchemyPhysicalName,
  sanitizeRailwayEnvironmentName,
} from "./Metadata.ts";
import { listInOwnedProjects, type Project, type ProjectRef } from "./Project.ts";
import type { Providers } from "./Providers.ts";
import { retryDeleteOnShortRateLimit, waitOutEnvironmentCreateRateLimit } from "./transient.ts";

const environmentFields = <E>(env: Query<RailwayEnvironment, E>) => ({
  id: env.id,
  name: env.name,
  projectId: env.projectId,
  isEphemeral: env.isEphemeral,
  deletedAt: env.deletedAt,
});
type CloudEnvironment = UnwrapPlan<ReturnType<typeof environmentFields>>;

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Project(...)` and `Project(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

export interface EnvironmentProps {
  /**
   * Parent Railway Project. Accepts a `Railway.Project` resource, an Effect
   * that produces one, or a {@link ProjectRef} (`{ projectId, environmentId }`)
   * for a project made outside this stack. Changing it replaces the Environment.
   */
  project: Ref<Project | ProjectRef>;
  /**
   * Environment name. Unique per project. If omitted, a unique name is
   * generated from the stack, stage and logical ID. Changing it updates
   * the environment in place via `environmentRename`.
   */
  name?: string;
  /**
   * Whether to create an ephemeral (PR) environment, listed under
   * PR Environments in Railway. Create-only; changing it does nothing until
   * the environment is replaced. Does not enable Railway's automatic PR
   * deployments.
   * @default false
   */
  ephemeral?: boolean;
  /**
   * Fork this environment from an existing one (`sourceEnvironmentId`).
   * Create-only; changing it does nothing until the environment is replaced.
   * Pass the project's `environmentId` to copy production's services, volumes,
   * and variables.
   */
  sourceEnvironmentId?: string;
}

export type Environment = Resource<
  "Railway.Environment",
  EnvironmentProps,
  {
    /** Railway environment id. */
    environmentId: string;
    /** Physical environment name (unique per project). */
    name: string;
    /** Parent Railway project id. */
    projectId: string;
    /** Whether this is an ephemeral (PR) environment. */
    isEphemeral: boolean;
    /** Dashboard URL for this environment. */
    url: string;
  },
  never,
  Providers,
  EnvironmentLookup
>;

/**
 * What {@link Environment.lookup} finds an environment by: its name in a
 * project, or its id.
 */
export type EnvironmentLookup =
  | {
      /** Railway project id the environment belongs to. */
      readonly projectId: string;
      /** Exact environment name (unique per project), e.g. `"production"`. */
      readonly name: string;
    }
  | {
      /** Railway environment id. */
      readonly environmentId: string;
      /** Railway project id; when given, an environment of another project does not match. */
      readonly projectId?: string;
    };

const EnvironmentResource = Resource<Environment>("Railway.Environment");

const resolveEnvironmentProps = (
  props: EnvironmentProps | Effect.Effect<EnvironmentProps, never, Providers>,
): Effect.Effect<EnvironmentProps, never, Providers> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const project = Effect.isEffect(resolved.project)
      ? yield* resolved.project as Effect.Effect<Project | ProjectRef, never, Providers>
      : resolved.project;
    return { ...resolved, project };
  });

/**
 * A Railway.Environment is an extra deploy environment under a Project
 * (staging, preview, …). The production environment is created with the
 * Project — do not recreate it as an Environment resource.
 *
 * @see https://docs.railway.com/guides/environments
 *
 * ### Create an extra environment
 * Alchemy generates a unique name unless you pass one. Production is
 * already on the Project as `environmentId`.
 *
 * **Example:** Staging next to production
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const staging = yield* Railway.Environment("Staging", {
 *   project: site,
 * });
 * ```
 *
 * :::note
 * Prefer omitting `name` in tests and CI so names stay unique and
 * reclaimable.
 * :::
 *
 * :::caution[Changing `project` replaces the Environment]
 * The environment is created in the new project and the old environment is
 * deleted.
 * :::
 *
 * ### A stable name
 * Pass `name` when you need a stable environment name (`staging`).
 * Changing it later updates the environment in place.
 *
 * **Example:** Explicit name
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const staging = yield* Railway.Environment("Staging", {
 *   project: site,
 *   name: "staging",
 * });
 * ```
 *
 * ### Create a PR preview
 * `ephemeral: true` lists the environment under PR Environments in Railway.
 * Create-only; existing environments are not converted on update.
 *
 * **Example:** Ephemeral preview environment
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const preview = yield* Railway.Environment("Preview", {
 *   project: site,
 *   name: "pr-123",
 *   ephemeral: true,
 * });
 * ```
 *
 * ### Fork from production
 * `sourceEnvironmentId` copies services, volumes, configuration, and
 * variables from another environment. Create-only.
 *
 * **Example:** Fork production
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const staging = yield* Railway.Environment("Staging", {
 *   project: site,
 *   sourceEnvironmentId: site.environmentId,
 * });
 * ```
 *
 * ### Looking up an existing environment
 * `Environment.lookup` references an environment Alchemy doesn't manage
 * (created in the Railway dashboard or by another stack), by name in a
 * project or by id. It is read during plan/deploy, never created, updated or
 * deleted. Pass it as `environment`. The deploy fails with
 * `LookupNotFoundError` when nothing matches.
 *
 * **Example:** Deploy into an existing staging environment
 * ```typescript
 * const projectId = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
 * const project = Railway.Project.lookup({ projectId });
 * const staging = Railway.Environment.lookup({ projectId, name: "staging" });
 * const api = yield* Railway.Service("Api", {
 *   project,
 *   environment: staging,
 *   image: "hashicorp/http-echo",
 * });
 * ```
 *
 * ### Module-scope declarations
 * Declare the Project once. Pass it into every child. Resource-valued
 * props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope Environment
 * ```typescript
 * // src/project.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Staging = Railway.Environment("Staging", {
 *   project: Site,
 * });
 * ```
 *
 * ### Adopting an existing environment <!-- api-prose -->
 * An environment created outside Alchemy under the same explicit `name` is
 * never taken over silently. A deploy with no recorded state fails with
 * `OwnedBySomeoneElse` unless you opt in with `--adopt` (or `adopt(true)`).
 *
 * ### Destroying a shared environment <!-- api-prose -->
 * Before deleting an Environment, Alchemy checks its Railway IaC partial claims
 * for objects owned by other stages or tools. If any foreign claim holds live
 * objects, destroy fails with `Railway.EnvironmentInUse` before deleting the
 * environment.
 *
 * @resource
 * @product Project
 */
export const Environment: typeof EnvironmentResource = Object.assign(
  (id: string, props: EnvironmentProps | Effect.Effect<EnvironmentProps, never, Providers>) =>
    EnvironmentResource(id, resolveEnvironmentProps(props)),
  EnvironmentResource,
);

/** Railway answered an environment create without returning the environment. */
export class EnvironmentNotCreated extends Data.TaggedError("Railway.EnvironmentNotCreated")<{
  resourceName: string;
  projectId: string;
}> {
  override get message(): string {
    return `Railway did not return an environment named "${this.resourceName}" in project ${this.projectId} after creating it.`;
  }
}

/**
 * An environment with the requested name already exists and was not created by
 * Alchemy.
 */
export class EnvironmentNameTaken extends Data.TaggedError("Railway.EnvironmentNameTaken")<{
  /** The environment name that is taken. */
  environmentName: string;
  /** Railway project id. */
  projectId: string;
  /** Id of the existing environment. */
  environmentId: string;
}> {
  override get message(): string {
    return `An environment named "${this.environmentName}" already exists in Railway project ${this.projectId} (${this.environmentId}) and was not created by Alchemy, so it won't be adopted. Delete or rename it, or adopt it explicitly.`;
  }
}

/** The Environment was declared without the project it belongs to. */
export class EnvironmentProjectRequired extends Data.TaggedError(
  "Railway.EnvironmentProjectRequired",
)<{ message: string }> {}

const toAttrs = (
  env: CloudEnvironment,
  fallback?: { name?: string; projectId?: string },
): Environment["Attributes"] => {
  const name = env.name || fallback?.name || "";
  const projectId = env.projectId || fallback?.projectId || "";
  return {
    environmentId: env.id,
    name,
    projectId,
    isEphemeral: env.isEphemeral,
    url: `https://railway.com/project/${projectId}?environmentId=${env.id}`,
  };
};

const resolveName = (id: string, name: string | undefined, existing?: string) =>
  Effect.gen(function* () {
    if (name !== undefined) return sanitizeRailwayEnvironmentName(name);
    if (existing !== undefined) return existing;
    return yield* createRailwayEnvironmentName(id);
  });

const isGone = (env: CloudEnvironment | undefined) => env === undefined || env.deletedAt != null;

const readEnvironment = Query.fn((id: string, projectId?: string) =>
  environmentFields(Railway.environment({ id, ...(projectId !== undefined ? { projectId } : {}) })),
);

const projectEnvironments = (projectId: string) =>
  Query.items(Railway.environments({ projectId, first: 50 }).pipe(Query.map(environmentFields)));

const environmentCreate = Query.fn(
  (input: { name: string; projectId: string; ephemeral?: boolean; sourceEnvironmentId?: string }) =>
    environmentFields(Railway.environmentCreate({ input })),
);

const environmentRename = Query.fn((id: string, name: string) =>
  environmentFields(Railway.environmentRename({ id, input: { name } })),
);

const environmentDelete = retryDeleteOnShortRateLimit(
  Query.fn((id: string) => Railway.environmentDelete({ id })),
);

const readProjectDeletedAt = Query.fn((id: string) => ({
  deletedAt: Railway.project({ id }).deletedAt,
}));

const projectGone = (projectId: string) =>
  readProjectDeletedAt(projectId).pipe(
    Effect.map((project) => project.deletedAt != null),
    Effect.catchTags({
      RailwayNotFound: () => Effect.succeed(true),
      RailwayForbidden: () => Effect.succeed(false),
    }),
  );

const getById = (environmentId: string, projectId?: string) =>
  readEnvironment(environmentId, projectId).pipe(
    Effect.map((env) => (isGone(env) ? undefined : env)),
    Effect.catchTags({
      RailwayNotFound: () => Effect.undefined,
      RailwayForbidden: (error) =>
        projectId !== undefined && projectId.length > 0
          ? projectGone(projectId).pipe(
              Effect.flatMap((gone) => (gone ? Effect.undefined : Effect.fail(error))),
            )
          : Effect.fail(error),
    }),
  );

const findByName = (projectId: string, name: string) =>
  projectEnvironments(projectId).pipe(
    Stream.filter((env) => !isGone(env) && env.name === name),
    Stream.take(1),
    Stream.runHead,
    Effect.map((option) => (option._tag === "Some" ? option.value : undefined)),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

/**
 * Observe an Environment from its last known attributes or its props. `lookup`
 * passes the ids it was given as a partial `output`, as a refresh would.
 */
const readEnvironmentAttributes = Effect.fn(function* ({
  id,
  olds,
  output,
}: {
  id: string;
  olds?: EnvironmentProps;
  output?: Partial<Environment["Attributes"]>;
}) {
  const name = yield* resolveName(id, olds?.name, output?.name);
  const projectId =
    output?.projectId ?? (olds !== undefined ? projectIdOf(olds.project) : undefined);
  const found =
    output !== undefined
      ? output.environmentId !== undefined
        ? yield* getById(output.environmentId, output.projectId)
        : undefined
      : projectId !== undefined
        ? yield* findByName(projectId, name)
        : undefined;
  if (found === undefined) return undefined;
  const attrs = toAttrs(found, { name, projectId });
  if (output !== undefined) return attrs;
  return olds?.name === undefined && matchesAlchemyEnvironmentName(found.name)
    ? attrs
    : Unowned(attrs);
});

const matchesAlchemyVolumeName = (name: string): boolean =>
  matchesAlchemyPhysicalName(name) ||
  (name.endsWith("-volume") && matchesAlchemyPhysicalName(name.slice(0, -"-volume".length)));

const orphanedProjectAlchemyVolumeIds = (projectId: string) =>
  collect(
    Railway.project({ id: projectId })
      .volumes({ first: 50 })
      .pipe(
        Query.map((volume) => ({
          id: volume.id,
          name: volume.name,
          volumeInstances: volume
            .volumeInstances({ first: 1 })
            .pipe(Query.map((instance) => instance.id)),
        })),
      ),
  ).pipe(
    Effect.map((volumes) =>
      volumes
        .filter(
          (volume) => volume.volumeInstances.length === 0 && matchesAlchemyVolumeName(volume.name),
        )
        .map((volume) => volume.id),
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as string[])),
  );

export const EnvironmentProvider = () =>
  Provider.succeed(Environment, {
    stables: ["environmentId", "projectId"],
    nuke: { dependsOn: ["Railway.Project"] },

    diff: Effect.fn(function* ({ news, output }) {
      if (news === undefined || output === undefined) return undefined;
      if (!isResolved(news)) {
        const project = !Output.isExpr(news) && "project" in news ? news.project : undefined;
        if (project === undefined || idPending(project, "projectId")) {
          return { action: "replace" as const };
        }
        const nextProjectId = projectIdOf(project);
        if (nextProjectId !== undefined && nextProjectId !== output.projectId) {
          return { action: "replace" as const };
        }
        return undefined;
      }
      const nextProjectId = projectIdOf(news.project);
      if (nextProjectId !== undefined && nextProjectId !== output.projectId) {
        return { action: "replace" as const };
      }
      return undefined;
    }),

    lookup: Effect.fn(function* (props: EnvironmentLookup) {
      if ("name" in props) {
        const found = yield* findByName(props.projectId, props.name);
        return found === undefined ? undefined : toAttrs(found, { projectId: props.projectId });
      }
      // The id finds it; an empty name only stops `read` deriving a physical
      // name, which needs a deploy's resource context. Railway answers an id
      // it doesn't know with Not Authorized, so that is a miss too.
      const attrs = yield* readEnvironmentAttributes({
        id: props.environmentId,
        output: { projectId: props.projectId, environmentId: props.environmentId, name: "" },
      }).pipe(Effect.catchTag("RailwayForbidden", () => Effect.undefined));
      if (attrs === undefined) return undefined;
      if (props.projectId !== undefined && attrs.projectId !== props.projectId) return undefined;
      return stripUnowned(attrs);
    }),

    read: readEnvironmentAttributes,

    list: () =>
      listInOwnedProjects("environment", ({ project, environments, owns }) =>
        Effect.succeed(
          environments
            .filter((env) => owns("environment", { id: env.id, name: env.name }))
            .map((env) => {
              const projectId = env.projectId || project.projectId;
              return {
                environmentId: env.id,
                name: env.name,
                projectId,
                isEphemeral: env.isEphemeral,
                url: `https://railway.com/project/${projectId}?environmentId=${env.id}`,
              };
            }),
        ),
      ),

    reconcile: Effect.fn(function* ({ id, fqn, news, output }) {
      const props = news ?? ({} as EnvironmentProps);
      const projectId = projectIdOf(props.project) ?? output?.projectId;
      if (projectId === undefined) {
        return yield* new EnvironmentProjectRequired({
          message: "Environment requires a resolved Railway.Project",
        });
      }
      const name = yield* resolveName(id, props.name, output?.name);

      const claimRaced = Effect.fnUntraced(function* (found: CloudEnvironment | undefined) {
        if (
          found === undefined ||
          props.name === undefined ||
          (yield* ownership.resolveAdopt(fqn))
        ) {
          return found;
        }
        return yield* refuseRacedCreate(found, {
          name,
          resourceType: "Railway.Environment",
          logicalId: id,
        });
      });

      const storedId = output?.environmentId;
      let current: CloudEnvironment | undefined =
        storedId !== undefined
          ? yield* getById(storedId, output?.projectId)
          : yield* findByName(projectId, name).pipe(Effect.flatMap(claimRaced));

      if (current === undefined) {
        current = yield* waitOutEnvironmentCreateRateLimit(
          environmentCreate({
            name,
            projectId,
            ...(props.ephemeral !== undefined ? { ephemeral: props.ephemeral } : {}),
            ...(props.sourceEnvironmentId !== undefined
              ? { sourceEnvironmentId: props.sourceEnvironmentId }
              : {}),
          }),
        ).pipe(
          // A fork copies services and volumes before Railway answers, so after no answer
          // look for it by name.
          Effect.catchIf(
            (error) => error._tag === "RailwayNameTaken" || isOutcomeUnknown(error),
            (error) =>
              findByName(projectId, name).pipe(
                Effect.repeat({
                  schedule: Schedule.spaced("5 seconds"),
                  until: (found) => found !== undefined || !isOutcomeUnknown(error),
                  times: 6,
                }),
                Effect.flatMap(
                  Effect.fnUntraced(function* (found) {
                    if (found === undefined) {
                      return yield* failNothingFound(error, "Railway.Environment", name);
                    }
                    const adopt = yield* ownership.resolveAdopt(fqn);
                    if (
                      storedId !== undefined &&
                      (error._tag === "RailwayNameTaken" || props.name !== undefined) &&
                      !adopt
                    ) {
                      return yield* new EnvironmentNameTaken({
                        environmentName: name,
                        projectId,
                        environmentId: found.id,
                      });
                    }
                    if (props.name === undefined || adopt) return found;
                    return yield* refuseRacedCreate(found, {
                      name,
                      resourceType: "Railway.Environment",
                      logicalId: id,
                    });
                  }),
                ),
              ),
          ),
        );
      }

      if (current === undefined || isGone(current)) {
        return yield* new EnvironmentNotCreated({ resourceName: name, projectId });
      }

      if (current.name !== name) {
        current = yield* environmentRename(current.id, name);
      }

      return toAttrs(current, { name, projectId });
    }),

    delete: Effect.fn(function* ({ output, force }) {
      const environmentId = output.environmentId;
      if (environmentId.length === 0) return;
      yield* ownership.beforeDelete(
        { kind: "environment", environmentId, name: output.name, projectId: output.projectId },
        { force },
      );
      const gone = getById(environmentId, output.projectId).pipe(
        Effect.map((env) => env === undefined),
      );
      // Read before the delete: a volume this environment held last is left with no
      // instance when it goes. On a retried destroy after `environmentDelete` already
      // succeeded, `environmentVolumes` returns empty or `RailwayNotFound`, so fall
      // back to scanning `project.volumes` for orphaned Alchemy-named volumes.
      const envVolumeIds =
        output.projectId.length > 0
          ? yield* environmentVolumes(environmentId, output.projectId, (instance) => ({
              volumeId: instance.volumeId,
            })).pipe(
              Effect.map((rows) => [...new Set(rows.map((row) => row.volumeId))]),
              Effect.catchTags({
                RailwayNotFound: () => Effect.succeed([] as string[]),
                RailwayForbidden: (error) =>
                  projectGone(output.projectId).pipe(
                    Effect.flatMap((parentGone) =>
                      parentGone
                        ? Effect.succeed<string[] | undefined>(undefined)
                        : Effect.fail(error),
                    ),
                  ),
              }),
            )
          : [];
      if (envVolumeIds === undefined) return;
      const alreadyGone = envVolumeIds.length === 0 && (yield* gone);
      const volumeIds =
        alreadyGone && output.projectId.length > 0
          ? yield* orphanedProjectAlchemyVolumeIds(output.projectId)
          : envVolumeIds;
      if (!alreadyGone) {
        yield* deleteResendingOnGatewayError(
          environmentDelete(environmentId).pipe(
            Effect.catchTag("RailwayNotFound", () => Effect.void),
          ),
          gone,
          { resendOnProcessingError: true },
        );
        yield* waitUntilDeleted("Environment", environmentId, gone);
      }
      yield* Effect.forEach(
        volumeIds,
        (volumeId) =>
          deleteVolumeIfOrphaned({ volumeId, environmentId, projectId: output.projectId }),
        { discard: true },
      );
    }),
  });

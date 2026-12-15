import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import { Railway, type Project as RailwayProject } from "@distilled.cloud/railway";
import { OwnedBySomeoneElse, Unowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import { RailwayEnvironment } from "./Environment.ts";
import { deleteResendingOnGatewayError, waitUntilDeleted } from "./GraphQL.ts";
import {
  queryWorkspaceProjectsWithEnvironments,
  RailwayClientState,
} from "./internal/clientState.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { createRailwayName, matchesAlchemyPhysicalName, sanitizeRailwayName } from "./Metadata.ts";
import type { Providers } from "./Providers.ts";
import { retryDeleteOnShortRateLimit, waitOutProjectCreateRateLimit } from "./transient.ts";

const projectFields = <E>(project: Query<RailwayProject, E>) => ({
  id: project.id,
  name: project.name,
  description: project.description,
  workspaceId: project.workspaceId,
  primaryEnvironmentId: project.primaryEnvironmentId,
  baseEnvironmentId: project.baseEnvironmentId,
  createdAt: project.createdAt,
  deletedAt: project.deletedAt,
});
type CloudProject = UnwrapPlan<ReturnType<typeof projectFields>>;

export interface ProjectProps {
  /**
   * Project name. Railway lets names repeat in a workspace. If omitted, a unique name is
   * generated from the stack, stage and logical ID. Changing it updates
   * the project in place.
   */
  name?: string;
  /**
   * Workspace to create the project in. Changing it replaces the project.
   *
   * @default the token's workspace
   */
  workspaceId?: string;
  /** Human-readable description. Updates in place; removing it clears it. */
  description?: string;
  /**
   * Name of the environment created with the project. Create-only; changing
   * it does nothing until the project is replaced.
   *
   * @default "production"
   */
  defaultEnvironmentName?: string;
}

export type Project = Resource<
  "Railway.Project",
  ProjectProps,
  {
    /** Railway project id. */
    projectId: string;
    /** Physical project name. Railway does not require it to be unique. */
    name: string;
    /** Workspace the project lives in. */
    workspaceId: string;
    /** Primary / base environment id created with the project. */
    environmentId: string;
    /** Dashboard URL (`https://railway.com/project/{projectId}`). */
    url: string;
  },
  never,
  Providers,
  ProjectLookup
>;

/**
 * What {@link Project.lookup} finds a project by: its id, or its name in a
 * workspace.
 */
export type ProjectLookup =
  | {
      /** Railway project id. */
      readonly projectId: string;
    }
  | {
      /** Exact project name. Railway lets names repeat; two live matches fail the lookup. */
      readonly name: string;
      /**
       * Workspace to search.
       * @default the token's workspace
       */
      readonly workspaceId?: string;
    };

/**
 * A Railway.Project is a workspace-scoped namespace. It owns environments
 * and services. Railway lets project names repeat, so the id is what
 * identifies a project.
 *
 * @see https://docs.railway.com/guides/projects
 *
 * ### Create a Project
 * Alchemy generates a unique name unless you pass one. `url` is the
 * dashboard URL. A production environment is created with the project —
 * do not recreate it as an Environment resource.
 *
 * **Example:** Generated name
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * ```
 *
 * :::note
 * Prefer omitting `name` in tests and CI so names stay unique and
 * reclaimable.
 * :::
 *
 * ### A stable name
 * Pass `name` when you need a stable project name. Changing it later
 * updates the project in place.
 *
 * **Example:** Explicit name
 * ```typescript
 * const site = yield* Railway.Project("Site", {
 *   name: "my-site",
 * });
 * ```
 *
 * ### Description
 * `description` is optional and updates in place.
 *
 * **Example:** With description
 * ```typescript
 * const site = yield* Railway.Project("Site", {
 *   description: "production web app",
 * });
 * ```
 *
 * ### Workspace
 * Workspace defaults to the token's workspace. Pass `workspaceId` to pin it.
 *
 * **Example:** Pin a workspace
 * ```typescript
 * const site = yield* Railway.Project("Site", {
 *   workspaceId: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
 * });
 * ```
 *
 * :::caution[Changing `workspaceId` replaces the Project]
 * The Project is created in the new workspace. The old Project is deleted.
 * :::
 *
 * ### Default environment name
 * `defaultEnvironmentName` is create-only. Railway's default is
 * `production`. Extra environments (staging) are a separate Environment
 * resource.
 *
 * **Example:** Custom default environment
 * ```typescript
 * const site = yield* Railway.Project("Site", {
 *   defaultEnvironmentName: "production",
 * });
 * ```
 *
 * ### Deploy with a project token
 * A project token reaches one environment of an existing project and cannot
 * create a Project. Pass a {@link ProjectRef} as `project` instead.
 *
 * **Example:** Place a Service with a project token
 * ```typescript
 * // RAILWAY_TOKEN holds the project token.
 * const project = { projectId: "<project id>", environmentId: "<environment id>" };
 * const api = yield* Railway.Service("Api", { project, image: "hashicorp/http-echo" });
 * ```
 *
 * ### Looking up an existing project
 * `Project.lookup` references a project Alchemy doesn't manage (created in
 * the Railway dashboard or by another stack), by id or by name. It is read
 * during plan/deploy, never created, updated or deleted. Pass it as
 * `project` like a declared Project. The deploy fails with
 * `LookupNotFoundError` when nothing matches.
 *
 * **Example:** Deploy a Service into a project made in the dashboard
 * ```typescript
 * const project = Railway.Project.lookup({ name: "my-app" });
 * const api = yield* Railway.Service("Api", {
 *   project,
 *   image: "hashicorp/http-echo",
 * });
 * ```
 *
 * **Example:** By id
 * ```typescript
 * const project = Railway.Project.lookup({
 *   projectId: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
 * });
 * ```
 *
 * ### Module-scope declarations
 * Declare the Project once. Pass it into every child. Resource-valued
 * props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope Project
 * ```typescript
 * // src/project.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * ```
 *
 * ### Adopting an existing project <!-- api-prose -->
 * A project created outside Alchemy under the same explicit `name` is never
 * taken over silently. A deploy with no recorded state fails with
 * `OwnedBySomeoneElse` unless you opt in with `--adopt` (or `adopt(true)`).
 *
 * ### Destroying a shared project <!-- api-prose -->
 * Before deleting a Project, Alchemy checks every environment in the project
 * for Railway IaC partial claims belonging to other stages or tools. If any
 * foreign claim holds live objects, destroy fails with
 * `Railway.EnvironmentInUse` before deleting the project.
 *
 * @resource
 * @product Project
 */
export const Project = Resource<Project>("Railway.Project");

/**
 * A project known by its ids instead of a `Railway.Project`, such as the one a
 * project token in `RAILWAY_TOKEN` reaches. Resources placed in it never create
 * or look up the project. Pass it as `project` on any resource that takes one.
 */
export interface ProjectRef {
  /** Railway project id. */
  readonly projectId: string;
  /** Railway environment id. Resources that name no environment go here. */
  readonly environmentId: string;
}

/** Railway answered a project create without returning the project. */
export class ProjectNotCreated extends Data.TaggedError("Railway.ProjectNotCreated")<{
  /** Physical name of the project that was created. */
  resourceName: string;
}> {
  override get message(): string {
    return `Railway did not return a project named "${this.resourceName}" after creating it.`;
  }
}

/**
 * {@link Project.lookup} by name matched more than one live project. Railway lets
 * project names repeat; look it up by id instead.
 */
export class ProjectLookupAmbiguous extends Data.TaggedError("Railway.ProjectLookupAmbiguous")<{
  /** The project name that was looked up. */
  projectName: string;
  /** Workspace that was searched. */
  workspaceId: string;
  /** Ids of the projects with that name. */
  projectIds: string[];
}> {
  override get message(): string {
    return `${this.projectIds.length} Railway projects are named "${this.projectName}" in workspace ${this.workspaceId} (${this.projectIds.join(", ")}). Look the project up by projectId instead.`;
  }
}

/** Workspace id from a get-by-id or list-node Project payload. */
export const workspaceIdOf = (
  project: {
    readonly workspaceId?: string | null;
    readonly workspace?: { readonly id?: string | null } | null;
  },
  fallback?: string,
): string => project.workspaceId ?? project.workspace?.id ?? fallback ?? "";

/** Primary environment id from a get-by-id or list-node Project payload. */
export const environmentIdOf = (project: {
  readonly primaryEnvironmentId?: string | null;
  readonly baseEnvironmentId?: string | null;
  readonly baseEnvironment?: { readonly id?: string | null } | null;
}): string =>
  project.primaryEnvironmentId ?? project.baseEnvironmentId ?? project.baseEnvironment?.id ?? "";

const toAttrs = (
  project: CloudProject,
  fallback?: { name?: string; workspaceId?: string; environmentId?: string },
): Project["Attributes"] => {
  const name = project.name || fallback?.name || "";
  return {
    projectId: project.id,
    name,
    workspaceId: workspaceIdOf(project, fallback?.workspaceId),
    environmentId: environmentIdOf(project) || fallback?.environmentId || "",
    url: `https://railway.com/project/${project.id}`,
  };
};

const liveEnvironments = (projectId: string, first: number) =>
  Query.items(
    Railway.environments({ projectId, first }).pipe(
      Query.map((env) => ({ id: env.id, deletedAt: env.deletedAt })),
    ),
  );

const fillEnvironmentId = (attrs: Project["Attributes"]) => {
  if (attrs.environmentId.length > 0) return Effect.succeed(attrs);
  return liveEnvironments(attrs.projectId, 5).pipe(
    Stream.filter((env) => env.deletedAt == null),
    Stream.take(1),
    Stream.runHead,
    Effect.map((option) =>
      option._tag === "Some" ? { ...attrs, environmentId: option.value.id } : attrs,
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed(attrs)),
  );
};

const resolveName = (id: string, name: string | undefined, existing?: string) =>
  Effect.gen(function* () {
    if (name !== undefined) return sanitizeRailwayName(name);
    if (existing !== undefined) return existing;
    return yield* createRailwayName(id);
  });

const isGone = (project: CloudProject | undefined) =>
  project === undefined || project.deletedAt != null;

const readProject = Query.fn((id: string) => projectFields(Railway.project({ id })));

const getById = (projectId: string) =>
  readProject(projectId).pipe(
    Effect.map((project) => (isGone(project) ? undefined : project)),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const currentWorkspaceId = Effect.fn(function* () {
  const env = yield* RailwayEnvironment.current;
  return env.workspaceId;
});

const projectCreate = Query.fn(
  (input: {
    name: string;
    workspaceId: string;
    description?: string;
    defaultEnvironmentName?: string;
  }) => projectFields(Railway.projectCreate({ input })),
);

export const createProject = (input: {
  name: string;
  workspaceId: string;
  description?: string;
  defaultEnvironmentName?: string;
}) =>
  waitOutProjectCreateRateLimit(
    projectCreate({
      name: input.name,
      workspaceId: input.workspaceId,
      ...(input.description !== undefined ? { description: input.description } : {}),
      ...(input.defaultEnvironmentName !== undefined
        ? { defaultEnvironmentName: input.defaultEnvironmentName }
        : {}),
    }),
  );

const projectUpdate = Query.fn((id: string, input: { name?: string; description?: string }) =>
  projectFields(Railway.projectUpdate({ id, input })),
);

const projectDelete = retryDeleteOnShortRateLimit(
  Query.fn((id: string) => Railway.projectDelete({ id })),
);

const workspaceProjects = (workspaceId: string) =>
  Query.items(
    Railway.projects({ workspaceId, first: 50, includeDeleted: false }).pipe(
      Query.map(projectFields),
    ),
  );

const findByName = (workspaceId: string, name: string) =>
  workspaceProjects(workspaceId).pipe(
    Stream.filter((project) => !isGone(project) && project.name === name),
    Stream.take(1),
    Stream.runHead,
    Effect.map((option) => (option._tag === "Some" ? option.value : undefined)),
  );

const firstByName = (workspaceId: string, name: string) =>
  workspaceProjects(workspaceId).pipe(
    Stream.filter((project) => !isGone(project) && project.name === name),
    Stream.runCollect,
    Effect.map((projects) =>
      Array.from(projects).reduce<CloudProject | undefined>(
        (first, project) =>
          first === undefined ||
          project.createdAt < first.createdAt ||
          (project.createdAt === first.createdAt && project.id < first.id)
            ? project
            : first,
        undefined,
      ),
    ),
  );

/** A live project's attributes by id, or `undefined` when it is gone. */
export const lookupProjectById = (projectId: string) =>
  getById(projectId).pipe(
    Effect.flatMap((project) =>
      project === undefined ? Effect.undefined : fillEnvironmentId(toAttrs(project)),
    ),
  );

const lookupProjectByName = Effect.fn(function* (name: string, workspaceId: string) {
  const named = yield* workspaceProjects(workspaceId).pipe(
    Stream.filter((project) => !isGone(project) && project.name === name),
    Stream.runCollect,
  );
  const matches = Array.from(named);
  if (matches.length > 1) {
    return yield* new ProjectLookupAmbiguous({
      projectName: name,
      workspaceId,
      projectIds: matches.map((project) => project.id),
    });
  }
  const [found] = matches;
  return found === undefined
    ? undefined
    : yield* fillEnvironmentId(toAttrs(found, { workspaceId }));
});

const deleteProjectById = Effect.fn(function* (projectId: string) {
  const gone = getById(projectId).pipe(Effect.map((project) => project === undefined));
  yield* deleteResendingOnGatewayError(
    projectDelete(projectId).pipe(Effect.catchTag("RailwayNotFound", () => Effect.void)),
    gone,
  );
  yield* waitUntilDeleted("Project", projectId, gone);
});

/** Every live workspace project. */
const workspaceLiveProjects = Effect.fn(function* () {
  const workspaceId = yield* currentWorkspaceId();
  const state = yield* Effect.serviceOption(RailwayClientState);
  const projects = Option.isSome(state)
    ? yield* state.value.readWorkspaceProjects(workspaceId)
    : yield* workspaceProjects(workspaceId).pipe(Stream.runCollect);
  return Array.from(projects)
    .filter((project) => !isGone(project))
    .map((project) => toAttrs(project, { workspaceId }));
});

/** Every live workspace project along with its first page of claim environments. */
const workspaceLiveProjectsWithEnvironments = Effect.fn(function* () {
  const workspaceId = yield* currentWorkspaceId();
  const state = yield* Effect.serviceOption(RailwayClientState);
  const projects = Option.isSome(state)
    ? yield* state.value.readWorkspaceProjectsWithEnvironments(workspaceId)
    : yield* queryWorkspaceProjectsWithEnvironments(workspaceId);
  return projects
    .filter((project) => !isGone(project))
    .map((project) => ({
      project: toAttrs(project, { workspaceId }),
      environments: project.environments,
    }));
});

/**
 * A project a child `list()` searches: the environments to read and how to
 * judge what they hold.
 */
interface ProjectScan {
  readonly project: Project["Attributes"];
  readonly environmentIds: ReadonlyArray<string>;
  readonly environments: ownership.ListScope["environments"];
  readonly owns: ownership.ListScope["owns"];
}

const catchDeletedProject =
  <B>(projectId: string, fallback: B) =>
  <A, E extends { readonly _tag: string }, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(
      Effect.catchIf(
        (error) => error._tag === "RailwayNotFound",
        () => Effect.succeed(fallback),
      ),
      Effect.catchIf(
        (error) => error._tag === "RailwayForbidden",
        (error) =>
          getById(projectId).pipe(
            Effect.flatMap((project) =>
              project === undefined ? Effect.succeed(fallback) : Effect.fail(error),
            ),
          ),
      ),
    );

/**
 * Collect a child kind from workspace projects whose environments hold
 * `alchemy-*` `iacPartials` claims (or, for `"environment"`, Alchemy-named
 * environments that hold no unowned or foreign resources). A project deleted
 * mid-scan yields nothing, and of rows sharing a `key` the first is kept.
 */
export const listInOwnedProjects = <A, E extends { readonly _tag: string }, R>(
  kind: Exclude<ownership.OwnedKind, "project">,
  collect: (scan: ProjectScan) => Effect.Effect<ReadonlyArray<A>, E, R>,
  key?: (row: A) => string,
) =>
  Effect.gen(function* () {
    const projects = yield* workspaceLiveProjectsWithEnvironments();
    const rows = yield* Effect.forEach(
      projects,
      ({ project, environments }) =>
        Effect.gen(function* () {
          const scope = yield* ownership.judgeListed(project.projectId, kind, environments);
          if (scope.environmentIds.length === 0) return [];
          return yield* collect({ project, ...scope });
        }).pipe(catchDeletedProject(project.projectId, [])),
      { concurrency: 4 },
    );
    if (key === undefined) return rows.flat();
    const seen = new Set<string>();
    return rows.flat().filter((row) => {
      const id = key(row);
      if (seen.has(id)) return false;
      seen.add(id);
      return true;
    });
  });

/**
 * Workspace projects whose name has the shape Alchemy generates. A name is not
 * proof of ownership, so `list()` checks claims as well.
 */
export const ownedProjects = Effect.fn(function* () {
  const projects = yield* workspaceLiveProjects();
  return projects.filter((project) => matchesAlchemyPhysicalName(project.name));
});

/**
 * The projects `alchemy nuke` may delete: name-shaped projects whose live
 * resources are all claimed by Alchemy stages.
 */
export const listOwnedProjects = () =>
  Effect.gen(function* () {
    const projects = (yield* workspaceLiveProjectsWithEnvironments()).filter(({ project }) =>
      matchesAlchemyPhysicalName(project.name),
    );
    const owned = yield* Effect.filter(
      projects,
      ({ project, environments }) =>
        ownership
          .alchemyClaimsEveryResource(project.projectId, environments)
          .pipe(catchDeletedProject(project.projectId, false)),
      { concurrency: 4 },
    );
    return owned.map(({ project }) => project);
  });

/**
 * Live environment ids under a project, including the stamped primary.
 * `list()` walks these so partition environments are not invisible.
 */
export const projectEnvironmentIds = (project: { projectId: string; environmentId: string }) =>
  liveEnvironments(project.projectId, 50).pipe(
    Stream.filter((env) => env.deletedAt == null),
    Stream.map((env) => env.id),
    Stream.runCollect,
    Effect.map((ids) => {
      const set = new Set(Array.from(ids));
      if (project.environmentId.length > 0) {
        set.add(project.environmentId);
      }
      return Array.from(set);
    }),
    Effect.catchTag("RailwayNotFound", () =>
      Effect.succeed(project.environmentId.length > 0 ? [project.environmentId] : []),
    ),
  );

/** Observe a Project from its last known attributes or its props. */
const readProjectAttributes = Effect.fn(function* ({
  id,
  olds,
  output,
}: {
  id: string;
  olds?: ProjectProps;
  output?: Partial<Project["Attributes"]>;
}) {
  const name = yield* resolveName(id, olds?.name, output?.name);
  let workspaceId = output?.workspaceId ?? olds?.workspaceId;
  let found;
  if (output !== undefined) {
    found = output.projectId !== undefined ? yield* getById(output.projectId) : undefined;
  } else {
    workspaceId ??= yield* currentWorkspaceId();
    found = yield* findByName(workspaceId, name);
  }
  if (found === undefined) return undefined;
  const attrs = yield* fillEnvironmentId(
    toAttrs(found, { name, workspaceId, environmentId: output?.environmentId }),
  );
  if (output !== undefined) return attrs;
  return olds?.name === undefined && matchesAlchemyPhysicalName(found.name)
    ? attrs
    : Unowned(attrs);
});

export const ProjectProvider = () =>
  Provider.succeed(Project, {
    stables: ["projectId", "workspaceId", "environmentId"],

    diff: Effect.fn(function* ({ news, output }) {
      if (news === undefined || output === undefined) return undefined;
      const workspaceId = "workspaceId" in news ? news.workspaceId : undefined;
      const workspaceChanged =
        (workspaceId !== undefined &&
          typeof workspaceId !== "string" &&
          !isResolved(workspaceId)) ||
        (typeof workspaceId === "string" && workspaceId !== output.workspaceId);
      if (workspaceChanged) {
        return { action: "replace" as const };
      }
      return undefined;
    }),

    lookup: Effect.fn(function* (props: ProjectLookup) {
      if ("name" in props) {
        const workspaceId = props.workspaceId ?? (yield* currentWorkspaceId());
        return yield* lookupProjectByName(props.name, workspaceId);
      }
      // Railway answers an id it doesn't know with Not Authorized, so that is a miss too.
      return yield* lookupProjectById(props.projectId).pipe(
        Effect.catchTag("RailwayForbidden", () => Effect.undefined),
      );
    }),

    read: readProjectAttributes,

    list: listOwnedProjects,

    reconcile: Effect.fn(function* ({ id, fqn, news, olds, output }) {
      const props = news ?? {};
      const name = yield* resolveName(id, props.name, output?.name);
      const workspaceId = props.workspaceId ?? output?.workspaceId ?? (yield* currentWorkspaceId());

      let current: CloudProject | undefined =
        output?.projectId !== undefined
          ? yield* getById(output.projectId)
          : yield* findByName(workspaceId, name);
      // With no stored id, a same-named project is ours only when Alchemy generated the
      // name or the resource adopts.
      if (
        output?.projectId === undefined &&
        current !== undefined &&
        props.name !== undefined &&
        !(yield* ownership.resolveAdopt(fqn))
      ) {
        return yield* new OwnedBySomeoneElse({
          message:
            `Cannot create Railway project '${name}': the workspace already has one under that ` +
            `name (${current.id}) that this Alchemy stage did not create. Choose another name, ` +
            "or deploy again with --adopt to take it over.",
          resourceType: "Railway.Project",
          logicalId: id,
          physicalName: name,
        });
      }

      if (current === undefined) {
        const created = yield* createProject({
          name,
          workspaceId,
          ...(props.description !== undefined ? { description: props.description } : {}),
          ...(props.defaultEnvironmentName !== undefined
            ? { defaultEnvironmentName: props.defaultEnvironmentName }
            : {}),
        });
        // Railway lets project names repeat, so racing creators keep the first-created one.
        const first =
          output?.projectId === undefined ? yield* firstByName(workspaceId, name) : undefined;
        if (first !== undefined && first.id !== created.id) {
          yield* deleteProjectById(created.id);
          if (props.name !== undefined && !(yield* ownership.resolveAdopt(fqn))) {
            return yield* new OwnedBySomeoneElse({
              message:
                `Cannot create Railway project '${name}': another deploy created one under ` +
                `that name (${first.id}) at the same time. Choose another name, or deploy ` +
                "again with --adopt to take it over.",
              resourceType: "Railway.Project",
              logicalId: id,
              physicalName: name,
            });
          }
          current = first;
        } else {
          current = created;
        }
      }

      if (current === undefined || isGone(current)) {
        return yield* new ProjectNotCreated({ resourceName: name });
      }

      const nameChanged = current.name !== name;
      const desiredDescription =
        props.description ?? (olds?.description !== undefined ? "" : undefined);
      const descriptionChanged =
        desiredDescription !== undefined && desiredDescription !== (current.description ?? "");
      if (nameChanged || descriptionChanged) {
        current = yield* projectUpdate(current.id, {
          ...(nameChanged ? { name } : {}),
          ...(descriptionChanged ? { description: desiredDescription } : {}),
        });
      }

      return yield* fillEnvironmentId(
        toAttrs(current, {
          name,
          workspaceId,
          environmentId: current.id === output?.projectId ? output.environmentId : undefined,
        }),
      );
    }),

    delete: Effect.fn(function* ({ output, force }) {
      const projectId = output.projectId;
      if (projectId.length === 0) return;
      yield* ownership.beforeDelete(
        {
          kind: "project",
          environmentId: output.environmentId,
          name: output.name,
          id: projectId,
          projectId,
        },
        { force },
      );
      yield* deleteProjectById(projectId);
    }),
  });

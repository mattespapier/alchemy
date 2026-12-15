import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  Railway,
  type Project as RailwayProject,
  type Service as RailwayService,
  type Template as RailwayTemplate,
  type TemplateDeployV2Input,
} from "@distilled.cloud/railway";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import { Stack } from "alchemy/Stack";
import * as Cache from "effect/Cache";
import * as Data from "effect/Data";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { RailwayEnvironment } from "./Environment.ts";
import {
  deleteResendingOnGatewayError,
  deleteServiceInEnvironment,
  environmentServiceInstances,
  environmentVolumes,
  failNothingFound,
  isOutcomeUnknown,
  projectServices as fetchProjectServices,
  serviceInstancesIn,
  waitForPatches,
  waitUntilDeleted,
  placementPending,
  environmentIdOf,
  idOf,
  projectIdOf,
} from "./GraphQL.ts";
import { deleteVolumeInEnvironment } from "./internal/environmentVolume.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { serviceInstanceGone } from "./internal/serviceQueries.ts";
import { createRailwayName } from "./Metadata.ts";
import {
  listInOwnedProjects,
  createProject,
  environmentIdOf as projectEnvironmentId,
  ownedProjects,
  workspaceIdOf as projectWorkspaceId,
} from "./Project.ts";
import type { Providers } from "./Providers.ts";
import { retryDeleteOnShortRateLimit, withEnvironmentConfigLock } from "./transient.ts";

const templateFields = <E>(template: Query<RailwayTemplate, E>) => ({
  id: template.id,
  code: template.code,
  name: template.name,
  serializedConfig: template.serializedConfig,
});
const templateSummaryFields = <E>(template: Query<RailwayTemplate, E>) => ({
  id: template.id,
  code: template.code,
  name: template.name,
});
const projectFields = <E>(project: Query<RailwayProject, E>) => ({
  id: project.id,
  name: project.name,
  description: project.description,
  workspaceId: project.workspaceId,
  primaryEnvironmentId: project.primaryEnvironmentId,
  baseEnvironmentId: project.baseEnvironmentId,
  deletedAt: project.deletedAt,
});
const serviceFields = <E>(service: Query<RailwayService, E>) => ({
  id: service.id,
  name: service.name,
  deletedAt: service.deletedAt,
  templateId: service.templateId,
});
type CloudTemplate = UnwrapPlan<ReturnType<typeof templateFields>>;
type CloudProject = UnwrapPlan<ReturnType<typeof projectFields>>;
type CloudService = UnwrapPlan<ReturnType<typeof serviceFields>>;

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Project(...)` and `Project(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

/**
 * Project identity a template deploys into. Accepts a `Railway.Project`
 * or a `{ projectId }` stub.
 */
export type TemplateProject = {
  /** Project to deploy into. */
  readonly projectId: string;
  /** The project's primary environment, used when `environment` is unset. */
  readonly environmentId?: string;
  /** Workspace the project lives in. */
  readonly workspaceId?: string;
};

/**
 * Environment identity a template deploys into. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`,
 * or an `{ environmentId }` stub.
 */
export type TemplateEnvironment = { readonly environmentId: string };

export interface TemplateProps {
  /**
   * Marketplace template id (UUID) or template code (`postgres`,
   * `redis`). Changing it replaces the deployment.
   */
  templateId: string;
  /**
   * Project to deploy into. Accepts a `Railway.Project` or an Effect
   * that produces one. If omitted, Alchemy creates an owned Project
   * (serialized `createProject`) and deploys into it. Changing it
   * replaces the deployment.
   */
  project?: Ref<TemplateProject>;
  /**
   * Environment to deploy into. Accepts a `Railway.Project` (primary
   * environment), a `Railway.Environment`, or `{ environmentId }`.
   * Defaults to the project's primary environment. Changing it
   * replaces the deployment.
   */
  environment?: Ref<TemplateEnvironment>;
  /**
   * Serialized template config for `templateDeployV2`, as an object or a JSON
   * string. If omitted, the marketplace template's config is used. Variables
   * without a `value` take their `defaultValue`. Create-only: a later change
   * leaves the deployed services alone.
   *
   * @default the marketplace template's serialized config
   */
  serializedConfig?: Record<string, unknown> | string;
}

export type Template = Resource<
  "Railway.Template",
  TemplateProps,
  {
    /** Canonical marketplace template id (UUID). */
    templateId: string;
    /** Marketplace template code (`postgres`, …), when its metadata is accessible. */
    code: string | undefined;
    /** Marketplace template display name, when its metadata is accessible. */
    name: string | undefined;
    /** Project the template was deployed into. */
    projectId: string;
    /** Environment the template was deployed into. */
    environmentId: string;
    /** Workspace the project lives in. */
    workspaceId: string;
    /** Latest `templateDeployV2` workflow id, if Railway returned one. */
    workflowId: string | undefined;
    /** Service ids created from the template. */
    serviceIds: string[];
    /**
     * Service names keyed by service id at the last deploy or read, so destroy
     * can still release their ownership claims if a service was deleted out of band.
     */
    serviceNames?: Record<string, string>;
    /**
     * Volume ids mounted on the template's services at the last deploy or read.
     * Delete removes them even after their service is gone.
     */
    volumeIds: string[];
    /**
     * Volume names keyed by volume id at the last deploy or read, so destroy
     * can still release their ownership claims if a volume was deleted out of band.
     */
    volumeNames?: Record<string, string>;
    /**
     * True when Alchemy created the Project because `project` was
     * omitted. Delete then removes that Project.
     */
    ownsProject: boolean;
    /** Dashboard URL (`https://railway.com/project/{projectId}`). */
    url: string;
  },
  never,
  Providers
>;

const resolveTemplateProps = (
  props: TemplateProps | Effect.Effect<TemplateProps, never, Providers>,
): Effect.Effect<TemplateProps, never, Providers> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const project =
      resolved.project === undefined
        ? undefined
        : Effect.isEffect(resolved.project)
          ? yield* resolved.project as Effect.Effect<TemplateProject, never, Providers>
          : resolved.project;
    const environment =
      resolved.environment === undefined
        ? undefined
        : Effect.isEffect(resolved.environment)
          ? yield* resolved.environment as Effect.Effect<TemplateEnvironment, never, Providers>
          : resolved.environment;
    return { ...resolved, project, environment };
  });

const TemplateResource = Resource<Template>("Railway.Template");

/**
 * A Railway.Template deploys a marketplace template into a Project.
 * Alchemy looks up the template (`template` / `templates`), sends
 * `templateDeployV2` with its `serializedConfig`, and adopts the
 * project/services the workflow creates.
 *
 * Pass a Project to deploy into an existing one. Omit `project` and
 * Alchemy creates an owned Project first (the workspace project-create
 * cap is serialized).
 *
 * In a passed Project, Alchemy gives each of the template's services a
 * generated name, and a config variable that references a service by its
 * template name references the generated name instead. A deploy stopped
 * partway is found again by those names.
 *
 * @see https://docs.railway.com/templates/deploy
 *
 * ### Deploy a marketplace template
 * `templateId` is a marketplace UUID or code (`postgres`). Pass a
 * Project to deploy into it.
 *
 * Pass the code when you can: Alchemy reads the template by code in one
 * request. A workspace token can't read a published template by UUID,
 * so Alchemy finds that UUID in the marketplace listing instead,
 * paced to 80 pages a minute to stay under Railway's limit. For
 * Postgres that is about 75 pages, or under a minute, on the first
 * deploy. Alchemy keeps the code it finds, so later deploys read the
 * template by code. A UUID not in the first 100 pages fails with
 * `TemplateNotListed`.
 *
 * **Example:** Postgres into a Project
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const db = yield* Railway.Template("Postgres", {
 *   templateId: "postgres",
 *   project: site,
 * });
 * ```
 *
 * :::caution[Changing `templateId`, `project`, or `environment` replaces]
 * The previous template services (and the owned Project, if Alchemy
 * created it) are deleted. A new deploy runs.
 * :::
 *
 * ### Create the Project
 * Omit `project` to let Alchemy create one. The name is stamped so
 * nuke can reclaim it.
 *
 * **Example:** Generated Project
 * ```typescript
 * const db = yield* Railway.Template("Postgres", {
 *   templateId: "postgres",
 * });
 * ```
 *
 * ### Serialized config
 * Omit `serializedConfig` to use the marketplace default. Pass a
 * config (from `template.serializedConfig`, with service variable
 * `value`s filled in) to override.
 *
 * **Example:** Override config
 * ```typescript
 * // The template's serializedConfig with its variable values set.
 * import config from "./postgres-template.json";
 *
 * const site = yield* Railway.Project("Site");
 * const db = yield* Railway.Template("Postgres", {
 *   templateId: "postgres",
 *   project: site,
 *   serializedConfig: config,
 * });
 * ```
 *
 * ### Environment
 * Defaults to the Project's primary environment.
 *
 * **Example:** Extra environment
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const staging = yield* Railway.Environment("Staging", { project: site });
 * const db = yield* Railway.Template("StagingPostgres", {
 *   templateId: "postgres",
 *   project: site,
 *   environment: staging,
 * });
 * ```
 *
 * ### Module-scope declarations
 * Resource-valued props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope Template
 * ```typescript
 * // src/db.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Postgres = Railway.Template("Postgres", {
 *   templateId: "postgres",
 *   project: Site,
 * });
 * ```
 *
 * ### Destroying needs project Admin <!-- api-prose -->
 * Only a project Admin can delete a Railway service. A "Can edit" member can
 * deploy and update this Template, but destroy fails with
 * `Railway.DeleteNeedsAdmin` and the Template stays in state. Destroy again
 * with an Admin token.
 *
 * ### Railway Infrastructure as Code ownership <!-- api-prose -->
 * Alchemy claims each deployed service (`service.<name>`, `database.<name>`,
 * `serviceId.<id>`) and mounted volume (`volume.<name>`, `volumeId.<id>`)
 * under this stage's named partial, `alchemy-<stack>-<stage>-<hash>`, so
 * `railway config apply` leaves them alone. An address another partial claims
 * fails with `Railway.OwnershipConflict`. Claims show in
 * `railway config partials list`. Destroy checks ownership and releases each
 * claim. Releasing needs environment `ADMIN`: without it the claim stays, and
 * destroy logs the `railway config partials release` command an admin can run.
 *
 * @resource
 * @product Project
 */
export const Template: typeof TemplateResource = Object.assign(
  (id: string, props: TemplateProps | Effect.Effect<TemplateProps, never, Providers>) =>
    TemplateResource(id, resolveTemplateProps(props)),
  TemplateResource,
);

/** The marketplace has no template with that id or code, or none was given. */
export class TemplateNotFound extends Data.TaggedError("Railway.TemplateNotFound")<{
  templateId: string;
}> {
  override get message(): string {
    return this.templateId.length === 0
      ? "Railway.Template needs a templateId."
      : `Railway has no marketplace template "${this.templateId}".`;
  }
}

/** A published template's UUID was not in the marketplace pages Alchemy reads. */
export class TemplateNotListed extends Data.TaggedError("Railway.TemplateNotListed")<{
  templateId: string;
  pages: number;
}> {
  override get message(): string {
    return `Railway template ${this.templateId} can't be read by id and is not in the first ${this.pages} marketplace pages; pass the template's code (such as "postgres") as templateId.`;
  }
}

/** The project the template deploys into is missing or deleted. */
export class TemplateNotCreated extends Data.TaggedError("Railway.TemplateNotCreated")<{
  templateId: string;
  projectId: string;
}> {
  override get message(): string {
    return `Railway template ${this.templateId} did not deploy into project ${this.projectId || "(none)"}: the project or its services are missing.`;
  }
}

/** The template publishes no serialized config, so `serializedConfig` must be passed. */
export class TemplateConfigRequired extends Data.TaggedError("Railway.TemplateConfigRequired")<{
  templateId: string;
}> {
  override get message(): string {
    return `Railway template ${this.templateId} has no serialized config, so pass serializedConfig.`;
  }
}

/** Railway's deploy workflow for the template ended in an error. */
export class TemplateWorkflowFailed extends Data.TaggedError("Railway.TemplateWorkflowFailed")<{
  workflowId: string;
  error: string;
}> {
  override get message(): string {
    return `Railway template deploy workflow ${this.workflowId} failed: ${this.error}`;
  }
}

/** The template deploy did not finish in time. Deploy again to pick it up. */
export class TemplatePending extends Data.TaggedError("Railway.TemplatePending")<{
  projectId: string;
  state: string;
}> {
  override get message(): string {
    return `Railway template deploy into project ${this.projectId} is still pending (${this.state}); deploy again to continue.`;
  }
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const isJsonRecord = Schema.is(Schema.Record(Schema.String, Schema.Unknown));

const isGoneProject = (project: CloudProject | undefined) =>
  project === undefined || project.deletedAt != null;

const isGoneService = (service: CloudService | undefined) =>
  service === undefined || service.deletedAt != null;

const currentWorkspaceId = Effect.fn(function* () {
  const env = yield* RailwayEnvironment.current;
  return env.workspaceId;
});

const environmentIdFromProject = (project: CloudProject) => projectEnvironmentId(project);

const toAttrs = (input: {
  template: { id: string; code?: string; name?: string };
  project: {
    id: string;
    workspaceId?: string | null;
    workspace?: { readonly id?: string | null } | null;
  };
  environmentId: string;
  workspaceId: string;
  serviceIds: string[];
  serviceNames: Record<string, string>;
  volumeIds: string[];
  volumeNames: Record<string, string>;
  workflowId: string | undefined;
  ownsProject: boolean;
}): Template["Attributes"] => ({
  templateId: input.template.id,
  code: input.template.code,
  name: input.template.name,
  projectId: input.project.id,
  environmentId: input.environmentId,
  workspaceId: input.workspaceId || projectWorkspaceId(input.project) || "",
  workflowId: input.workflowId,
  serviceIds: input.serviceIds,
  serviceNames: input.serviceNames,
  volumeIds: [...input.volumeIds].sort(),
  volumeNames: input.volumeNames,
  ownsProject: input.ownsProject,
  url: `https://railway.com/project/${input.project.id}`,
});

const readProject = Query.fn((id: string) => projectFields(Railway.project({ id })));

const getProject = (projectId: string) =>
  readProject(projectId).pipe(
    Effect.map((project) => (isGoneProject(project) ? undefined : project)),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const readTemplateById = Query.fn((id: string) => templateFields(Railway.template({ id })));

const readTemplateByCode = Query.fn((code: string) => templateFields(Railway.template({ code })));

const readTemplateSummary = Query.fn((id: string) =>
  templateSummaryFields(Railway.template({ id })),
);

const getTemplateById = (id: string) =>
  readTemplateById(id).pipe(
    Effect.map((template): CloudTemplate | undefined => template),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const getTemplateByCode = (code: string) =>
  readTemplateByCode(code).pipe(
    Effect.map((template): CloudTemplate | undefined => template),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const PAGE_SIZE = 100;
const PAGE_CAP = 100;

// Railway refuses every marketplace page for the rest of a minute once a token reads about 100 to
// 130 in it, so the walk reads at most 80 a minute.
const paceMarketplace = (index: number) => {
  const page = (index + 1) / PAGE_SIZE;
  if (!Number.isInteger(page)) return Effect.void;
  return Effect.sleep("750 millis").pipe(
    Effect.andThen(
      page % 20 === 0
        ? Effect.logInfo(`Railway.Template: read ${page} marketplace pages`)
        : Effect.void,
    ),
  );
};

const findPublished = (needle: string) =>
  Query.items(
    Railway.templates({ first: PAGE_SIZE }).pipe(
      Query.map((template) => ({ id: template.id, code: template.code })),
    ),
  ).pipe(
    Stream.zipWithIndex,
    Stream.take(PAGE_CAP * PAGE_SIZE),
    Stream.takeUntil(([template]) => template.id === needle || template.code === needle),
    Stream.tap(([template, index]) =>
      template.id === needle || template.code === needle || index >= PAGE_CAP * PAGE_SIZE - 1
        ? Effect.void
        : paceMarketplace(index),
    ),
    Stream.runLast,
    Effect.flatMap((option) =>
      Effect.gen(function* () {
        if (option._tag === "None") return undefined;
        const [template, index] = option.value;
        if (template.id === needle || template.code === needle) {
          return yield* getTemplateByCode(template.code);
        }
        if (index === PAGE_CAP * PAGE_SIZE - 1) {
          return yield* new TemplateNotListed({ templateId: needle, pages: PAGE_CAP });
        }
        return undefined;
      }),
    ),
  );

const resolveMarketplaceTemplate = (templateId: string) =>
  Effect.gen(function* () {
    if (UUID.test(templateId)) {
      const primary = yield* getTemplateById(templateId).pipe(
        Effect.catchTag("RailwayForbidden", (failure) =>
          findPublished(templateId).pipe(
            Effect.flatMap((template) =>
              template === undefined ? Effect.fail(failure) : Effect.succeed(template),
            ),
          ),
        ),
      );
      return primary ?? (yield* getTemplateByCode(templateId));
    }
    return yield* getTemplateByCode(templateId);
  });

type KnownTemplate = { id: string } & Partial<CloudTemplate>;

// What read knows of the template without walking the listing: Railway refuses a published
// template's metadata by id, so read keeps only its id until reconcile stores its code.
const readKnownTemplate = (templateId: string) =>
  Effect.gen(function* () {
    if (UUID.test(templateId)) {
      return yield* getTemplateById(templateId).pipe(
        Effect.map((template): KnownTemplate | undefined => template),
        Effect.catchTag("RailwayForbidden", () =>
          Effect.succeed<KnownTemplate | undefined>({ id: templateId }),
        ),
      );
    }
    const template: KnownTemplate | undefined = yield* getTemplateByCode(templateId);
    return template;
  });

const readSourceForProject = Query.fn((projectId: string) =>
  Railway.templateSourceForProject({ projectId }).pipe(
    Query.map((source) => ({ id: source.id, code: source.code, name: source.name })),
  ),
);

const sourceForProject = (projectId: string) =>
  readSourceForProject(projectId).pipe(
    Effect.map((value) => value ?? undefined),
    Effect.catchTag("RailwayForbidden", () => Effect.undefined),
  );

const listProjectServices = (projectId: string) =>
  fetchProjectServices(projectId, serviceFields).pipe(
    Effect.map((services) => services.filter((node) => !isGoneService(node))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as CloudService[])),
  );

const readService = Query.fn((id: string) => serviceFields(Railway.service({ id })));

const hydrateService = (serviceId: string) =>
  readService(serviceId).pipe(
    Effect.map((service) => (isGoneService(service) ? undefined : service)),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const hydrateServices = (serviceIds: readonly string[]) =>
  Effect.forEach(serviceIds, hydrateService, { concurrency: 4 }).pipe(
    Effect.map((rows) => rows.filter((row): row is CloudService => row !== undefined)),
  );

const decodeJsonUnknown = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

const parseConfig = (config: unknown) =>
  Effect.sync(() =>
    typeof config === "string" ? Option.getOrElse(decodeJsonUnknown(config), () => config) : config,
  );

const normalizeVariables = (variables: unknown): unknown => {
  if (!isJsonRecord(variables)) return variables;
  const out: Record<string, unknown> = {};
  for (const [key, item] of Object.entries(variables)) {
    if (!isJsonRecord(item)) {
      out[key] = item;
      continue;
    }
    const value =
      typeof item.value === "string"
        ? item.value
        : typeof item.defaultValue === "string"
          ? item.defaultValue
          : "";
    out[key] = { ...item, value };
  }
  return out;
};

const normalizeConfig = (config: unknown): unknown => {
  if (!isJsonRecord(config) || !isJsonRecord(config.services)) return config;
  const services: Record<string, unknown> = {};
  for (const [id, service] of Object.entries(config.services)) {
    if (!isJsonRecord(service)) {
      services[id] = service;
      continue;
    }
    services[id] =
      service.variables === undefined
        ? service
        : { ...service, variables: normalizeVariables(service.variables) };
  }
  return { ...config, services };
};

const readWorkflowStatus = Query.fn((workflowId: string) => {
  const result = Railway.workflowStatus({ workflowId });
  return { status: result.status, error: result.error };
});

const waitForWorkflow = (workflowId: string, projectId: string) =>
  Effect.gen(function* () {
    const result = yield* readWorkflowStatus(workflowId);
    if (result.status === "Complete") return result;
    if (result.status === "Error") {
      return yield* new TemplateWorkflowFailed({
        workflowId,
        error: result.error ?? "template deploy failed",
      });
    }
    return yield* new TemplatePending({ projectId, state: result.status });
  }).pipe(
    Effect.retry({
      while: (e) => e._tag === "Railway.TemplatePending",
      times: 36,
      schedule: Schedule.spaced("5 seconds"),
    }),
    Effect.catchTag("RailwayForbidden", () => Effect.void),
  );

const environmentServices = (projectId: string, environmentId: string) =>
  environmentServiceInstances(environmentId, projectId, (instance) => ({
    serviceId: instance.serviceId,
    deletedAt: instance.deletedAt,
  })).pipe(
    Effect.map((rows) => rows.filter((row) => row.deletedAt == null).map((row) => row.serviceId)),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as string[])),
  );

const servicesIn = (projectId: string, environmentId: string, ids: readonly string[]) =>
  Effect.gen(function* () {
    const liveIds = yield* environmentServices(projectId, environmentId);
    const live = new Set(liveIds);
    return yield* hydrateServices(ids.filter((id) => live.has(id)));
  });

const readEnvironmentVolumeRows = (projectId: string, environmentId: string) =>
  projectId.length === 0 || environmentId.length === 0
    ? Effect.succeed([])
    : environmentVolumes(environmentId, projectId, (instance) => ({
        id: instance.id,
        volumeId: instance.volumeId,
        serviceId: instance.serviceId,
        name: instance.volume.name,
        deletedAt: instance.deletedAt,
        state: instance.state,
      })).pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed([])));

const isLiveVolumeRow = (row: {
  readonly deletedAt: string | null;
  readonly state: string | null;
}) => row.deletedAt == null && row.state !== "DELETED" && row.state !== "DELETING";

const isLiveTemplateVolume = (
  row: {
    readonly volumeId: string;
    readonly serviceId: string | null;
    readonly deletedAt: string | null;
    readonly state: string | null;
  },
  serviceIds: readonly string[],
  volumeIds: readonly string[],
) =>
  isLiveVolumeRow(row) &&
  (volumeIds.includes(row.volumeId) ||
    (row.serviceId != null && serviceIds.includes(row.serviceId)));

// Railway keeps a template database's volume, detached, when its service is
// deleted, so stored volume ids are kept as well.
const templateVolumes = Effect.fn(function* (input: {
  projectId: string;
  environmentId: string;
  serviceIds: readonly string[];
  volumeIds: readonly string[];
}) {
  if (
    input.projectId.length === 0 ||
    input.environmentId.length === 0 ||
    (input.serviceIds.length === 0 && input.volumeIds.length === 0)
  ) {
    return [];
  }
  const rows = yield* readEnvironmentVolumeRows(input.projectId, input.environmentId);
  return rows.filter((row) => isLiveTemplateVolume(row, input.serviceIds, input.volumeIds));
});

// When Railway stamps the new services with the template, only stamped ones
// count. In a passed project, only the ones with this Template's names count.
const waitForServices = (
  input: {
    projectId: string;
    environmentId: string;
    templateId: string;
    before: ReadonlySet<string>;
    names: ReadonlySet<string>;
    expectedCount: number;
  },
  times = 24,
) =>
  environmentServices(input.projectId, input.environmentId).pipe(
    Effect.flatMap((ids) => hydrateServices(ids.filter((id) => !input.before.has(id)))),
    Effect.flatMap((gained) => {
      const stamped = gained.filter((service) => service.templateId === input.templateId);
      const made =
        input.names.size > 0
          ? gained.filter((service) => input.names.has(service.name))
          : stamped.length > 0
            ? stamped
            : gained;
      if (made.length < Math.max(input.names.size, input.expectedCount, 1)) {
        return Effect.fail(new TemplatePending({ projectId: input.projectId, state: "services" }));
      }
      return Effect.succeed(made);
    }),
    Effect.retry({
      while: (e) => e._tag === "Railway.TemplatePending",
      times,
      schedule: Schedule.spaced("5 seconds"),
    }),
  );

// In a passed project each service is named `createRailwayName(<id>-<key>)` by its config key, so
// the services an interrupted deploy made are found by name.
const generatedServiceNames = Effect.fn(function* (id: string, config: unknown) {
  const names = new Map<string, string>();
  if (!isJsonRecord(config) || !isJsonRecord(config.services)) return names;
  for (const key of Object.keys(config.services)) {
    const serviceName = yield* createRailwayName(`${id}-${key}`);
    names.set(key, serviceName);
  }
  return names;
});

const SERVICE_REFERENCE = /\$\{\{(\s*)([^{}.]+?)(\s*)\./g;

// A reference to a renamed service's template name renders empty, so each
// variable's references follow the new names.
const withServiceNames = (config: unknown, names: ReadonlyMap<string, string>): unknown => {
  if (!isJsonRecord(config) || !isJsonRecord(config.services)) return config;
  const renamed = new Map<string, string>();
  for (const [key, service] of Object.entries(config.services)) {
    const name = names.get(key);
    if (isJsonRecord(service) && typeof service.name === "string" && name !== undefined) {
      renamed.set(service.name, name);
    }
  }
  const followNames = (value: string) =>
    value.replace(SERVICE_REFERENCE, (reference, before: string, name: string, after: string) => {
      const next = renamed.get(name);
      return next === undefined ? reference : `\${{${before}${next}${after}.`;
    });
  const services: Record<string, unknown> = {};
  for (const [key, service] of Object.entries(config.services)) {
    const name = names.get(key);
    if (!isJsonRecord(service) || name === undefined) {
      services[key] = service;
      continue;
    }
    const variables = isJsonRecord(service.variables)
      ? Object.fromEntries(
          Object.entries(service.variables).map(([variable, item]) => [
            variable,
            isJsonRecord(item) && typeof item.value === "string"
              ? { ...item, value: followNames(item.value) }
              : item,
          ]),
        )
      : service.variables;
    services[key] = { ...service, name, ...(variables === undefined ? {} : { variables }) };
  }
  return { ...config, services };
};

const servicesNamed = (projectId: string, environmentId: string, names: ReadonlySet<string>) =>
  environmentServiceInstances(environmentId, projectId, (instance) => ({
    serviceId: instance.serviceId,
    name: instance.serviceName,
    deletedAt: instance.deletedAt,
  })).pipe(
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([])),
    Effect.flatMap((rows) =>
      hydrateServices(
        rows
          .filter((row) => row.deletedAt == null && names.has(row.name))
          .map((row) => row.serviceId),
      ),
    ),
  );

// Railway lists a template's services 2 to 5 s after it accepts the deploy,
// so a deploy stopped in between leaves services that appear only later.
const awaitServicesNamed = (projectId: string, environmentId: string, names: ReadonlySet<string>) =>
  servicesNamed(projectId, environmentId, names).pipe(
    Effect.repeat({
      schedule: Schedule.spaced("3 seconds"),
      until: (found) => found.length >= names.size,
      times: 10,
    }),
  );

const templateDeploy = Query.fn((input: TemplateDeployV2Input) => {
  const deployed = Railway.templateDeployV2({ input });
  return { projectId: deployed.projectId, workflowId: deployed.workflowId };
});

const projectDelete = retryDeleteOnShortRateLimit(
  Query.fn((id: string) => Railway.projectDelete({ id })),
);

export const TemplateProvider = () =>
  Provider.effect(
    Template,
    Effect.gen(function* () {
      // A create reads before it reconciles, and a published template passed by id is found only by
      // walking the marketplace, so both share one walk.
      const templateCache = yield* Cache.makeWith(resolveMarketplaceTemplate, {
        capacity: 64,
        requireServicesAt: "lookup",
        timeToLive: (exit) =>
          Exit.isSuccess(exit) && exit.value !== undefined ? Duration.infinity : Duration.zero,
      });
      const resolveTemplate = (ref: string) => Cache.get(templateCache, ref);
      return {
        stables: ["templateId", "code", "projectId", "workspaceId"],
        nuke: { dependsOn: ["Railway.Project", "Railway.Environment", "Railway.Group"] },

        diff: Effect.fn(function* ({ news, olds, output }) {
          if (news === undefined || output === undefined) return undefined;
          const project = "project" in news ? news.project : undefined;
          const environment = "environment" in news ? news.environment : undefined;
          const nextProject = projectIdOf(project);
          const projectChanged = nextProject !== undefined && nextProject !== output.projectId;
          const projectRemoved = project === undefined && !output.ownsProject;
          if (placementPending(news) || projectChanged || projectRemoved) {
            return { action: "replace" as const };
          }
          const nextEnv = environmentIdOf(environment) ?? environmentIdOf(project);
          if (
            (nextEnv !== undefined && nextEnv !== output.environmentId) ||
            (environment === undefined && olds?.environment !== undefined && nextEnv === undefined)
          ) {
            return { action: "replace" as const };
          }
          const templateId = "templateId" in news ? news.templateId : undefined;
          if (
            templateId === undefined ||
            Effect.isEffect(templateId) ||
            !isResolved(templateId) ||
            (templateId !== output.templateId && templateId !== output.code)
          ) {
            return { action: "replace" as const };
          }
          return undefined;
        }),

        read: Effect.fn(function* ({ id, fqn, olds, output }) {
          const templateRef = output?.code ?? output?.templateId ?? olds?.templateId;
          if (templateRef === undefined || templateRef.length === 0) {
            return undefined;
          }
          const ownsProject = output?.ownsProject ?? olds?.project === undefined;
          // With no stored output, an owned project holds only this Template's services;
          // in a passed project, their generated names mark them.
          let project: CloudProject | undefined;
          if (output !== undefined) {
            project = yield* getProject(output.projectId);
          } else if (olds !== undefined && ownsProject) {
            const name = yield* createRailwayName(id);
            const earlier = (yield* ownedProjects()).find((owned) => owned.name === name);
            project = earlier === undefined ? undefined : yield* getProject(earlier.projectId);
          } else if (olds !== undefined) {
            const passedId = projectIdOf(olds.project);
            project = passedId === undefined ? undefined : yield* getProject(passedId);
          }
          if (project === undefined) return undefined;
          const environmentId =
            output?.environmentId ??
            environmentIdOf(olds?.environment) ??
            environmentIdOf(olds?.project) ??
            environmentIdFromProject(project);
          const needsResolvedTemplate =
            !UUID.test(templateRef) ||
            (output === undefined && !ownsProject && olds?.serializedConfig == null);
          const marketplace: KnownTemplate | undefined = needsResolvedTemplate
            ? yield* resolveTemplate(templateRef)
            : yield* readKnownTemplate(templateRef);
          let services: CloudService[] = [];
          if (output !== undefined) {
            services = yield* servicesIn(project.id, environmentId, output.serviceIds);
          } else if (ownsProject) {
            const listed = yield* environmentServices(project.id, environmentId);
            services = yield* hydrateServices(listed);
          } else {
            const config = yield* parseConfig(
              olds?.serializedConfig ?? marketplace?.serializedConfig,
            );
            const names = yield* generatedServiceNames(id, config);
            const expectedNames = new Set(names.values());
            if (expectedNames.size > 0) {
              const stack = yield* Effect.serviceOption(Stack);
              // Only poll from zero when tearing down an interrupted create (the resource is absent from
              // the current stack's declarations); a greenfield read does a single point-in-time check
              // and polls only when a multi-service template is partway through materializing.
              const recoveringDelete = Option.isSome(stack) && !(fqn in stack.value.resources);
              if (recoveringDelete) {
                services = yield* awaitServicesNamed(project.id, environmentId, expectedNames);
              } else {
                const found = yield* servicesNamed(project.id, environmentId, expectedNames);
                services =
                  found.length > 0 && found.length < expectedNames.size
                    ? yield* awaitServicesNamed(project.id, environmentId, expectedNames)
                    : found;
              }
            }
          }
          const serviceIds = services.map((service) => service.id);
          const volumes = yield* templateVolumes({
            projectId: project.id,
            environmentId,
            serviceIds,
            volumeIds: output?.volumeIds ?? [],
          });
          if (services.length === 0 && volumes.length === 0 && !ownsProject) return undefined;
          return toAttrs({
            template: marketplace ?? { id: output?.templateId ?? templateRef },
            project,
            environmentId,
            workspaceId: output?.workspaceId ?? projectWorkspaceId(project),
            serviceIds,
            serviceNames: Object.fromEntries(services.map((service) => [service.id, service.name])),
            volumeIds: volumes.map((volume) => volume.volumeId),
            volumeNames: Object.fromEntries(
              volumes.map((volume) => [volume.volumeId, volume.name]),
            ),
            workflowId: output?.workflowId,
            ownsProject,
          });
        }),

        list: () => {
          const summaries = new Map<string, { id: string; code?: string; name?: string }>();
          const summaryFor = (templateId: string) =>
            Effect.gen(function* () {
              const cached = summaries.get(templateId);
              if (cached !== undefined) return cached;
              const summary = yield* readTemplateSummary(templateId).pipe(
                Effect.catchTag(["RailwayForbidden", "RailwayNotFound"], () =>
                  Effect.succeed({ id: templateId }),
                ),
              );
              const resolved = summary ?? { id: templateId };
              summaries.set(templateId, resolved);
              return resolved;
            });
          return listInOwnedProjects(
            "service",
            ({ project, environmentIds: scanned, owns }) =>
              Effect.gen(function* () {
                const projectServices = yield* listProjectServices(project.projectId);
                const templateServices = projectServices.filter(
                  (service) => service.templateId != null,
                );
                if (templateServices.length === 0) {
                  return [] as Template["Attributes"][];
                }
                // A Template is often deployed outside the project's primary environment, so read
                // every environment.
                const environmentIds = [...scanned].sort(
                  (a, b) =>
                    Number(b === project.environmentId) - Number(a === project.environmentId),
                );
                const instancesByEnvironment = yield* serviceInstancesIn(
                  project.projectId,
                  environmentIds,
                  (instance) => ({
                    serviceId: instance.serviceId,
                    deletedAt: instance.deletedAt,
                  }),
                );
                const ownedInEnvironments = environmentIds
                  .map((environmentId, index) => {
                    const liveIds = new Set(
                      (instancesByEnvironment[index] ?? [])
                        .filter((instance) => instance.deletedAt == null)
                        .map((instance) => instance.serviceId),
                    );
                    return {
                      environmentId,
                      services: templateServices.filter(
                        (service) =>
                          liveIds.has(service.id) && owns("service", service, environmentId),
                      ),
                    };
                  })
                  .filter((entry) => entry.services.length > 0);
                if (ownedInEnvironments.length === 0) {
                  return [] as Template["Attributes"][];
                }
                const source = yield* sourceForProject(project.projectId);
                const groupedByEnvironment = ownedInEnvironments
                  .map(({ environmentId, services }) => {
                    const deployments = new Map<string, CloudService[]>();
                    for (const service of services) {
                      const templateId = service.templateId;
                      if (templateId == null) continue;
                      const group = deployments.get(templateId) ?? [];
                      group.push(service);
                      deployments.set(templateId, group);
                    }
                    return { environmentId, deployments };
                  })
                  .filter((entry) => entry.deployments.size > 0);
                if (groupedByEnvironment.length === 0) {
                  return [] as Template["Attributes"][];
                }
                const perEnvironment = yield* Effect.forEach(
                  groupedByEnvironment,
                  ({ environmentId, deployments }) =>
                    Effect.forEach(deployments, ([templateId, members]) =>
                      Effect.gen(function* () {
                        const template =
                          source?.id === templateId ? source : yield* summaryFor(templateId);
                        return toAttrs({
                          template: template ?? { id: templateId },
                          project: { id: project.projectId, workspaceId: project.workspaceId },
                          environmentId,
                          workspaceId: project.workspaceId,
                          serviceIds: members.map((service) => service.id),
                          serviceNames: Object.fromEntries(
                            members.map((service) => [service.id, service.name]),
                          ),
                          volumeIds: [],
                          volumeNames: {},
                          workflowId: undefined,
                          ownsProject: false,
                        });
                      }),
                    ),
                );
                return perEnvironment.flat();
              }),
            (row) => `${row.projectId}:${row.environmentId}:${row.templateId}`,
          );
        },

        reconcile: Effect.fn(function* ({ id, fqn, news, olds, output }) {
          const props = news ?? ({} as TemplateProps);
          const templateRef =
            (props.templateId === output?.templateId ? output?.code : undefined) ??
            props.templateId ??
            output?.code ??
            output?.templateId;
          if (templateRef === undefined || templateRef.length === 0) {
            return yield* new TemplateNotFound({ templateId: "" });
          }
          const marketplace = yield* resolveTemplate(templateRef);
          if (marketplace === undefined) {
            return yield* new TemplateNotFound({ templateId: templateRef });
          }

          const providedProject = props.project !== undefined;
          const ownsProject = !providedProject;
          const providedProjectId = projectIdOf(props.project);
          let workspaceId = idOf(props.project, "workspaceId") ?? output?.workspaceId;

          let current: CloudProject | undefined;
          if (providedProject) {
            current =
              providedProjectId === undefined ? undefined : yield* getProject(providedProjectId);
          } else {
            workspaceId ??= yield* currentWorkspaceId();
            current =
              output?.ownsProject === true && output.projectId.length > 0
                ? yield* getProject(output.projectId)
                : undefined;
            if (current === undefined) {
              const name = yield* createRailwayName(id);
              const earlier = (yield* ownedProjects()).find((project) => project.name === name);
              current = earlier !== undefined ? yield* getProject(earlier.projectId) : undefined;
              if (current === undefined) {
                if ((props.serializedConfig ?? marketplace.serializedConfig) == null) {
                  return yield* new TemplateConfigRequired({ templateId: marketplace.id });
                }
                current = yield* createProject({ name, workspaceId });
              }
            }
          }

          if (current === undefined || isGoneProject(current)) {
            return yield* new TemplateNotCreated({
              templateId: marketplace.id,
              projectId: providedProjectId ?? output?.projectId ?? "",
            });
          }

          const projectId = current.id;
          const environmentId =
            environmentIdOf(props.environment) ??
            environmentIdOf(props.project) ??
            environmentIdFromProject(current);
          const resolvedWorkspaceId = projectWorkspaceId(current, workspaceId);
          workspaceId =
            resolvedWorkspaceId.length > 0 ? resolvedWorkspaceId : yield* currentWorkspaceId();

          const stored =
            output !== undefined &&
            output.projectId === projectId &&
            output.environmentId === environmentId
              ? output.serviceIds
              : undefined;
          const rawConfig = props.serializedConfig ?? marketplace.serializedConfig;
          const parsedConfig = yield* parseConfig(rawConfig);
          const config = normalizeConfig(parsedConfig);
          const expectedCount =
            isJsonRecord(config) && isJsonRecord(config.services)
              ? Object.keys(config.services).length
              : 0;
          const names = ownsProject
            ? new Map<string, string>()
            : yield* generatedServiceNames(id, config);
          const nameSet = new Set(names.values());
          let services: CloudService[];
          if (stored !== undefined || ownsProject) {
            services = yield* environmentServices(projectId, environmentId).pipe(
              Effect.flatMap((existing) =>
                hydrateServices(
                  stored !== undefined
                    ? stored.filter((serviceId) => existing.includes(serviceId))
                    : existing,
                ),
              ),
            );
          } else {
            const found = yield* servicesNamed(projectId, environmentId, nameSet);
            services =
              found.length > 0 && found.length < nameSet.size
                ? yield* awaitServicesNamed(projectId, environmentId, nameSet)
                : found;
          }
          let workflowId = stored !== undefined ? output?.workflowId : undefined;

          if (services.length === 0) {
            if (rawConfig == null) {
              return yield* new TemplateConfigRequired({ templateId: marketplace.id });
            }
            const serializedConfig = ownsProject ? config : withServiceNames(config, names);
            // Hold the environment's write lock until Railway's workflow ends: a claim another
            // resource applies mid-deploy is accepted against the config from before the
            // template landed, and drops the new services from the environment.
            services = [
              ...(yield* withEnvironmentConfigLock(
                environmentId,
                Effect.gen(function* () {
                  yield* waitForPatches(environmentId);
                  const existingServices = yield* environmentServices(projectId, environmentId);
                  const before = new Set(existingServices);
                  return yield* templateDeploy({
                    templateId: marketplace.id,
                    serializedConfig,
                    projectId,
                    environmentId,
                    workspaceId,
                  }).pipe(
                    Effect.tap((deployed) =>
                      Effect.gen(function* () {
                        workflowId = deployed.workflowId ?? workflowId;
                        if (workflowId !== undefined && workflowId.length > 0) {
                          yield* waitForWorkflow(workflowId, projectId);
                        }
                      }),
                    ),
                    Effect.flatMap(() =>
                      waitForServices({
                        projectId,
                        environmentId,
                        templateId: marketplace.id,
                        before,
                        names: nameSet,
                        expectedCount,
                      }),
                    ),
                    // A dropped 5xx or unanswered deploy may still materialize services 2–5 s later;
                    // re-observe with a bounded window before failing with CreateOutcomeUnknown so
                    // a retry never triggers a second template deployment.
                    Effect.catchIf(isOutcomeUnknown, (error) =>
                      waitForServices(
                        {
                          projectId,
                          environmentId,
                          templateId: marketplace.id,
                          before,
                          names: nameSet,
                          expectedCount,
                        },
                        6,
                      ).pipe(
                        Effect.catchTag("Railway.TemplatePending", () =>
                          failNothingFound(
                            error,
                            "Railway.Template",
                            marketplace.code ?? marketplace.id,
                          ),
                        ),
                      ),
                    ),
                  );
                }),
              )),
            ];
          }
          const serviceIds = services.map((service) => service.id);
          const volumes = yield* templateVolumes({
            projectId,
            environmentId,
            serviceIds,
            volumeIds: stored !== undefined ? (output?.volumeIds ?? []) : [],
          });
          yield* ownership.claimTargets(
            environmentId,
            [
              ...services.map((service) => ({
                kind: "service" as const,
                environmentId,
                name: service.name,
                id: service.id,
              })),
              ...volumes.map((volume) => ({
                kind: "volume" as const,
                environmentId,
                name: volume.name,
                id: volume.volumeId,
              })),
            ],
            { output, olds },
            fqn,
          );

          return toAttrs({
            template: marketplace,
            project: current,
            environmentId,
            workspaceId,
            serviceIds,
            serviceNames: Object.fromEntries(services.map((service) => [service.id, service.name])),
            volumeIds: volumes.map((volume) => volume.volumeId),
            volumeNames: Object.fromEntries(
              volumes.map((volume) => [volume.volumeId, volume.name]),
            ),
            workflowId,
            ownsProject,
          });
        }),

        delete: Effect.fn(function* ({ output, force }) {
          if (output.ownsProject) {
            const projectId = output.projectId;
            if (projectId.length === 0) return;
            yield* ownership.beforeDelete(
              {
                kind: "project",
                environmentId: output.environmentId,
                name: "",
                id: projectId,
                projectId,
              },
              { force },
            );
            const gone = getProject(projectId).pipe(Effect.map((project) => project === undefined));
            yield* deleteResendingOnGatewayError(
              projectDelete(projectId).pipe(Effect.catchTag("RailwayNotFound", () => Effect.void)),
              gone,
            );
            yield* waitUntilDeleted("Project", projectId, gone);
            return;
          }
          const serviceIds = output.serviceIds ?? [];
          const storedVolumeIds = output.volumeIds ?? [];
          const volumeRows = yield* readEnvironmentVolumeRows(
            output.projectId,
            output.environmentId,
          );
          const volumes = volumeRows.filter((row) =>
            isLiveTemplateVolume(row, serviceIds, storedVolumeIds),
          );
          const volumeNamesById = new Map(volumeRows.map((row) => [row.volumeId, row.name]));
          const services = yield* Effect.forEach(
            serviceIds.filter((serviceId) => serviceId.length > 0),
            (serviceId) =>
              readService(serviceId).pipe(
                Effect.catchTag("RailwayNotFound", () => Effect.undefined),
                Effect.map((service) => {
                  const live = service !== undefined && !isGoneService(service);
                  return {
                    serviceId,
                    observedName: service?.name,
                    owned: live
                      ? ({
                          kind: "service",
                          environmentId: output.environmentId,
                          name: service.name,
                          id: serviceId,
                        } as const)
                      : undefined,
                  };
                }),
              ),
            { concurrency: 4 },
          );
          const ownedVolumes = volumes.map((volume) => ({
            volume,
            owned: {
              kind: "volume",
              environmentId: output.environmentId,
              name: volume.name,
              id: volume.volumeId,
            } as const,
          }));
          const deleteTargets = [
            ...services.flatMap(({ owned }) => (owned !== undefined ? [owned] : [])),
            ...ownedVolumes.map(({ owned }) => owned),
          ];
          if (deleteTargets.length > 0) {
            yield* Effect.forEach(
              deleteTargets,
              (target) =>
                ownership.beforeDelete(target, {
                  force,
                  isGone:
                    target.kind === "service"
                      ? serviceInstanceGone(output.environmentId, target.id ?? "")
                      : readEnvironmentVolumeRows(output.projectId, output.environmentId).pipe(
                          Effect.map(
                            (rows) =>
                              !rows.some(
                                (row) => row.volumeId === target.id && isLiveVolumeRow(row),
                              ),
                          ),
                        ),
                }),
              { concurrency: "unbounded", discard: true },
            );
          }
          const releasedTargets: Array<ownership.OwnedTarget> = [];
          let released = false;
          const releaseTargets = Effect.suspend(() => {
            if (released || releasedTargets.length === 0) return Effect.void;
            released = true;
            return ownership.afterDelete(releasedTargets[0]!, {
              alongside: releasedTargets.slice(1),
              force,
            });
          });
          yield* Effect.gen(function* () {
            for (const { serviceId, observedName, owned } of services) {
              if (owned !== undefined) {
                yield* deleteServiceInEnvironment({
                  serviceId,
                  environmentId: output.environmentId,
                  projectId: output.projectId,
                  resourceType: "Template",
                  resourceName: observedName ?? output.serviceNames?.[serviceId] ?? serviceId,
                });
              }
              releasedTargets.push(
                ...ownership.templateReleaseTargets({
                  kind: "service",
                  environmentId: output.environmentId,
                  id: serviceId,
                  observedName,
                  recordedName: output.serviceNames?.[serviceId],
                }),
              );
            }
            const deletedVolumeIds = new Set<string>();
            for (const { volume } of ownedVolumes) {
              yield* deleteVolumeInEnvironment({
                volumeId: volume.volumeId,
                volumeInstanceId: volume.id,
                environmentId: output.environmentId,
                projectId: output.projectId,
                label: `volume ${volume.name}`,
              });
              releasedTargets.push(
                ...ownership.templateReleaseTargets({
                  kind: "volume",
                  environmentId: output.environmentId,
                  id: volume.volumeId,
                  observedName: volume.name,
                  recordedName: output.volumeNames?.[volume.volumeId],
                }),
              );
              deletedVolumeIds.add(volume.volumeId);
            }
            for (const volumeId of storedVolumeIds) {
              if (volumeId.length === 0 || deletedVolumeIds.has(volumeId)) continue;
              releasedTargets.push(
                ...ownership.templateReleaseTargets({
                  kind: "volume",
                  environmentId: output.environmentId,
                  id: volumeId,
                  observedName: volumeNamesById.get(volumeId),
                  recordedName: output.volumeNames?.[volumeId],
                }),
              );
            }
            yield* releaseTargets;
          }).pipe(
            Effect.ensuring(
              releaseTargets.pipe(
                Effect.catch((error) =>
                  Effect.logWarning(
                    "Railway: could not release partial ownership for deleted template resources",
                    error,
                  ),
                ),
              ),
            ),
          );
        }),
      };
    }),
  );

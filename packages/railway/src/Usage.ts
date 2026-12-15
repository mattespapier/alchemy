import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  Railway,
  type AggregatedUsage,
  type EstimatedUsage,
  type MetricMeasurement,
  type MetricTag,
  type UsageLimit as RailwayUsageLimit,
  type UsageLimitSetInput,
} from "@distilled.cloud/railway";
import { OwnedBySomeoneElse, Unowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Output from "alchemy/Output";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import { RailwayEnvironment, resolveWorkspace } from "./Environment.ts";
import { waitUntilDeleted } from "./GraphQL.ts";
import { resolveAdopt } from "./internal/ownershipClaims.ts";
import type { Providers } from "./Providers.ts";

const usageFields = <E>(row: Query<AggregatedUsage, E>) => ({
  measurement: row.measurement,
  value: row.value,
  tags: {
    deploymentId: row.tags.deploymentId,
    deploymentInstanceId: row.tags.deploymentInstanceId,
    environmentId: row.tags.environmentId,
    projectId: row.tags.projectId,
    region: row.tags.region,
    serviceId: row.tags.serviceId,
    volumeId: row.tags.volumeId,
    volumeInstanceId: row.tags.volumeInstanceId,
  },
});
type UsageResultItem = UnwrapPlan<ReturnType<typeof usageFields>>;

const estimatedUsageFields = <E>(row: Query<EstimatedUsage, E>) => ({
  measurement: row.measurement,
  estimatedValue: row.estimatedValue,
  projectId: row.projectId,
});
type EstimatedUsageResultItem = UnwrapPlan<ReturnType<typeof estimatedUsageFields>>;

const limitFields = <E>(limit: Query<RailwayUsageLimit, E>) => ({
  id: limit.id,
  customerId: limit.customerId,
  softLimit: limit.softLimit,
  hardLimit: limit.hardLimit,
});
type CloudLimit = UnwrapPlan<ReturnType<typeof limitFields>>;

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Project(...)` and `Project(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

export type { EstimatedUsageResultItem, MetricMeasurement, MetricTag, UsageResultItem };

/**
 * Workspace identity a usage limit applies to. Accepts a
 * `Railway.Project` (`workspaceId`), `{ workspaceId }`, or `{ id }`.
 */
export type UsageLimitWorkspace = {
  /** Workspace id, as a `Railway.Project` carries it. */
  readonly workspaceId?: string;
  /** Workspace id, as `Railway.currentWorkspace()` returns it. */
  readonly id?: string;
};

/**
 * Project whose workspace a usage limit applies to. Accepts a
 * `Railway.Project` or a `{ workspaceId, projectId? }` stub.
 */
export type UsageLimitProject = {
  /** Workspace the project lives in; the limit is set on it. */
  readonly workspaceId: string;
  /** Project id, recorded on the limit's attributes. */
  readonly projectId?: string;
};

/**
 * Dollar cap passed to `usageLimitSet`.
 */
export type UsageLimitAmount = {
  /** Spend in dollars at which Railway sends usage alerts. Services keep running. */
  readonly softLimitDollars: number;
  /**
   * Spend in dollars at which Railway stops the workspace's services. Omit for no hard
   * limit; removing it clears a hard limit already set.
   */
  readonly hardLimitDollars?: number;
};

export interface UsageQuery {
  /**
   * Project to query. Accepts a project id, a `Railway.Project`, or a
   * `{ projectId }` stub. Omit for workspace-wide usage.
   */
  project?: string | { readonly projectId: string };
  /**
   * Workspace to query. Accepts a workspace id, `{ workspaceId }` /
   * `{ id }`, or a `Railway.Project`. Defaults to the current token
   * workspace.
   */
  workspace?: string | UsageLimitWorkspace;
  /**
   * Measurements to aggregate (`CPU_USAGE`, `MEMORY_USAGE_GB`, …).
   */
  measurements: ReadonlyArray<MetricMeasurement>;
  /**
   * Inclusive start of the window (RFC3339). Omit for the current
   * billing period of the project owner.
   */
  startDate?: string;
  /**
   * Inclusive end of the window (RFC3339). Omit for now.
   */
  endDate?: string;
  /**
   * Tags to group by (`PROJECT_ID`, `SERVICE_ID`, …). Default is the
   * whole project / workspace.
   */
  groupBy?: ReadonlyArray<MetricTag>;
  /**
   * Include deleted projects in the aggregation.
   *
   * @default false
   */
  includeDeleted?: boolean;
}

export interface EstimatedUsageQuery {
  /**
   * Project to estimate. Accepts a project id, a `Railway.Project`, or a
   * `{ projectId }` stub. Omit for workspace-wide estimates.
   */
  project?: string | { readonly projectId: string };
  /**
   * Workspace to estimate. Defaults to the current token workspace.
   */
  workspace?: string | UsageLimitWorkspace;
  /**
   * Measurements to estimate (`CPU_USAGE`, `MEMORY_USAGE_GB`, …).
   */
  measurements: ReadonlyArray<MetricMeasurement>;
  /**
   * Include deleted projects in the estimate.
   *
   * @default false
   */
  includeDeleted?: boolean;
}

export interface UsageLimitProps {
  /**
   * Workspace whose customer this limit applies to. Accepts a
   * `Railway.Project`, `{ workspaceId }`, or `{ id }`. Defaults to the
   * current token's workspace. Changing it to a different workspace
   * replaces the limit.
   *
   * @default the token's workspace
   */
  workspace?: Ref<UsageLimitWorkspace>;
  /**
   * Project whose workspace this limit applies to. Alternative to
   * `workspace`. Changing it to a project in a different workspace
   * replaces the limit.
   */
  project?: Ref<UsageLimitProject>;
  /**
   * Dollar cap. A number is `softLimitDollars`. Pass
   * `{ softLimitDollars, hardLimitDollars }` for both. Updates in place
   * via `usageLimitSet`.
   */
  limit: number | UsageLimitAmount;
}

export type UsageLimit = Resource<
  "Railway.UsageLimit",
  UsageLimitProps,
  {
    /** Railway usage-limit id. */
    usageLimitId: string;
    /** Stripe / Railway customer id the cap is set on. */
    customerId: string;
    /** Workspace the customer belongs to. */
    workspaceId: string;
    /** Project used to resolve the workspace, if one was passed. */
    projectId: string | undefined;
    /** Soft dollar cap (`usageLimitSet.softLimitDollars`). */
    softLimitDollars: number;
    /** Hard dollar cap, if set. */
    hardLimitDollars: number | undefined;
  },
  never,
  Providers
>;

const projectIdOf = (value: unknown): string | undefined => {
  if (typeof value === "string" && value.length > 0) return value;
  if (value == null || (typeof value !== "object" && !Output.isExpr(value))) return undefined;
  const rec = value as { projectId?: unknown };
  return typeof rec.projectId === "string" && rec.projectId.length > 0 ? rec.projectId : undefined;
};

const workspaceIdOf = (value: unknown): string | undefined => {
  if (typeof value === "string" && value.length > 0) return value;
  if (value == null || (typeof value !== "object" && !Output.isExpr(value))) return undefined;
  const rec = value as { workspaceId?: unknown; id?: unknown };
  if (typeof rec.workspaceId === "string" && rec.workspaceId.length > 0) {
    return rec.workspaceId;
  }
  if (typeof rec.id === "string" && rec.id.length > 0) {
    return rec.id;
  }
  return undefined;
};

const parseLimit = (limit: number | UsageLimitAmount): UsageLimitAmount => {
  if (typeof limit === "number") {
    return { softLimitDollars: limit };
  }
  return {
    softLimitDollars: limit.softLimitDollars,
    ...(limit.hardLimitDollars !== undefined ? { hardLimitDollars: limit.hardLimitDollars } : {}),
  };
};

const readUsage = Query.fn(
  (args: {
    measurements: ReadonlyArray<MetricMeasurement>;
    workspaceId: string;
    projectId?: string;
    startDate?: string;
    endDate?: string;
    groupBy?: ReadonlyArray<MetricTag>;
    includeDeleted?: boolean;
  }) => Railway.usage(args).pipe(Query.map(usageFields)),
);

const readEstimatedUsage = Query.fn(
  (args: {
    measurements: ReadonlyArray<MetricMeasurement>;
    workspaceId: string;
    projectId?: string;
    includeDeleted?: boolean;
  }) => Railway.estimatedUsage(args).pipe(Query.map(estimatedUsageFields)),
);

/**
 * Billing usage for a project, workspace, or the current user.
 *
 * Pass `measurements`. Omit `startDate` / `endDate` for the current
 * billing period. Omit `project` for the current workspace.
 *
 * **Example:** Current workspace CPU
 * ```typescript
 * const rows = yield* Railway.usage({
 *   measurements: ["CPU_USAGE"],
 * });
 * ```
 *
 * **Example:** Project window
 * ```typescript
 * const rows = yield* Railway.usage({
 *   project: "proj_123",
 *   measurements: ["CPU_USAGE", "MEMORY_USAGE_GB"],
 *   startDate: "2026-01-01T00:00:00.000Z",
 *   endDate: "2026-01-31T23:59:59.000Z",
 * });
 * ```
 */
export const usage = Effect.fn(function* (query: UsageQuery) {
  const projectId = projectIdOf(query.project);
  const workspaceId = workspaceIdOf(query.workspace) ?? (yield* resolveWorkspace()).id;
  const rows = yield* readUsage({
    measurements: [...query.measurements],
    workspaceId,
    ...(projectId !== undefined ? { projectId } : {}),
    ...(query.startDate !== undefined ? { startDate: query.startDate } : {}),
    ...(query.endDate !== undefined ? { endDate: query.endDate } : {}),
    ...(query.groupBy !== undefined ? { groupBy: [...query.groupBy] } : {}),
    ...(query.includeDeleted !== undefined ? { includeDeleted: query.includeDeleted } : {}),
  });
  return rows ?? [];
});

/** Catalog helper. Alias of {@link usage}. */
export const Usage = usage;

/**
 * Estimated total cost at the end of the current billing cycle.
 *
 * **Example:** Workspace estimate
 * ```typescript
 * const rows = yield* Railway.estimatedUsage({
 *   measurements: ["CPU_USAGE"],
 * });
 * ```
 */
export const estimatedUsage = Effect.fn(function* (query: EstimatedUsageQuery) {
  const projectId = projectIdOf(query.project);
  const workspaceId = workspaceIdOf(query.workspace) ?? (yield* resolveWorkspace()).id;
  const rows = yield* readEstimatedUsage({
    measurements: [...query.measurements],
    workspaceId,
    ...(projectId !== undefined ? { projectId } : {}),
    ...(query.includeDeleted !== undefined ? { includeDeleted: query.includeDeleted } : {}),
  });
  return rows ?? [];
});

const resolveUsageLimitProps = (
  props: UsageLimitProps | Effect.Effect<UsageLimitProps, never, Providers>,
): Effect.Effect<UsageLimitProps, never, Providers> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const workspace =
      resolved.workspace === undefined
        ? undefined
        : Effect.isEffect(resolved.workspace)
          ? yield* resolved.workspace as Effect.Effect<UsageLimitWorkspace, never, Providers>
          : resolved.workspace;
    const project =
      resolved.project === undefined
        ? undefined
        : Effect.isEffect(resolved.project)
          ? yield* resolved.project as Effect.Effect<UsageLimitProject, never, Providers>
          : resolved.project;
    return { ...resolved, workspace, project };
  });

const UsageLimitResource = Resource<UsageLimit>("Railway.UsageLimit");

/**
 * A Railway.UsageLimit is a soft/hard dollar cap on a workspace
 * customer. One limit per customer. `usageLimitRemove` is idempotent.
 *
 * @see https://docs.railway.com/reference/pricing
 *
 * ### Query usage
 * {@link usage} is a catalog helper — not a resource. It returns
 * aggregated rows for the current workspace (or a project).
 *
 * **Example:** Workspace usage
 * ```typescript
 * const rows = yield* Railway.usage({
 *   measurements: ["CPU_USAGE", "MEMORY_USAGE_GB"],
 * });
 * ```
 *
 * ### Set a limit
 * Omit `workspace` / `project` to cap the current token workspace. A
 * number is the soft dollar cap.
 *
 * **Example:** Soft cap
 * ```typescript
 * const cap = yield* Railway.UsageLimit("SpendCap", {
 *   limit: 50,
 * });
 * ```
 *
 * **Example:** Soft and hard
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const cap = yield* Railway.UsageLimit("SpendCap", {
 *   project: site,
 *   limit: { softLimitDollars: 50, hardLimitDollars: 100 },
 * });
 * ```
 *
 * :::caution[Changing `workspace` or `project` to another workspace replaces the limit]
 * The cap is removed from the old customer, then set on the new one.
 * :::
 *
 * :::caution[Existing workspace limits require `--adopt`]
 * Railway allows one spend cap per workspace customer and carries no ownership
 * marker on it. If a cap already exists, greenfield deploys fail with
 * `OwnedBySomeoneElse` unless you pass `--adopt` or wrap the resource in
 * `adopt(true)`. `alchemy nuke` skips `UsageLimit` (`singleton: true`)
 * so it never removes a manually configured billing cap.
 * :::
 *
 * ### Module-scope declarations
 * Resource-valued props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope limit
 * ```typescript
 * // src/billing.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const SpendCap = Railway.UsageLimit("SpendCap", {
 *   project: Site,
 *   limit: 50,
 * });
 * ```
 *
 * @resource
 * @product Workspace
 */
export const UsageLimit: typeof UsageLimitResource = Object.assign(
  (id: string, props: UsageLimitProps | Effect.Effect<UsageLimitProps, never, Providers>) =>
    UsageLimitResource(id, resolveUsageLimitProps(props)),
  UsageLimitResource,
);

/** Railway accepted the limit but did not return it when read back. */
export class UsageLimitNotCreated extends Data.TaggedError("Railway.UsageLimitNotCreated")<{
  customerId: string;
  workspaceId: string;
}> {
  override get message(): string {
    return `Railway did not return a usage limit for workspace ${this.workspaceId} (customer ${this.customerId || "unknown"}) after setting it.`;
  }
}

/** The workspace the limit names does not exist or the token cannot read it. */
export class UsageLimitWorkspaceNotFound extends Data.TaggedError(
  "Railway.UsageLimitWorkspaceNotFound",
)<{ workspaceId: string }> {
  override get message(): string {
    return `Railway has no workspace ${this.workspaceId} to set a usage limit on.`;
  }
}

const currentWorkspaceId = Effect.fn(function* () {
  const env = yield* RailwayEnvironment.current;
  return env.workspaceId;
});

const readWorkspaceLimit = Query.fn((workspaceId: string) => {
  const customer = Railway.workspace({ workspaceId }).customer;
  return {
    customer: { id: customer.id, usageLimit: customer.usageLimit.pipe(Query.map(limitFields)) },
  };
});

const getWorkspace = (workspaceId: string) =>
  readWorkspaceLimit(workspaceId).pipe(Effect.catchTag("RailwayNotFound", () => Effect.undefined));

const toAttrs = (
  limit: CloudLimit,
  fallback: { workspaceId: string; customerId: string; projectId?: string },
): UsageLimit["Attributes"] => ({
  usageLimitId: limit.id,
  customerId: limit.customerId || fallback.customerId,
  workspaceId: fallback.workspaceId,
  projectId: fallback.projectId,
  softLimitDollars: limit.softLimit,
  hardLimitDollars: limit.hardLimit ?? undefined,
});

const observe = Effect.fn(function* (workspaceId: string) {
  const workspace = yield* getWorkspace(workspaceId);
  if (workspace === undefined) return undefined;
  return {
    workspace,
    customerId: workspace.customer.id,
    limit: workspace.customer.usageLimit ?? undefined,
  };
});

const usageLimitSet = Query.fn((input: UsageLimitSetInput) => Railway.usageLimitSet({ input }));

const usageLimitRemove = Query.fn((customerId: string) =>
  Railway.usageLimitRemove({ input: { customerId } }),
);

const setLimit = (input: {
  customerId: string;
  softLimitDollars: number;
  hardLimitDollars?: number | null;
}) =>
  usageLimitSet({
    customerId: input.customerId,
    softLimitDollars: input.softLimitDollars,
    ...(input.hardLimitDollars !== undefined ? { hardLimitDollars: input.hardLimitDollars } : {}),
  });

const resolveScope = Effect.fn(function* (input: {
  news?: UsageLimitProps;
  olds?: UsageLimitProps;
  output?: UsageLimit["Attributes"];
}) {
  const projectId =
    input.news !== undefined
      ? projectIdOf(input.news.project)
      : (input.output?.projectId ?? projectIdOf(input.olds?.project));
  const workspaceId =
    workspaceIdOf(input.news?.workspace) ??
    workspaceIdOf(input.news?.project) ??
    input.output?.workspaceId ??
    workspaceIdOf(input.olds?.workspace) ??
    workspaceIdOf(input.olds?.project) ??
    (yield* currentWorkspaceId());
  return { workspaceId, projectId };
});

const waitUntilGone = (workspaceId: string, usageLimitId: string) =>
  waitUntilDeleted(
    "UsageLimit",
    usageLimitId,
    observe(workspaceId).pipe(
      Effect.map((found) => {
        if (found?.limit === undefined) return true;
        return found.limit.id !== usageLimitId;
      }),
    ),
  );

export const UsageLimitProvider = () =>
  Provider.succeed(UsageLimit, {
    // The workspace's one limit carries no owner, so nuke would remove a cap a person set.
    nuke: { singleton: true },
    stables: ["usageLimitId", "customerId", "workspaceId"],

    diff: Effect.fn(function* ({ news, olds, output }) {
      if (news === undefined || output === undefined) return undefined;
      if (Output.isExpr(news)) return { action: "replace" as const, deleteFirst: true };
      const workspace = "workspace" in news ? news.workspace : undefined;
      const project = "project" in news ? news.project : undefined;
      if (
        workspace === undefined &&
        project === undefined &&
        (olds?.workspace !== undefined || olds?.project !== undefined)
      ) {
        return { action: "replace" as const, deleteFirst: true };
      }
      const workspacePending =
        (workspace !== undefined &&
          workspaceIdOf(workspace) === undefined &&
          !isResolved(workspace)) ||
        (project !== undefined && workspaceIdOf(project) === undefined && !isResolved(project));
      if (workspacePending) {
        return { action: "replace" as const, deleteFirst: true };
      }
      const knownWorkspace = workspaceIdOf(workspace) ?? workspaceIdOf(project);
      if (knownWorkspace !== undefined && knownWorkspace !== output.workspaceId) {
        return { action: "replace" as const, deleteFirst: true };
      }
      return undefined;
    }),

    read: Effect.fn(function* ({ olds, output, previous }) {
      if (
        output === undefined &&
        ((olds?.workspace !== undefined && workspaceIdOf(olds.workspace) === undefined) ||
          (olds?.project !== undefined && workspaceIdOf(olds.project) === undefined))
      ) {
        return undefined;
      }
      const { workspaceId, projectId } = yield* resolveScope({ olds, output });
      const found = yield* observe(workspaceId);
      if (found?.limit === undefined) return undefined;
      const attrs = toAttrs(found.limit, { workspaceId, customerId: found.customerId, projectId });
      // The workspace's one limit carries no ownership marker, so an unrecorded cap requires `--adopt`.
      return output !== undefined || previous?.usageLimitId === found.limit.id
        ? attrs
        : Unowned(attrs);
    }),

    list: Effect.fn(function* () {
      const workspaceId = yield* currentWorkspaceId();
      const found = yield* observe(workspaceId);
      if (found?.limit === undefined) return [];
      return [toAttrs(found.limit, { workspaceId, customerId: found.customerId })];
    }),

    reconcile: Effect.fn(function* ({ id, fqn, news, output }) {
      const props = news ?? ({} as UsageLimitProps);
      const { workspaceId, projectId } = yield* resolveScope({ news: props, output });
      const desired = parseLimit(props.limit ?? output?.softLimitDollars ?? 0);

      let found = yield* observe(workspaceId);
      if (found === undefined) {
        return yield* new UsageLimitWorkspaceNotFound({ workspaceId });
      }

      const observed = found.limit;
      if (output === undefined && observed !== undefined && !(yield* resolveAdopt(fqn))) {
        return yield* new OwnedBySomeoneElse({
          message:
            `Workspace ${workspaceId} already has a Railway usage limit (${observed.id}) ` +
            "that this Alchemy stage did not create. Deploy again with --adopt to take it over.",
          resourceType: "Railway.UsageLimit",
          logicalId: id,
          physicalName: observed.id,
        });
      }
      const hardChanged =
        desired.hardLimitDollars !== undefined
          ? (observed?.hardLimit ?? undefined) !== desired.hardLimitDollars
          : observed?.hardLimit != null;
      const needsSet =
        observed === undefined || observed.softLimit !== desired.softLimitDollars || hardChanged;

      if (needsSet) {
        yield* setLimit({
          customerId: found.customerId,
          softLimitDollars: desired.softLimitDollars,
          ...(desired.hardLimitDollars !== undefined
            ? { hardLimitDollars: desired.hardLimitDollars }
            : observed?.hardLimit != null
              ? { hardLimitDollars: null }
              : {}),
        });
        found = yield* observe(workspaceId);
      }

      if (found?.limit === undefined) {
        return yield* new UsageLimitNotCreated({
          customerId: found?.customerId ?? output?.customerId ?? "",
          workspaceId,
        });
      }

      return toAttrs(found.limit, { workspaceId, customerId: found.customerId, projectId });
    }),

    delete: Effect.fn(function* ({ output }) {
      const customerId = output.customerId;
      const workspaceId = output.workspaceId;
      if (customerId.length === 0) return;
      yield* usageLimitRemove(customerId);
      if (workspaceId.length > 0 && output.usageLimitId.length > 0) {
        yield* waitUntilGone(workspaceId, output.usageLimitId);
      }
    }),
  });

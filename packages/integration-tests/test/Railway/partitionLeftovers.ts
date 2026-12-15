import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";

/** What a shared Partition holds, as one read of its config, live services, and sandboxes returns it. */
export interface PartitionContents {
  /** The environment's `config`: its service instances, volumes, buckets, groups, and shared variables. */
  readonly config: unknown;
  /** IaC partial claims (`address -> partialName`) still recorded on the environment. */
  readonly iacPartials?: Readonly<Record<string, string>> | null;
  readonly sandboxes: ReadonlyArray<{ readonly id: string; readonly status: string }>;
  /**
   * Non-deleted service IDs in the project. When present, `config.services[id]`
   * entries whose service is already deleted (ghost entries written by a
   * delayed Railway config patch after `serviceDelete`) are skipped.
   */
  readonly liveServiceIds?: ReadonlySet<string>;
}

const entries = (value: unknown): Array<[string, unknown]> =>
  value !== null && typeof value === "object" && !Array.isArray(value) ? Object.entries(value) : [];

const isDeletedEntry = (value: unknown) =>
  value === null ||
  (typeof value === "object" && (value as { isDeleted?: unknown }).isDeleted === true);

/**
 * What a case left in the file's shared Partition: each service instance,
 * volume, bucket, group, and shared variable its config still lists, and each
 * sandbox not yet destroyed, as `kind id`. Entries Railway marks
 * `isDeleted` are gone, ghost service entries absent from `liveServiceIds`
 * are ignored, and `RAILWAY_*` variables are Railway's own. An empty list
 * means the Partition is as the case found it.
 */
export const partitionLeftovers = (
  contents: PartitionContents,
  liveServiceIds: ReadonlySet<string> | undefined = contents.liveServiceIds,
): string[] => {
  const config = contents.config as Record<string, unknown> | null | undefined;
  const left: string[] = [];
  const kinds = [
    ["services", "service"],
    ["volumes", "volume"],
    ["buckets", "bucket"],
    ["groups", "group"],
  ] as const;
  for (const [key, kind] of kinds) {
    for (const [id, entry] of entries(config?.[key])) {
      if (isDeletedEntry(entry)) continue;
      if (key === "services" && liveServiceIds !== undefined && !liveServiceIds.has(id)) continue;
      left.push(`${kind} ${id}`);
    }
  }
  for (const [name, entry] of entries(config?.sharedVariables)) {
    if (!name.startsWith("RAILWAY_") && entry !== null) left.push(`shared variable ${name}`);
  }
  for (const sandbox of contents.sandboxes) {
    if (sandbox.status !== "DESTROYED") left.push(`sandbox ${sandbox.id} (${sandbox.status})`);
  }
  for (const [address, partial] of entries(contents.iacPartials)) {
    if (typeof partial === "string" && partial.length > 0) {
      left.push(`iac partial ${address} (${partial})`);
    }
  }
  return left;
};

const PARTITION_PAGE = 50;

const readPage = Query.fn((environmentId: string, projectId: string) => {
  const environment = RailwayApi.environment({ id: environmentId, projectId });
  return {
    config: environment.config,
    iacPartials: environment.iacPartials,
    services: RailwayApi.project({ id: projectId })
      .services({ first: PARTITION_PAGE })
      .pipe(Query.map((service) => ({ id: service.id, deletedAt: service.deletedAt }))),
    sandboxes: RailwayApi.sandboxes({ environmentId, first: PARTITION_PAGE }).pipe(
      Query.map((sandbox) => ({ id: sandbox.id, status: sandbox.status })),
    ),
  };
});

const readAllServices = (projectId: string) =>
  Stream.runCollect(
    Query.items(
      RailwayApi.project({ id: projectId })
        .services({ first: PARTITION_PAGE })
        .pipe(Query.map((service) => ({ id: service.id, deletedAt: service.deletedAt }))),
    ),
  ).pipe(Effect.map((services) => Array.from(services)));

const readAllSandboxes = (environmentId: string) =>
  Stream.runCollect(
    Query.items(
      RailwayApi.sandboxes({ environmentId, first: PARTITION_PAGE }).pipe(
        Query.map((sandbox) => ({ id: sandbox.id, status: sandbox.status })),
      ),
    ),
  ).pipe(Effect.map((sandboxes) => Array.from(sandboxes)));

const toLiveServiceIds = (
  services: ReadonlyArray<{ readonly id: string; readonly deletedAt?: string | null }>,
): ReadonlySet<string> =>
  new Set(services.filter((service) => service.deletedAt == null).map((service) => service.id));

/**
 * The Partition's config, live project services, and every page of its
 * sandboxes, in one request when under 50 services and 50 sandboxes.
 */
export const readPartitionContents = (environmentId: string, projectId: string) =>
  readPage(environmentId, projectId).pipe(
    Effect.flatMap((read) => {
      const firstServices = read.services ?? [];
      const firstSandboxes = read.sandboxes ?? [];
      const servicesEffect =
        firstServices.length < PARTITION_PAGE
          ? Effect.succeed(firstServices)
          : readAllServices(projectId);
      const sandboxesEffect =
        firstSandboxes.length < PARTITION_PAGE
          ? Effect.succeed(firstSandboxes)
          : readAllSandboxes(environmentId);
      return Effect.all({
        services: servicesEffect,
        sandboxes: sandboxesEffect,
      }).pipe(
        Effect.map(({ services, sandboxes }) => ({
          config: read.config,
          iacPartials: read.iacPartials,
          sandboxes,
          liveServiceIds: toLiveServiceIds(services),
        })),
      );
    }),
  );

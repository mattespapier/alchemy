import { projectGroups } from "@alchemy.run/railway/GraphQL";
import { expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import type { EnvironmentConfig } from "@distilled.cloud/railway";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import { readEnvironmentConfig } from "./bucketQueries.ts";

const asGroupMap = (value: unknown): Record<string, { name?: string }> => {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return {};
  }
  const groups = (value as { groups?: unknown }).groups;
  if (groups === null || typeof groups !== "object" || Array.isArray(groups)) {
    return {};
  }
  const out: Record<string, { name?: string }> = {};
  for (const [groupId, row] of Object.entries(groups)) {
    if (row === null || typeof row !== "object" || Array.isArray(row)) continue;
    const rec = row as { name?: unknown; isDeleted?: unknown };
    if (rec.isDeleted === true) continue;
    out[groupId] = { name: typeof rec.name === "string" ? rec.name : undefined };
  }
  return out;
};

export const readConfigGroups = (environmentId: string, projectId: string) =>
  readEnvironmentConfig(environmentId, projectId).pipe(
    Effect.map((env) => asGroupMap(env.config)),
    Effect.catchTag("RailwayNotFound", () =>
      Effect.succeed({} as Record<string, { name?: string }>),
    ),
  );

export const readProjectGroups = (projectId: string) =>
  projectGroups(projectId, (group) => ({
    id: group.id,
    groupId: group.groupId,
    name: group.name,
  })).pipe(
    Effect.map((groups) => groups.filter((group) => group.name != null && group.name.length > 0)),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([])),
  );

export const readGroupIds = (projectId: string) =>
  readProjectGroups(projectId).pipe(Effect.map((groups) => groups.map((group) => group.id)));

const environmentPatchCommit = Query.fn(
  (args: { environmentId: string; commitMessage: string; patch: EnvironmentConfig }) =>
    RailwayApi.environmentPatchCommit({ ...args, skipDeploys: true }),
);

const readProjectEnvironmentIds = Query.fn((projectId: string) =>
  RailwayApi.environments({ projectId, first: 20 }).pipe(Query.map((env) => env.id)),
);

export const deleteSiblingGroup = (projectId: string, groupId: string) =>
  Effect.gen(function* () {
    if (!(yield* readGroupIds(projectId)).includes(groupId)) return;
    for (const environmentId of yield* readProjectEnvironmentIds(projectId)) {
      const config = yield* readConfigGroups(environmentId, projectId);
      if (!Object.hasOwn(config, groupId)) continue;
      const gone = yield* environmentPatchCommit({
        environmentId,
        commitMessage: "Delete sibling group",
        patch: { groups: { [groupId]: { isDeleted: true } } },
      }).pipe(
        Effect.as(false),
        Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
      );
      if (gone || !(yield* readGroupIds(projectId)).includes(groupId)) break;
    }
    const ids = yield* readGroupIds(projectId).pipe(
      Effect.repeat({
        schedule: Schedule.spaced("2 seconds"),
        until: (listed) => !listed.includes(groupId),
        times: 10,
      }),
    );
    expect(ids).not.toContain(groupId);
  });

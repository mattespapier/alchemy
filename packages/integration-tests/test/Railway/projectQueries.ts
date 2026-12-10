import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwaySdk } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";

export const readProjectDeletedAt = Query.fn((id: string) => ({
  deletedAt: RailwaySdk.project({ id }).deletedAt,
}));

export const waitUntilGone = (projectId: string) =>
  readProjectDeletedAt(projectId).pipe(
    Effect.map((project) => (project.deletedAt != null ? ("gone" as const) : ("found" as const))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed("gone" as const)),
    Effect.repeat({
      schedule: Schedule.spaced("2 seconds"),
      until: (status) => status === "gone",
      times: 30,
    }),
  );

export const deleteProject = Query.fn((id: string) => RailwaySdk.projectDelete({ id }));

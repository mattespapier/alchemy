import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";

// `cloudAgents` declares no not-found error; a missing environment
// surfaces as an empty list.
export const listLive = Query.fn((environmentId: string) =>
  RailwayApi.cloudAgents({ environmentId, mine: true }).pipe(
    Query.map((agent) => ({
      id: agent.id,
      name: agent.name,
      status: agent.status,
      environmentId: agent.environmentId,
      projectId: agent.projectId,
    })),
  ),
);

export const waitUntilAgentGone = (environmentId: string, cloudAgentId: string) =>
  listLive(environmentId).pipe(
    Effect.map((items) =>
      items.some((agent) => agent.id === cloudAgentId && agent.status !== "DELETING")
        ? ("found" as const)
        : ("gone" as const),
    ),
    Effect.repeat({
      schedule: Schedule.spaced("2 seconds"),
      until: (status) => status === "gone",
      times: 8,
    }),
  );

export const deleteAgent = Query.fn((id: string) => RailwayApi.cloudAgentDelete({ id }));

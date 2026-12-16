import { isOutcomeUnknown, waitForPatches } from "@alchemy.run/railway/GraphQL";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import { reveal } from "../Utils/Reveal.ts";

const runDeleteService = Query.fn((id: string, environmentId: string | undefined) =>
  RailwayApi.serviceDelete({ id, environmentId }),
);

export const deleteService = (id: string, environmentId?: string) =>
  (environmentId !== undefined ? waitForPatches(environmentId) : Effect.void).pipe(
    Effect.andThen(
      runDeleteService(id, environmentId).pipe(
        Effect.catchTag("RailwayNotFound", () => Effect.void),
        Effect.retry({
          while: (error) =>
            isOutcomeUnknown(error) || error._tag === "RailwayRequestProcessingError",
          schedule: Schedule.exponential("2 seconds"),
          times: 3,
        }),
      ),
    ),
  );

export const readServiceDeletedAt = Query.fn((id: string) => ({
  deletedAt: RailwayApi.service({ id }).deletedAt,
}));

export const readService = Query.fn((id: string) => {
  const service = RailwayApi.service({ id });
  return {
    id: service.id,
    name: service.name,
    projectId: service.projectId,
    deletedAt: service.deletedAt,
  };
});

export const waitUntilGone = (serviceId: string) =>
  readServiceDeletedAt(serviceId).pipe(
    Effect.map((service) => (service.deletedAt != null ? ("gone" as const) : ("found" as const))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed("gone" as const)),
    Effect.repeat({
      schedule: Schedule.spaced("3 seconds"),
      until: (status) => status === "gone",
      times: 10,
    }),
  );

export const deleteServiceAndWait = (id: string, environmentId: string) =>
  waitForPatches(environmentId).pipe(
    Effect.andThen(deleteService(id)),
    Effect.andThen(waitUntilGone(id)),
    Effect.flatMap((status) =>
      status === "gone"
        ? Effect.void
        : deleteService(id).pipe(
            Effect.andThen(waitUntilGone(id)),
            Effect.flatMap((retryStatus) =>
              retryStatus === "gone"
                ? Effect.void
                : Effect.die(`service ${id} is still listed after delete`),
            ),
          ),
    ),
  );

const asVariableMap = (variables: unknown): Record<string, string> => {
  const value = reveal(variables);
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return {};
  }
  const out: Record<string, string> = {};
  for (const [key, item] of Object.entries(value)) {
    if (typeof item === "string") out[key] = item;
  }
  return out;
};

const queryServiceVariables = Query.fn(
  (projectId: string, environmentId: string, serviceId: string) =>
    RailwayApi.variables({ projectId, environmentId, serviceId, unrendered: true }),
);

/** A Service's own variables, unrendered, as a map of the string values. */
export const readServiceVariables = (projectId: string, environmentId: string, serviceId: string) =>
  queryServiceVariables(projectId, environmentId, serviceId).pipe(Effect.map(asVariableMap));

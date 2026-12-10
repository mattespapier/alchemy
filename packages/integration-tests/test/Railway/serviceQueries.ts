import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import { reveal } from "../Utils/Reveal.ts";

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

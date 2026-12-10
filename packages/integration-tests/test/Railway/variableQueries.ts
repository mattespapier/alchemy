import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwaySdk } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import { reveal } from "../Utils/Reveal.ts";

export const VALUE_A = Redacted.make("alchemy-railway-var-a");
export const VALUE_B = Redacted.make("alchemy-railway-var-b");

const asVariableMap = (variables: unknown): Record<string, string> => {
  // distilled marks the variables map sensitive, so it arrives as Redacted.
  const value = reveal(variables);
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return {};
  }
  const out: Record<string, string> = {};
  for (const [key, item] of Object.entries(value)) {
    if (typeof item === "string") {
      out[key] = item;
    }
  }
  return out;
};

const queryVariables = Query.fn((projectId: string, environmentId: string, serviceId?: string) =>
  RailwaySdk.variables({
    projectId,
    environmentId,
    ...(serviceId !== undefined ? { serviceId } : {}),
    unrendered: true,
  }),
);

export const readVariables = (projectId: string, environmentId: string, serviceId?: string) =>
  queryVariables(projectId, environmentId, serviceId).pipe(
    Effect.map(asVariableMap),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed({} as Record<string, string>)),
  );

export const waitUntilVariableGone = (
  projectId: string,
  environmentId: string,
  name: string,
  serviceId?: string,
) =>
  readVariables(projectId, environmentId, serviceId).pipe(
    Effect.map((vars) => (Object.hasOwn(vars, name) ? ("found" as const) : ("gone" as const))),
    Effect.repeat({
      schedule: Schedule.spaced("2 seconds"),
      until: (status) => status === "gone",
      times: 8,
    }),
  );

export const deleteVariable = Query.fn(
  (input: { projectId: string; environmentId: string; name: string; serviceId?: string }) =>
    RailwaySdk.variableDelete({ input }),
);

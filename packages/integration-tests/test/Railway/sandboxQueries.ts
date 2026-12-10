import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";

const isGoneStatus = (status: string | undefined) => status === "DESTROYED";

// Railway answers a missing sandbox with `null`, not an error.
const readSandboxStatus = Query.fn((environmentId: string, id: string) =>
  RailwayApi.sandbox({ environmentId, id }).pipe(
    Query.map((sandbox) => ({ status: sandbox.status })),
  ),
);

export const waitUntilGone = (environmentId: string, sandboxId: string) =>
  readSandboxStatus(environmentId, sandboxId).pipe(
    Effect.map((sandbox) =>
      sandbox === null || isGoneStatus(sandbox.status) ? ("gone" as const) : ("found" as const),
    ),
    Effect.repeat({
      schedule: Schedule.spaced("2 seconds"),
      until: (status) => status === "gone",
      times: 8,
    }),
  );

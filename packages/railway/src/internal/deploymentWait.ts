import { Query } from "@distilled.cloud/core/query";
import { Railway } from "@distilled.cloud/railway";
import * as Data from "effect/Data";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";

interface WatchedDeployment {
  id: string | undefined;
  status: string | undefined;
}

type DeploymentRow = { id: string; status?: string | null };

const deploymentStatus = Query.fn((id: string) => {
  const deployment = Railway.deployment({ id });
  return { id: deployment.id, status: deployment.status };
});

const deploymentEventErrors = Query.fn((id: string) =>
  Railway.deploymentEvents({ id, first: 50 }).pipe(
    Query.map((event) => ({
      payload: event.payload.pipe(Query.map((payload) => ({ error: payload.error }))),
    })),
  ),
);

const readDeploymentStatus = (id: string) =>
  deploymentStatus(id).pipe(
    Effect.map((deployment) => deployment.status),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

/**
 * The errors Railway recorded in a deployment's events, joined into one line, or
 * `undefined` when there are none or they cannot be read.
 */
export const deploymentFailureReason = (deploymentId: string | undefined) =>
  deploymentId === undefined || deploymentId.length === 0
    ? Effect.undefined
    : deploymentEventErrors(deploymentId).pipe(
        Effect.map((events) => {
          const errors = [
            ...new Set(
              events.flatMap((event) =>
                event.payload?.error != null && event.payload.error.length > 0
                  ? [event.payload.error]
                  : [],
              ),
            ),
          ];
          return errors.length > 0 ? errors.join(" ") : undefined;
        }),
        Effect.option,
        Effect.map(Option.getOrUndefined),
      );

/** Railway did not answer the service's deployment list within the deploy wait's poll. */
export class DeploymentListTimedOut extends Data.TaggedError("Railway.DeploymentListTimedOut")<{
  serviceId: string;
  environmentId: string;
}> {
  override get message(): string {
    return `Railway did not list the deployments of service ${this.serviceId} in environment ${this.environmentId} within 8 seconds.`;
  }
}

const recentDeployments = (environmentId: string, serviceId: string) =>
  Query.items(
    Railway.deployments({ first: 10, input: { environmentId, serviceId } }).pipe(
      Query.map((row) => ({ id: row.id, createdAt: row.createdAt, status: row.status })),
    ),
  ).pipe(
    Stream.take(10),
    Stream.runCollect,
    Effect.map((chunk) => Array.from(chunk)),
    Effect.timeoutOrElse({
      duration: "8 seconds",
      orElse: () => Effect.fail(new DeploymentListTimedOut({ serviceId, environmentId })),
    }),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([])),
  );

const supersedes = (
  rows: ReadonlyArray<{ id: string; createdAt: string }>,
  watchedId: string,
  latestId: string,
) => {
  const watched = rows.find((row) => row.id === watchedId);
  const latest = rows.find((row) => row.id === latestId);
  if (watched === undefined || latest === undefined) return false;
  return Option.match(
    Option.all([DateTime.make(latest.createdAt), DateTime.make(watched.createdAt)]),
    {
      onNone: () => false,
      onSome: ([latestAt, watchedAt]) => DateTime.isGreaterThan(latestAt, watchedAt),
    },
  );
};

/**
 * The deployment a deploy wait reads on one poll. Railway commits a fresh
 * service's creation with a deployment of its own up to 35 s later, which can
 * stop ours (`REMOVED`). With `follow`, a newer deployment is read instead,
 * since it runs this configuration. An upload passes `follow: false`.
 */
export const watchDeployment = (input: {
  resource: string;
  environmentId: string;
  serviceId: string;
  deploymentId: string | undefined;
  latest: DeploymentRow | null | undefined;
  follow: boolean;
  own?: DeploymentRow | undefined;
  byId?: boolean;
}) =>
  Effect.gen(function* () {
    const { deploymentId, latest } = input;
    if (deploymentId === undefined || latest?.id === deploymentId) {
      return {
        id: latest?.id,
        status: latest?.status ?? undefined,
      } satisfies WatchedDeployment;
    }
    const rows =
      input.follow || (input.own === undefined && input.byId !== true)
        ? yield* recentDeployments(input.environmentId, input.serviceId)
        : [];
    const own: DeploymentRow | undefined =
      input.own ??
      rows.find((row) => row.id === deploymentId) ??
      (input.byId === true
        ? { id: deploymentId, status: yield* readDeploymentStatus(deploymentId) }
        : undefined);
    if (
      input.follow &&
      latest != null &&
      (supersedes(rows, deploymentId, latest.id) || own?.status === "REMOVED")
    ) {
      yield* Effect.logDebug(
        `${input.resource} ${input.serviceId}: deployment ${latest.id} replaced ${deploymentId}; waiting on it`,
      );
      return {
        id: latest.id,
        status: latest.status ?? undefined,
      } satisfies WatchedDeployment;
    }
    return {
      id: own?.id ?? deploymentId,
      status: own?.status ?? undefined,
    } satisfies WatchedDeployment;
  });

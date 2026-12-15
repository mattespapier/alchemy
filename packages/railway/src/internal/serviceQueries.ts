import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  Railway,
  type Service as RailwayService,
  type ServiceCreateInput,
} from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import { projectServices, serviceInstanceDeletedAt } from "../GraphQL.ts";
import { RailwayClientState } from "./clientState.ts";

export const serviceFields = <E>(service: Query<RailwayService, E>) => ({
  id: service.id,
  name: service.name,
  deletedAt: service.deletedAt,
});
export type CloudService = UnwrapPlan<ReturnType<typeof serviceFields>>;

export const isGoneService = (service: CloudService | undefined) =>
  service === undefined || service.deletedAt != null;

const emptyServices: ReadonlyArray<CloudService> = [];

export const listLiveProjectServices = Effect.fnUntraced(function* (projectId: string) {
  const state = yield* Effect.serviceOption(RailwayClientState);
  const services = Option.isSome(state)
    ? yield* state.value
        .readProjectServices(projectId)
        .pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed(emptyServices)))
    : yield* projectServices(projectId, serviceFields).pipe(
        Effect.catchTag("RailwayNotFound", () => Effect.succeed(emptyServices)),
      );
  return services.filter((node) => !isGoneService(node));
});

export const readService = Query.fn((id: string) => serviceFields(Railway.service({ id })));

export const getById = (serviceId: string) =>
  readService(serviceId).pipe(
    Effect.map((service) => (isGoneService(service) ? undefined : service)),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

export const serviceCreate = Query.fn((input: ServiceCreateInput) =>
  serviceFields(Railway.serviceCreate({ input })),
);

export const serviceUpdate = Query.fn((id: string, name: string) =>
  serviceFields(Railway.serviceUpdate({ id, input: { name } })),
);

export const serviceInstanceDeploy = Query.fn((environmentId: string, serviceId: string) =>
  Railway.serviceInstanceDeployV2({ environmentId, serviceId }),
);

export const serviceInstanceGone = (environmentId: string, serviceId: string) =>
  environmentId.length === 0
    ? readService(serviceId).pipe(
        Effect.map(isGoneService),
        Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
      )
    : serviceInstanceDeletedAt(environmentId, serviceId).pipe(
        Effect.map((instance) => instance.deletedAt != null),
        Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
      );

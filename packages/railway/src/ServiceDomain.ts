import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import { Railway, type ServiceDomain as RailwayServiceDomain } from "@distilled.cloud/railway";
import { unownedUnlessPrevious } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Output from "alchemy/Output";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import { yieldDeclared } from "alchemy/Util/effect";
import * as Data from "effect/Data";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import {
  deleteResendingOnGatewayError,
  idOf,
  idPending,
  ResourceDeletionPending,
} from "./GraphQL.ts";
import { deleteDomainRetrying } from "./internal/domainDelete.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { refuseRacedCreate } from "./internal/racedCreate.ts";
import { sanitizeRailwayName } from "./Metadata.ts";
import type { Providers } from "./Providers.ts";
import { retryDeleteOnShortRateLimit, withEnvironmentConfigLock } from "./transient.ts";

const domainFields = <E>(domain: Query<RailwayServiceDomain, E>) => ({
  id: domain.id,
  domain: domain.domain,
  serviceId: domain.serviceId,
  environmentId: domain.environmentId,
  projectId: domain.projectId,
  targetPort: domain.targetPort,
  suffix: domain.suffix,
  deletedAt: domain.deletedAt,
  syncStatus: domain.syncStatus,
});
type DomainsResponseServiceDomainsItem = UnwrapPlan<ReturnType<typeof domainFields>>;

const readServiceDomains = Query.fn((projectId: string, environmentId: string, serviceId: string) =>
  Railway.domains({ environmentId, projectId, serviceId }).serviceDomains.pipe(
    Query.map(domainFields),
  ),
);

const serviceDomainCreate = Query.fn((input: { environmentId: string; serviceId: string }) =>
  domainFields(Railway.serviceDomainCreate({ input })),
);

const serviceDomainUpdate = Query.fn(
  (input: {
    domain: string;
    environmentId: string;
    serviceDomainId: string;
    serviceId: string;
    targetPort?: number;
  }) => Railway.serviceDomainUpdate({ input }),
);

const serviceDomainDelete = retryDeleteOnShortRateLimit(
  Query.fn((id: string) => Railway.serviceDomainDelete({ id })),
);

/**
 * A Railway-generated `*.up.railway.app` hostname on a Service. Created
 * with `serviceDomainCreate`. Distinct from {@link CustomDomain} (a user
 * hostname).
 */
export type ServiceDomainRecord = {
  id: string;
  domain: string;
  serviceId: string;
  environmentId: string;
  projectId: string | undefined;
  targetPort: number | undefined;
  syncStatus: string;
  url: string;
};

/** Railway kept a different hostname than the `subdomain` claimed, e.g. one another service holds. */
export class ServiceDomainNotClaimed extends Data.TaggedError("Railway.ServiceDomainNotClaimed")<{
  serviceId: string;
  requested: string;
  observed: string;
}> {
  override get message() {
    return `Railway service ${this.serviceId} has domain ${this.observed}, not ${this.requested}`;
  }
}

export class ServiceDomainNotCreated extends Data.TaggedError("Railway.ServiceDomainNotCreated")<{
  serviceId: string;
  environmentId: string;
}> {
  override get message(): string {
    return `Railway did not return a service domain for service ${this.serviceId} in environment ${this.environmentId} after creating it.`;
  }
}

/** The generated domain named in `publicDomain: { adopt }` was not found on the service. */
export class AdoptedServiceDomainNotFound extends Data.TaggedError(
  "Railway.AdoptedServiceDomainNotFound",
)<{
  readonly serviceId: string;
  readonly environmentId: string;
  readonly domain: string;
}> {
  override get message(): string {
    return `Railway service ${this.serviceId} in environment ${this.environmentId} has no live generated domain "${this.domain}" to adopt.`;
  }
}

type CloudDomain = DomainsResponseServiceDomainsItem;

const isGone = (domain: CloudDomain | undefined) =>
  domain === undefined ||
  domain.deletedAt != null ||
  domain.syncStatus === "DELETED" ||
  domain.syncStatus === "DELETING";

const toRecord = (domain: CloudDomain): ServiceDomainRecord => ({
  id: domain.id,
  domain: domain.domain,
  serviceId: domain.serviceId,
  environmentId: domain.environmentId,
  projectId: domain.projectId ?? undefined,
  targetPort: domain.targetPort ?? undefined,
  syncStatus: domain.syncStatus,
  url: `https://${domain.domain}`,
});

export const listServiceDomains = (projectId: string, environmentId: string, serviceId: string) =>
  readServiceDomains(projectId, environmentId, serviceId).pipe(
    Effect.map((serviceDomains) => serviceDomains.filter((domain) => !isGone(domain))),
    Effect.catchTag("RailwayNotFound", () =>
      Effect.succeed([] as DomainsResponseServiceDomainsItem[]),
    ),
  );

const findCloudDomainById = (input: {
  projectId: string;
  environmentId: string;
  serviceId: string;
  domainId: string;
}) =>
  readServiceDomains(input.projectId, input.environmentId, input.serviceId).pipe(
    Effect.map((serviceDomains) =>
      serviceDomains.find((candidate) => candidate.id === input.domainId),
    ),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

export const findServiceDomainById = Effect.fn(function* (input: {
  projectId: string;
  environmentId: string;
  serviceId: string;
  domainId: string;
}) {
  const domain = yield* findCloudDomainById(input);
  return domain === undefined || isGone(domain) ? undefined : toRecord(domain);
});

// Railway's async DELETING sweeper occasionally takes several minutes to clear a service domain.
const serviceDomainDeletePollSchedule = Schedule.min([
  Schedule.exponential("1 second", 1.5),
  Schedule.spaced("10 seconds"),
]);

/**
 * Remove the owned generated domain directly via `serviceDomainDelete` (which
 * also clears `environment.config` synchronously and avoids racing an async
 * `environmentPatchCommit`). Matches the recorded id, falling back to the
 * recorded hostname only for legacy state without a `domainId`, never every
 * generated domain.
 */
export const deleteOwnedServiceDomain = Effect.fn(function* (input: {
  projectId: string;
  environmentId: string;
  serviceId: string;
  domainId?: string;
  domain?: string;
}) {
  const hasDomainId = input.domainId !== undefined && input.domainId.length > 0;
  const matchByDomain = !hasDomainId && input.domain !== undefined && input.domain.length > 0;
  if (!hasDomainId && !matchByDomain) return;

  const rows = yield* readServiceDomains(
    input.projectId,
    input.environmentId,
    input.serviceId,
  ).pipe(
    Effect.catchTag("RailwayNotFound", () =>
      Effect.succeed([] as DomainsResponseServiceDomainsItem[]),
    ),
  );
  const matching = hasDomainId
    ? rows.filter((row) => row.id === input.domainId)
    : rows.filter((row) => row.domain === input.domain);
  if (matching.every((row) => row.deletedAt != null || row.syncStatus === "DELETED")) return;

  const owned = matching.filter((row) => !isGone(row));
  const keys = new Set<string>([
    ...(hasDomainId ? [input.domainId!] : []),
    ...matching.map((row) => row.id),
  ]);
  const domainNames = new Set<string>(
    matchByDomain
      ? [input.domain!, ...matching.map((row) => row.domain)]
      : matching.map((row) => row.domain),
  );

  for (const row of owned) {
    const isAbsent = listServiceDomains(input.projectId, input.environmentId, input.serviceId).pipe(
      Effect.map((live) => !live.some((candidate) => candidate.id === row.id)),
    );
    yield* deleteResendingOnGatewayError(
      deleteDomainRetrying({
        send: withEnvironmentConfigLock(input.environmentId, serviceDomainDelete(row.id)).pipe(
          Effect.catchTag("RailwayNotFound", () => Effect.void),
          Effect.asVoid,
        ),
        isAbsent,
      }),
      isAbsent,
    );
  }

  const gone = yield* readServiceDomains(
    input.projectId,
    input.environmentId,
    input.serviceId,
  ).pipe(
    Effect.catchTag("RailwayNotFound", () =>
      Effect.succeed([] as DomainsResponseServiceDomainsItem[]),
    ),
    Effect.map((live) =>
      live.every(
        (row) =>
          !(keys.has(row.id) || (matchByDomain && row.domain === input.domain)) ||
          row.deletedAt != null ||
          row.syncStatus === "DELETED",
      ),
    ),
    Effect.repeat({
      schedule: serviceDomainDeletePollSchedule,
      until: (absent) => absent,
      times: 40,
    }),
  );
  if (!gone) {
    return yield* new ResourceDeletionPending({
      resourceType: "ServiceDomain",
      resourceId: [...keys, ...domainNames].join(","),
    });
  }
});

const pickListed = (rows: ReadonlyArray<CloudDomain>, domainId: string | null | undefined) =>
  domainId === undefined
    ? (rows[0] as CloudDomain | undefined)
    : domainId === null
      ? undefined
      : rows.find((domain) => domain.id === domainId);

const createServiceDomain = (input: {
  projectId: string;
  environmentId: string;
  serviceId: string;
  onCreated?: (domain: CloudDomain) => void;
}) =>
  withEnvironmentConfigLock(
    input.environmentId,
    Effect.gen(function* () {
      const preexisting = yield* listServiceDomains(
        input.projectId,
        input.environmentId,
        input.serviceId,
      );
      const preexistingIds = new Set(preexisting.map((domain) => domain.id));
      const findNewOrFail = <E>(error: E) =>
        listServiceDomains(input.projectId, input.environmentId, input.serviceId).pipe(
          Effect.flatMap((rows) => {
            const created = rows.find((domain) => !preexistingIds.has(domain.id));
            return created !== undefined ? Effect.succeed(created) : Effect.fail(error);
          }),
        );
      return yield* serviceDomainCreate({
        environmentId: input.environmentId,
        serviceId: input.serviceId,
      }).pipe(
        Effect.catchTag("RailwayServiceDomainCreateFailed", findNewOrFail),
        Effect.tap((created) =>
          Effect.sync(() => {
            input.onCreated?.(created);
          }),
        ),
      );
    }),
  ).pipe(
    Effect.retry({
      while: (error) =>
        error._tag === "RailwayServiceDomainCreateFailed" ||
        error._tag === "RailwayServiceInstanceNotFound",
      times: 5,
      schedule: Schedule.spaced("3 seconds"),
    }),
  );

/**
 * Terraform `railway_service_domain` requires `subdomain` and, after
 * create, immediately `serviceDomainUpdate`s to `{subdomain}.{suffix}`.
 * Create itself cannot take a subdomain — the GraphQL input only has
 * `environmentId` / `serviceId` / optional `targetPort`.
 *
 * @see https://github.com/terraform-community-providers/terraform-provider-railway/blob/master/internal/provider/resource_service_domain.go
 */
const desiredDomainName = (input: {
  subdomain: string | undefined;
  suffix: string | null | undefined;
}) => {
  if (input.subdomain === undefined || input.subdomain.length === 0) {
    return undefined;
  }
  if (input.suffix === undefined || input.suffix === null || input.suffix.length === 0) {
    return undefined;
  }
  const subdomain = sanitizeRailwayName(input.subdomain);
  return `${subdomain}.${input.suffix}`;
};

/** The suffix the domain record reports, or the current hostname's after its first label. */
const suffixOf = (domain: CloudDomain) =>
  domain.suffix != null && domain.suffix.length > 0
    ? domain.suffix
    : domain.domain.split(".").slice(1).join(".");

const SERVICE_DOMAIN_UPDATE_RESENDS = 5;

/**
 * Send `serviceDomainUpdate`, retrying `RailwayRequestProcessingError`
 * (intermittent right after a create or sibling update in the same environment)
 * and `RailwayOperationInProgress` (returned while an earlier domain update is
 * still settling) with 2, 4, 8, 8 and 8 second waits. Re-reads
 * `findCloudDomainById` after each wait so an update Railway already applied
 * asynchronously is not resent.
 */
const updateServiceDomainRetrying = Effect.fn(function* (input: {
  projectId: string | null | undefined;
  environmentId: string;
  serviceDomainId: string;
  serviceId: string;
  domain: string;
  targetPort?: number;
}) {
  for (let resends = 0; ; resends++) {
    const sent = yield* Effect.result(
      withEnvironmentConfigLock(
        input.environmentId,
        serviceDomainUpdate({
          domain: input.domain,
          environmentId: input.environmentId,
          serviceDomainId: input.serviceDomainId,
          serviceId: input.serviceId,
          ...(input.targetPort !== undefined ? { targetPort: input.targetPort } : {}),
        }),
      ),
    );
    if (Result.isSuccess(sent)) return;
    if (
      sent.failure._tag !== "RailwayRequestProcessingError" &&
      sent.failure._tag !== "RailwayOperationInProgress"
    ) {
      return yield* sent.failure;
    }
    if (resends < SERVICE_DOMAIN_UPDATE_RESENDS) {
      yield* Effect.sleep(Duration.seconds(Math.min(8, 2 * 2 ** resends)));
    }
    if (input.projectId != null && input.projectId.length > 0) {
      const observed = yield* Effect.result(
        findCloudDomainById({
          projectId: input.projectId,
          environmentId: input.environmentId,
          serviceId: input.serviceId,
          domainId: input.serviceDomainId,
        }),
      );
      if (Result.isFailure(observed)) return yield* sent.failure;
      const row = observed.success;
      if (row === undefined || isGone(row)) {
        return yield* sent.failure;
      }
      if (
        row.domain === input.domain &&
        (input.targetPort === undefined || row.targetPort === input.targetPort)
      ) {
        return;
      }
    }
    if (resends >= SERVICE_DOMAIN_UPDATE_RESENDS) {
      return yield* sent.failure;
    }
  }
});

const syncDomain = (input: {
  projectId: string;
  current: CloudDomain;
  subdomain: string | undefined;
  targetPort: number | undefined;
}) => {
  const domainName = desiredDomainName({
    subdomain: input.subdomain,
    suffix: suffixOf(input.current),
  });
  const observedPort = input.current.targetPort ?? undefined;
  const rename = domainName !== undefined && domainName !== input.current.domain;
  const retarget = input.targetPort !== undefined && input.targetPort !== observedPort;
  if (!rename && !retarget) return Effect.succeed(false);
  return updateServiceDomainRetrying({
    projectId: input.projectId,
    environmentId: input.current.environmentId,
    serviceDomainId: input.current.id,
    serviceId: input.current.serviceId,
    domain: domainName ?? input.current.domain,
    ...(retarget ? { targetPort: input.targetPort } : {}),
  }).pipe(Effect.as(true));
};

const normalizeDomainName = (domain: string) =>
  domain
    .trim()
    .replace(/^https?:\/\//i, "")
    .replace(/\/+$/, "")
    .toLowerCase();

export const findServiceDomainByHostname = Effect.fn(function* (input: {
  projectId: string;
  environmentId: string;
  serviceId: string;
  domain: string;
}) {
  const target = normalizeDomainName(input.domain);
  if (target.length === 0) return undefined;
  const rows = yield* listServiceDomains(input.projectId, input.environmentId, input.serviceId);
  const matched = rows.find((candidate) => candidate.domain.toLowerCase() === target);
  return matched === undefined ? undefined : toRecord(matched);
});

const ensureServiceDomainWithList = Effect.fn(function* (
  input: {
    projectId: string;
    environmentId: string;
    serviceId: string;
    domainId?: string | null;
    adoptDomain?: string | true;
    previousAdoptDomain?: string | true;
    subdomain?: string;
    targetPort?: number;
  },
  prelisted?: ReadonlyArray<CloudDomain>,
) {
  const listed =
    prelisted ??
    (input.domainId === null && input.adoptDomain === undefined
      ? []
      : yield* listServiceDomains(input.projectId, input.environmentId, input.serviceId));
  const sameAdoptDomain =
    typeof input.adoptDomain === "string" &&
    typeof input.previousAdoptDomain === "string" &&
    normalizeDomainName(input.adoptDomain) === normalizeDomainName(input.previousAdoptDomain);
  let current: CloudDomain | undefined =
    typeof input.adoptDomain === "string" && !sameAdoptDomain
      ? undefined
      : pickListed(listed, input.domainId);
  if (current === undefined && input.adoptDomain !== undefined) {
    if (typeof input.adoptDomain === "string") {
      const target = normalizeDomainName(input.adoptDomain);
      current = listed.find((domain) => domain.domain.toLowerCase() === target);
      if (current === undefined) {
        return yield* new AdoptedServiceDomainNotFound({
          serviceId: input.serviceId,
          environmentId: input.environmentId,
          domain: target,
        });
      }
    } else {
      current = listed[0];
    }
  }

  let createdDomain: CloudDomain | undefined = undefined;
  return yield* Effect.gen(function* () {
    if (current === undefined) {
      current = yield* createServiceDomain({
        projectId: input.projectId,
        environmentId: input.environmentId,
        serviceId: input.serviceId,
        onCreated: (created) => {
          createdDomain = created;
        },
      });
    }

    let resolved = current;
    if (resolved === undefined || isGone(resolved)) {
      return yield* new ServiceDomainNotCreated({
        serviceId: input.serviceId,
        environmentId: input.environmentId,
      });
    }

    const updated = yield* syncDomain({
      projectId: input.projectId,
      current: resolved,
      subdomain: input.subdomain,
      targetPort: input.targetPort,
    });

    const requested = desiredDomainName({ subdomain: input.subdomain, suffix: suffixOf(resolved) });
    if (updated) {
      const domainId = resolved.id;
      const refreshed = yield* listServiceDomains(
        input.projectId,
        input.environmentId,
        input.serviceId,
      ).pipe(
        Effect.map((rows) => pickListed(rows, domainId)),
        // The domains list shows a rename or targetPort update a moment after it lands.
        Effect.repeat({
          schedule: Schedule.spaced("1 second"),
          until: (row) =>
            (requested === undefined || row?.domain === requested) &&
            (input.targetPort === undefined || row?.targetPort === input.targetPort),
          times: 10,
        }),
      );
      if (refreshed === undefined) {
        return yield* new ServiceDomainNotCreated({
          serviceId: input.serviceId,
          environmentId: input.environmentId,
        });
      }
      resolved = refreshed;
    }

    if (requested !== undefined && requested !== resolved.domain) {
      return yield* new ServiceDomainNotClaimed({
        serviceId: input.serviceId,
        requested,
        observed: resolved.domain,
      });
    }

    return toRecord(resolved);
  }).pipe(
    Effect.onExit((exit) => {
      const orphan = createdDomain;
      return Exit.isSuccess(exit) || orphan === undefined
        ? Effect.void
        : Effect.uninterruptible(
            deleteOwnedServiceDomain({
              projectId: input.projectId,
              environmentId: input.environmentId,
              serviceId: input.serviceId,
              domainId: orphan.id,
              domain: orphan.domain,
            }).pipe(
              Effect.catchCause((cause) =>
                Effect.logWarning(
                  `Failed to roll back orphan Railway service domain ${orphan.id}`,
                  cause,
                ),
              ),
            ),
          );
    }),
  );
});

/**
 * Observe-ensure-sync a generated `*.up.railway.app` domain. Creates one
 * when missing via `serviceDomainCreate`, claims a stable
 * `{subdomain}.{suffix}` like Terraform, updates `targetPort` in place,
 * and returns the live record.
 *
 * Create itself cannot take a subdomain — Railway assigns
 * `{serviceName}-{environmentName}.up.railway.app`. That first DNS label
 * must be ≤ 63 characters or the API returns "please try again". Extra
 * environments are capped at 24 chars so a 32-char service still fits.
 */
export const ensureServiceDomain = (input: {
  projectId: string;
  environmentId: string;
  serviceId: string;
  domainId?: string | null;
  adoptDomain?: string | true;
  previousAdoptDomain?: string | true;
  /** DNS label claimed via `serviceDomainUpdate`, Terraform-style. */
  subdomain?: string;
  targetPort?: number;
}) => ensureServiceDomainWithList(input);

export const syncServiceDomainTargetPort = (domain: ServiceDomainRecord, targetPort: number) =>
  domain.targetPort === targetPort
    ? Effect.succeed(domain)
    : updateServiceDomainRetrying({
        projectId: domain.projectId,
        environmentId: domain.environmentId,
        serviceDomainId: domain.id,
        serviceId: domain.serviceId,
        domain: domain.domain,
        targetPort,
      }).pipe(Effect.as({ ...domain, targetPort }));

/** The Service a generated domain is on: a `Railway.Service`, or its ids. */
export type ServiceDomainService = {
  readonly serviceId: string;
  readonly projectId: string;
  readonly environmentId: string;
};

export interface ServiceDomainProps {
  /**
   * The Service the domain is on. Accepts a `Railway.Service` or its
   * `{ serviceId, projectId, environmentId }`. Changing it replaces the
   * domain.
   */
  service: ServiceDomainService | Effect.Effect<ServiceDomainService, never, Providers>;
  /**
   * The port of the Service the domain sends requests to.
   */
  targetPort: number;
  /**
   * DNS label to claim, so the URL is `https://{subdomain}.up.railway.app`
   * and known before the domain exists. The label is global across
   * Railway: a label another service holds fails the deploy.
   * @default the name Railway generates
   */
  subdomain?: string;
}

export type ServiceDomain = Resource<
  "Railway.ServiceDomain",
  ServiceDomainProps,
  {
    /** Railway service domain id. */
    domainId: string;
    /** The generated hostname (`*.up.railway.app`). */
    domain: string;
    /** Public `https://{domain}` URL. */
    url: string;
    /** The port of the Service the domain sends requests to. */
    targetPort: number | undefined;
    /** Service the domain is on. */
    serviceId: string;
    /** Project of the Service. */
    projectId: string;
    /** Environment the domain lives in. */
    environmentId: string;
  },
  never,
  Providers
>;

const resolveServiceDomainProps = (
  props: ServiceDomainProps | Effect.Effect<ServiceDomainProps, never, Providers>,
): Effect.Effect<ServiceDomainProps, never, Providers> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const service = yield* yieldDeclared(resolved.service);
    return { ...resolved, service };
  });

const ServiceDomainResource = Resource<ServiceDomain>("Railway.ServiceDomain");

/**
 * A generated `*.up.railway.app` domain on a Service, beside the one the
 * Service manages itself. Each domain sends requests to one port, so a
 * Service that listens on several ports takes one domain for each.
 *
 * @see https://docs.railway.com/networking/domains/working-with-domains
 *
 * ### A second port
 * A `Railway.Service` publishes its `port` on a domain of its own. Add a
 * `ServiceDomain` for each further port.
 *
 * **Example:** An admin port on its own domain
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "ghcr.io/acme/api:1",
 *   port: 8080,
 * });
 * const admin = yield* Railway.ServiceDomain("Admin", {
 *   service: api,
 *   targetPort: 9000,
 * });
 * // admin.url: https://….up.railway.app, sent to port 9000
 * ```
 *
 * ### A name known up front
 * `subdomain` claims the domain's first label, so its URL can be written
 * down before the deploy.
 *
 * **Example:** A claimed label
 * ```typescript
 * const admin = yield* Railway.ServiceDomain("Admin", {
 *   service: api,
 *   targetPort: 9000,
 *   subdomain: "acme-admin",
 * });
 * // admin.url: https://acme-admin.up.railway.app
 * ```
 *
 * :::caution[Changing `service` replaces the domain]
 * The old domain is deleted first so a claimed `subdomain` can move cleanly to
 * the new Service. `targetPort` and `subdomain` change in place.
 * :::
 *
 * :::caution[Existing service domains and foreign-owned Services require `--adopt`]
 * If a matching `subdomain` already exists on the Service outside Alchemy state,
 * or the target Service is owned by a foreign Railway IaC partial, deploys fail
 * with `OwnedBySomeoneElse` unless you pass `--adopt` or wrap the resource in
 * `adopt(true)`.
 * :::
 *
 * @resource
 * @product Networking
 */
export const ServiceDomain: typeof ServiceDomainResource = Object.assign(
  (id: string, props: ServiceDomainProps | Effect.Effect<ServiceDomainProps, never, Providers>) =>
    ServiceDomainResource(id, resolveServiceDomainProps(props)),
  ServiceDomainResource,
);

/** A `ServiceDomain` was given no Service to attach to. */
export class ServiceDomainTargetMissing extends Data.TaggedError(
  "Railway.ServiceDomainTargetMissing",
)<{
  message: string;
}> {}

const serviceOf = (value: unknown): ServiceDomainService | undefined => {
  const serviceId = idOf(value, "serviceId");
  const projectId = idOf(value, "projectId");
  const environmentId = idOf(value, "environmentId");
  return serviceId !== undefined && projectId !== undefined && environmentId !== undefined
    ? { serviceId, projectId, environmentId }
    : undefined;
};

const toAttributes = (
  record: ServiceDomainRecord,
  service: ServiceDomainService,
): ServiceDomain["Attributes"] => ({
  domainId: record.id,
  domain: record.domain,
  url: record.url,
  targetPort: record.targetPort,
  serviceId: service.serviceId,
  projectId: service.projectId,
  environmentId: service.environmentId,
});

/** The live domain this resource owns: the recorded id when stored, or a domain holding its label. */
const observeOwned = Effect.fn(function* (input: {
  service: ServiceDomainService;
  domainId: string | undefined;
  subdomain: string | undefined;
}) {
  const listed = yield* listServiceDomains(
    input.service.projectId,
    input.service.environmentId,
    input.service.serviceId,
  );
  if (input.domainId !== undefined) {
    return { listed, owned: listed.find((row) => row.id === input.domainId) };
  }
  const label =
    input.subdomain === undefined || input.subdomain.length === 0
      ? undefined
      : `${sanitizeRailwayName(input.subdomain)}.`;
  return {
    listed,
    owned: label === undefined ? undefined : listed.find((row) => row.domain.startsWith(label)),
  };
});

export const ServiceDomainProvider = () =>
  Provider.succeed(ServiceDomain, {
    stables: ["domainId", "serviceId", "projectId", "environmentId"],

    diff: Effect.fn(function* ({ news, output }) {
      if (news === undefined || output === undefined) return undefined;
      if (Output.isExpr(news) || !("service" in news)) {
        return { action: "replace" as const, deleteFirst: true };
      }
      const service = news.service;
      if (
        !isResolved(service) &&
        (idPending(service, "serviceId") ||
          idPending(service, "environmentId") ||
          idPending(service, "projectId"))
      ) {
        return { action: "replace" as const, deleteFirst: true };
      }
      const serviceId = idOf(service, "serviceId");
      const environmentId = idOf(service, "environmentId");
      const projectId = idOf(service, "projectId");
      if (
        (serviceId !== undefined && serviceId !== output.serviceId) ||
        (environmentId !== undefined && environmentId !== output.environmentId) ||
        (projectId !== undefined && projectId !== output.projectId)
      ) {
        return { action: "replace" as const, deleteFirst: true };
      }
      return undefined;
    }),

    read: Effect.fn(function* ({ olds, output, previous }) {
      const service = output ?? serviceOf(olds?.service);
      if (service === undefined) return undefined;
      const { owned: found } = yield* observeOwned({
        service,
        domainId: output?.domainId,
        subdomain: olds?.subdomain,
      });
      if (found === undefined) return undefined;
      const attrs = toAttributes(toRecord(found), service);
      // Railway has no ownership marker on a service domain, so an unrecorded one requires `--adopt`.
      return output !== undefined ? attrs : unownedUnlessPrevious(attrs, previous, "domainId");
    }),

    reconcile: Effect.fn(function* ({ id, fqn, news, output }) {
      const service = serviceOf(news.service) ?? output;
      if (service === undefined) {
        return yield* new ServiceDomainTargetMissing({
          message: "ServiceDomain requires a service with its project and environment",
        });
      }
      const adopt = yield* ownership.resolveAdopt(fqn);
      yield* ownership.beforeWriteToService(
        {
          environmentId: service.environmentId,
          serviceId: service.serviceId,
          resourceType: "Railway.ServiceDomain",
        },
        { adopt },
      );
      const { listed, owned } = yield* observeOwned({
        service,
        domainId: output?.domainId,
        subdomain: news.subdomain,
      });
      if (owned !== undefined && output === undefined && !adopt) {
        return yield* refuseRacedCreate(owned, {
          name: owned.domain,
          resourceType: "Railway.ServiceDomain",
          logicalId: id,
        });
      }
      // Ensure and sync: `null` creates a domain rather than taking the
      // Service's own; the label and the port are then set in place.
      const record = yield* ensureServiceDomainWithList(
        {
          ...service,
          domainId: owned?.id ?? null,
          subdomain: news.subdomain,
          targetPort: news.targetPort,
        },
        listed,
      );
      return toAttributes(record, service);
    }),

    delete: Effect.fn(function* ({ output, force }) {
      yield* ownership.beforeWriteToService(
        {
          environmentId: output.environmentId,
          serviceId: output.serviceId,
          resourceType: "Railway.ServiceDomain",
        },
        { adopt: true, force },
      );
      yield* deleteOwnedServiceDomain({
        projectId: output.projectId,
        environmentId: output.environmentId,
        serviceId: output.serviceId,
        domainId: output.domainId,
        domain: output.domain,
      });
    }),
  });

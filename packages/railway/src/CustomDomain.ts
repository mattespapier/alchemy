import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import { Railway, type CustomDomain as RailwayCustomDomain } from "@distilled.cloud/railway";
import { unownedUnlessPrevious } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import { yieldDeclared } from "alchemy/Util/effect";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import {
  deleteResendingOnGatewayError,
  waitUntilDeleted,
  idPending,
  placementPending,
  environmentIdOf,
  idOf,
  projectIdOf,
} from "./GraphQL.ts";
import { deleteDomainRetrying } from "./internal/domainDelete.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { refuseRacedCreate } from "./internal/racedCreate.ts";
import { listLiveProjectServices } from "./internal/serviceQueries.ts";
import { listInOwnedProjects } from "./Project.ts";
import type { Providers } from "./Providers.ts";
import { retryDeleteOnShortRateLimit, withEnvironmentConfigLock } from "./transient.ts";

const domainFields = <E>(domain: Query<RailwayCustomDomain, E>) => ({
  id: domain.id,
  domain: domain.domain,
  serviceId: domain.serviceId,
  environmentId: domain.environmentId,
  projectId: domain.projectId,
  targetPort: domain.targetPort,
  deletedAt: domain.deletedAt,
  syncStatus: domain.syncStatus,
  status: {
    verified: domain.status.verified,
    certificateStatus: domain.status.certificateStatus,
    certificateErrorMessage: domain.status.certificateErrorMessage,
    verificationDnsHost: domain.status.verificationDnsHost,
    verificationToken: domain.status.verificationToken,
    dnsRecords: domain.status.dnsRecords.pipe(
      Query.map((record) => ({
        fqdn: record.fqdn,
        zone: record.zone,
        recordType: record.recordType,
        requiredValue: record.requiredValue,
      })),
    ),
  },
});
type CloudDomain = UnwrapPlan<ReturnType<typeof domainFields>>;

const readCustomDomain = Query.fn((id: string, projectId: string) =>
  domainFields(Railway.customDomain({ id, projectId })),
);

const readCustomDomains = Query.fn((projectId: string, environmentId: string, serviceId: string) =>
  Railway.domains({ environmentId, projectId, serviceId }).customDomains.pipe(
    Query.map(domainFields),
  ),
);

const customDomainAvailable = Query.fn((domain: string) => {
  const result = Railway.customDomainAvailable({ domain });
  return { available: result.available, message: result.message };
});

const customDomainCreate = Query.fn(
  (input: {
    domain: string;
    environmentId: string;
    projectId: string;
    serviceId: string;
    targetPort?: number;
  }) => domainFields(Railway.customDomainCreate({ input })),
);

const customDomainUpdate = Query.fn(
  (input: { environmentId: string; id: string; targetPort: number | null }) =>
    Railway.customDomainUpdate(input),
);

const customDomainDelete = retryDeleteOnShortRateLimit(
  Query.fn((id: string) => Railway.customDomainDelete({ id })),
);

/**
 * A DNS record Railway requires for a custom domain.
 */
export interface CustomDomainDnsRecord {
  /** Fully qualified record name, e.g. `www.example.com`. */
  name: string;
  /** Record type. */
  type: "A" | "CNAME" | "TXT";
  /** Value Railway expects, e.g. the `*.up.railway.app` CNAME target. */
  value: string;
}

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Service(...)` and `Service(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

/**
 * Parent Service identity. A `Railway.Service` resource satisfies this
 * via `serviceId`. Tests may pass a `{ serviceId }` stub created out of
 * band. `projectId` is optional when the environment carries it (a
 * `Railway.Project`).
 */
export type CustomDomainService = { readonly serviceId: string; readonly projectId?: string };

/**
 * Environment identity a custom domain is created in. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`,
 * or an `{ environmentId }` stub.
 */
export type CustomDomainEnvironment = {
  readonly environmentId: string;
  readonly projectId?: string;
};

export interface CustomDomainProps {
  /**
   * Parent Railway Service. Accepts a `Railway.Service` resource or a
   * `{ serviceId }` stub. Changing the Service replaces the CustomDomain.
   */
  service: Ref<CustomDomainService>;
  /**
   * Environment to attach the hostname in. Accepts a `Railway.Project`
   * (primary environment), a `Railway.Environment`, or `{ environmentId }`.
   * Changing it replaces the CustomDomain.
   */
  environment: Ref<CustomDomainEnvironment>;
  /**
   * User hostname (`www.example.com`). Identity of the resource.
   * Changing it replaces the CustomDomain.
   */
  domain: string;
  /**
   * Service port Railway's edge should target. Updates in place via
   * `customDomainUpdate`. Omit to let Railway pick the service's public
   * port; removing it clears a port set before.
   */
  targetPort?: number;
}

export type CustomDomain = Resource<
  "Railway.CustomDomain",
  CustomDomainProps,
  {
    /** Railway custom domain id. */
    customDomainId: string;
    /** User hostname. */
    domain: string;
    /** Parent Railway service id. */
    serviceId: string;
    /** Parent Railway project id. */
    projectId: string;
    /** Environment the hostname is attached in. */
    environmentId: string;
    /** Observed target port, if set. */
    targetPort: number | undefined;
    /** Whether DNS ownership has been verified. */
    verified: boolean | undefined;
    /** ACME certificate issuance status, if the API returned one. */
    certificateStatus: string | undefined;
    /** Human-readable ACME error, if issuance failed. */
    certificateErrorMessage: string | undefined;
    /** DNS host Railway expects for the verification TXT record. */
    verificationDnsHost: string | undefined;
    /** DNS token Railway expects for the verification TXT record. */
    verificationToken: string | undefined;
    /**
     * Every record Railway requires for the hostname, with fully qualified
     * names: the routing `CNAME` (or `A`), any ACME challenge `CNAME`, and
     * the ownership verification `TXT`. Publish them with a DNS adapter
     * (see [DNS Adapters](/infrastructure-as-code/dns-adapters)).
     */
    dnsRecords: CustomDomainDnsRecord[];
    /** Observed sync status; settled (not `CREATING` or `UPDATING`) once a deploy returns. */
    syncStatus: string | undefined;
    /** `https://{domain}`. */
    url: string;
  },
  never,
  Providers
>;

const resolveCustomDomainProps = (
  props: CustomDomainProps | Effect.Effect<CustomDomainProps, never, Providers>,
): Effect.Effect<CustomDomainProps, never, Providers> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const service = yield* yieldDeclared(resolved.service);
    const environment = yield* yieldDeclared(resolved.environment);
    return { ...resolved, service, environment };
  });

const CustomDomainResource = Resource<CustomDomain>("Railway.CustomDomain");

/**
 * A Railway.CustomDomain is a user hostname on a {@link CustomDomainService}.
 * Railway issues a Let's Encrypt certificate once DNS is verified.
 *
 * @see https://docs.railway.com/guides/public-networking
 *
 * ### Attach a hostname
 * Pass the parent Service, the environment id, and the hostname. Yield the
 * CustomDomain next to the Service. Publish the records listed in
 * `dnsRecords` (the routing `CNAME` and the `verificationDnsHost` /
 * `verificationToken` TXT) at your DNS host.
 *
 * **Example:** Basic CustomDomain
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 * });
 * const www = yield* Railway.CustomDomain("Www", {
 *   service: api,
 *   environment: site,
 *   domain: "www.example.com",
 * });
 * ```
 *
 * A hostname already on the service but not in this stage's state is taken
 * over only with `--adopt` (or `adopt(true)`), because destroy would delete it.
 * A hostname another service holds in any project, or a Railway-reserved
 * domain, fails immediately with `Railway.CustomDomainUnavailable`.
 *
 * :::caution[Changing `domain`, `service`, or `environment` replaces the CustomDomain]
 * A new `domain` is created before the old one is deleted. A new `service` or
 * `environment` deletes the old attachment first, so the hostname is down
 * until Railway attaches it again and issues its certificate.
 * :::
 *
 * ### Target port
 * `targetPort` is optional and updates in place. Railway's edge forwards
 * HTTPS on 443 to this port on the Service.
 *
 * **Example:** Explicit target port
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const api = yield* Railway.Service("Api", {
 *   project: site,
 *   image: "hashicorp/http-echo",
 * });
 * const www = yield* Railway.CustomDomain("Www", {
 *   service: api,
 *   environment: site,
 *   domain: "www.example.com",
 *   targetPort: 8080,
 * });
 * ```
 *
 * ### Module-scope declarations
 * Declare the CustomDomain once. Resource-valued props accept the resource
 * or an Effect producing it.
 *
 * **Example:** Module-scope CustomDomain
 * ```typescript
 * // src/domain.ts
 * import * as Railway from "@alchemy.run/railway";
 * import { Api } from "./api.ts";
 * import { Site } from "./project.ts";
 *
 * export const Www = Railway.CustomDomain("Www", {
 *   service: Api,
 *   environment: Site,
 *   domain: "www.example.com",
 * });
 * ```
 *
 * :::caution[Foreign-owned Services require `--adopt`]
 * Targeting a Service owned by another Railway IaC partial fails with
 * `OwnedBySomeoneElse` unless you pass `--adopt` or wrap the CustomDomain in
 * `adopt(true)`.
 * :::
 *
 * @resource
 * @product Networking
 */
export const CustomDomain: typeof CustomDomainResource = Object.assign(
  (id: string, props: CustomDomainProps | Effect.Effect<CustomDomainProps, never, Providers>) =>
    CustomDomainResource(id, resolveCustomDomainProps(props)),
  CustomDomainResource,
);

export class CustomDomainNotCreated extends Data.TaggedError("Railway.CustomDomainNotCreated")<{
  domain: string;
  serviceId: string;
}> {
  override get message(): string {
    return `Railway custom domain "${this.domain}" for service ${this.serviceId} was not created: Railway did not return it after creating it.`;
  }
}

/** `domain` or the environment id is empty. Nothing was written. */
export class CustomDomainInputMissing extends Data.TaggedError("Railway.CustomDomainInputMissing")<{
  domain: string;
  serviceId: string;
  /** The missing input. */
  missing: "domain" | "environment";
}> {
  override get message(): string {
    return this.missing === "domain"
      ? `Railway custom domain for service ${this.serviceId} needs a non-empty domain.`
      : `Railway custom domain "${this.domain}" for service ${this.serviceId} needs an environment.`;
  }
}

export class CustomDomainServiceMissing extends Data.TaggedError(
  "Railway.CustomDomainServiceMissing",
)<{ domain: string }> {
  override get message(): string {
    return `Railway custom domain "${this.domain}" needs a service with a project, and none was given.`;
  }
}

/** A custom domain Railway still reported `CREATING` or `UPDATING` after the wait (about 65 s). */
export class CustomDomainNotSettled extends Data.TaggedError("Railway.CustomDomainNotSettled")<{
  domain: string;
  syncStatus: string | undefined;
}> {
  override get message(): string {
    return `Railway custom domain "${this.domain}" has not settled yet (sync status ${this.syncStatus ?? "unknown"}).`;
  }
}

/**
 * `customDomainAvailable` reported the hostname unavailable before creation
 * (for example, held by another Railway service or reserved by Railway).
 */
export class CustomDomainUnavailable extends Data.TaggedError("Railway.CustomDomainUnavailable")<{
  domain: string;
  serviceId: string;
  reason: string;
}> {
  override get message(): string {
    return `Railway custom domain "${this.domain}" cannot be attached to service ${this.serviceId}: ${this.reason}`;
  }
}

const isDeleted = (domain: CloudDomain | undefined) =>
  domain === undefined || domain.deletedAt != null || domain.syncStatus === "DELETED";

const isGone = (domain: CloudDomain | undefined) =>
  isDeleted(domain) || domain?.syncStatus === "DELETING";

const RECORD_TYPES = {
  DNS_RECORD_TYPE_A: "A",
  DNS_RECORD_TYPE_CNAME: "CNAME",
  DNS_RECORD_TYPE_TXT: "TXT",
} as const satisfies Record<string, CustomDomainDnsRecord["type"]>;

const trimDot = (name: string) => name.replace(/\.$/, "");

/** Qualify a (possibly zone-relative) host label with its zone. */
const qualify = (host: string, zone: string | undefined) => {
  const name = trimDot(host);
  if (zone === undefined || zone.length === 0) return name;
  const apex = trimDot(zone);
  if (name === "@" || name === "") return apex;
  const lower = name.toLowerCase();
  const lowerApex = apex.toLowerCase();
  return lower === lowerApex || lower.endsWith(`.${lowerApex}`) ? name : `${name}.${apex}`;
};

const toDnsRecords = (
  status:
    | {
        verificationDnsHost?: string | null;
        verificationToken?: string | null;
        dnsRecords?: ReadonlyArray<{
          fqdn: string;
          zone: string;
          recordType: string;
          requiredValue: string;
        }>;
      }
    | undefined,
): CustomDomainDnsRecord[] => {
  const observed = status?.dnsRecords ?? [];
  const records: CustomDomainDnsRecord[] = [];
  for (const record of observed) {
    // NS / unspecified records are not publishable by a DNS adapter.
    const type = (RECORD_TYPES as Record<string, CustomDomainDnsRecord["type"] | undefined>)[
      record.recordType
    ];
    if (type === undefined || record.requiredValue.length === 0) continue;
    records.push({
      name: qualify(record.fqdn, record.zone),
      type,
      value: record.requiredValue,
    });
  }
  const host = status?.verificationDnsHost ?? undefined;
  const token = status?.verificationToken ?? undefined;
  if (host !== undefined && host.length > 0 && token !== undefined) {
    const name = qualify(host, observed[0]?.zone);
    const listed = records.some(
      (record) => record.type === "TXT" && record.name.toLowerCase() === name.toLowerCase(),
    );
    if (!listed) records.push({ name, type: "TXT", value: token });
  }
  return records;
};

const toAttrs = (
  domain: CloudDomain,
  fallback?: { projectId?: string; environmentId?: string },
): CustomDomain["Attributes"] => {
  const status = domain.status;
  const name = domain.domain;
  return {
    customDomainId: domain.id,
    domain: name,
    serviceId: domain.serviceId,
    projectId: domain.projectId ?? fallback?.projectId ?? "",
    environmentId: domain.environmentId || fallback?.environmentId || "",
    targetPort: domain.targetPort ?? undefined,
    verified: status.verified,
    certificateStatus: status.certificateStatus,
    certificateErrorMessage: status.certificateErrorMessage ?? undefined,
    verificationDnsHost: status.verificationDnsHost ?? undefined,
    verificationToken: status.verificationToken ?? undefined,
    dnsRecords: toDnsRecords(status),
    syncStatus: domain.syncStatus,
    url: `https://${name}`,
  };
};

const getRawById = (customDomainId: string, projectId: string) =>
  readCustomDomain(customDomainId, projectId).pipe(
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const getById = (customDomainId: string, projectId: string) =>
  getRawById(customDomainId, projectId).pipe(
    Effect.map((domain) => (isGone(domain) ? undefined : domain)),
  );

const listServiceDomains = (projectId: string, environmentId: string, serviceId: string) =>
  readCustomDomains(projectId, environmentId, serviceId).pipe(
    Effect.map((customDomains) => customDomains.filter((domain) => !isGone(domain))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as ReadonlyArray<CloudDomain>)),
  );

const findByDomain = (
  projectId: string,
  environmentId: string,
  serviceId: string,
  domain: string,
) =>
  listServiceDomains(projectId, environmentId, serviceId).pipe(
    Effect.map((domains) =>
      domains.find((item) => item.domain.toLowerCase() === domain.toLowerCase()),
    ),
  );

const observe = Effect.fn(function* (input: {
  customDomainId?: string;
  projectId: string;
  environmentId: string;
  serviceId: string;
  domain: string;
}) {
  if (
    input.customDomainId !== undefined &&
    input.customDomainId.length > 0 &&
    input.projectId.length > 0
  ) {
    return yield* getById(input.customDomainId, input.projectId);
  }
  const listed = yield* findByDomain(
    input.projectId,
    input.environmentId,
    input.serviceId,
    input.domain,
  );
  if (listed === undefined) return undefined;
  if (listed.projectId !== null && listed.projectId.length > 0) {
    const full = yield* getById(listed.id, listed.projectId);
    if (full !== undefined) return full;
  }
  return listed;
});

const isSettled = (domain: CloudDomain | undefined): boolean =>
  domain !== undefined &&
  !isGone(domain) &&
  domain.syncStatus !== "CREATING" &&
  domain.syncStatus !== "UPDATING";

const domainSettleSchedule = Schedule.min([
  Schedule.exponential("2 seconds", 1.5),
  Schedule.spaced("5 seconds"),
]);

const waitUntilSettled = (domain: CloudDomain, projectId: string) =>
  isSettled(domain)
    ? Effect.succeed(domain)
    : getById(domain.id, projectId).pipe(
        Effect.repeat({ schedule: domainSettleSchedule, until: isSettled, times: 14 }),
        Effect.flatMap((found) =>
          found !== undefined && isSettled(found)
            ? Effect.succeed(found)
            : Effect.fail(
                new CustomDomainNotSettled({
                  domain: domain.domain,
                  syncStatus: found?.syncStatus ?? domain.syncStatus,
                }),
              ),
        ),
      );

const domainGone = (customDomainId: string, projectId: string) =>
  getRawById(customDomainId, projectId).pipe(Effect.map(isDeleted));

const domainDeletingOrGone = (customDomainId: string, projectId: string) =>
  getRawById(customDomainId, projectId).pipe(Effect.map(isGone));

const deleteCustomDomainChecked = (input: { customDomainId: string; projectId: string }) =>
  deleteDomainRetrying({
    send: customDomainDelete(input.customDomainId).pipe(
      Effect.catchTag("RailwayNotFound", () => Effect.void),
      Effect.asVoid,
    ),
    isAbsent: domainDeletingOrGone(input.customDomainId, input.projectId),
    // A domain still verifying or issuing its certificate refuses deletion
    // with "an operation is already in progress".
    inProgressRetries: { times: 20, delay: "3 seconds" },
  });

const waitUntilGone = (customDomainId: string, projectId: string) =>
  waitUntilDeleted("CustomDomain", customDomainId, domainGone(customDomainId, projectId), 10);

export const CustomDomainProvider = () =>
  Provider.succeed(CustomDomain, {
    stables: ["customDomainId", "serviceId", "projectId", "environmentId", "domain"],
    nuke: {
      dependsOn: [
        "Railway.Service",
        "Railway.Function",
        "Railway.Postgres",
        "Railway.MySQL",
        "Railway.Redis",
        "Railway.Mongo",
        "Railway.Template",
        "Railway.Environment",
        "Railway.Project",
      ],
    },

    list: () =>
      listInOwnedProjects("service", ({ project, environmentIds, owns }) =>
        Effect.gen(function* () {
          const live = yield* listLiveProjectServices(project.projectId);
          const services = live.filter((service) => owns("service", service));
          const nested = yield* Effect.forEach(services, (service) =>
            Effect.forEach(
              environmentIds.filter((environmentId) => owns("service", service, environmentId)),
              (environmentId) =>
                listServiceDomains(project.projectId, environmentId, service.id).pipe(
                  Effect.map((domains) =>
                    domains.map((domain) =>
                      toAttrs(domain, { projectId: project.projectId, environmentId }),
                    ),
                  ),
                ),
            ).pipe(Effect.map((rows) => rows.flat())),
          );
          return nested.flat();
        }),
      ),

    diff: Effect.fn(function* ({ news, output }) {
      if (news === undefined || output === undefined) return undefined;
      const service = "service" in news ? news.service : undefined;
      const environment = "environment" in news ? news.environment : undefined;
      if (idPending(service, "serviceId") || placementPending(news)) {
        return { action: "replace" as const, deleteFirst: true };
      }
      const serviceId = idOf(service, "serviceId");
      const serviceChanged = serviceId !== undefined && serviceId !== output.serviceId;
      const environmentId = environmentIdOf(environment);
      const environmentChanged =
        environmentId !== undefined && environmentId !== output.environmentId;
      const domain = "domain" in news ? news.domain : undefined;
      const domainUnknown = domain === undefined || Effect.isEffect(domain) || !isResolved(domain);
      const domainKnownDifferent =
        !domainUnknown && domain.toLowerCase() !== output.domain.toLowerCase();
      if (serviceChanged || environmentChanged || domainUnknown || domainKnownDifferent) {
        return { action: "replace" as const, deleteFirst: !domainKnownDifferent };
      }
      return undefined;
    }),

    read: Effect.fn(function* ({ olds, output, previous }) {
      const serviceId = output?.serviceId ?? idOf(olds?.service, "serviceId") ?? "";
      const projectId =
        output?.projectId ?? projectIdOf(olds?.service) ?? projectIdOf(olds?.environment) ?? "";
      const environmentId = output?.environmentId ?? environmentIdOf(olds?.environment) ?? "";
      const domain = output?.domain ?? olds?.domain;
      if (
        serviceId.length === 0 ||
        projectId.length === 0 ||
        environmentId.length === 0 ||
        domain === undefined ||
        domain.length === 0
      ) {
        return undefined;
      }
      const found = yield* observe({
        customDomainId: output?.customDomainId,
        projectId,
        environmentId,
        serviceId,
        domain,
      });
      if (found === undefined) return undefined;
      const attrs = toAttrs(found, { projectId, environmentId });
      // Railway has no ownership marker on a custom domain, so an unrecorded one is
      // taken over only with `--adopt`.
      return output?.customDomainId === found.id
        ? attrs
        : unownedUnlessPrevious(attrs, previous, "customDomainId");
    }),

    reconcile: Effect.fn(function* ({ id, fqn, news, output }) {
      const props = news;
      const serviceId = idOf(props.service, "serviceId") ?? output?.serviceId ?? "";
      const projectId =
        projectIdOf(props.service) ?? projectIdOf(props.environment) ?? output?.projectId ?? "";
      const environmentId = environmentIdOf(props.environment) ?? output?.environmentId ?? "";
      const domain = props.domain;
      if (serviceId.length === 0 || projectId.length === 0) {
        return yield* new CustomDomainServiceMissing({ domain });
      }
      if (domain.length === 0 || environmentId.length === 0) {
        return yield* new CustomDomainInputMissing({
          domain,
          serviceId,
          missing: domain.length === 0 ? "domain" : "environment",
        });
      }
      const adopt = yield* ownership.resolveAdopt(fqn);
      yield* ownership.beforeWriteToService(
        { environmentId, serviceId, resourceType: "Railway.CustomDomain" },
        { adopt },
      );

      let current = yield* observe({
        customDomainId: output?.customDomainId,
        projectId,
        environmentId,
        serviceId,
        domain,
      });
      if (
        current !== undefined &&
        (output?.customDomainId === undefined || output.customDomainId.length === 0) &&
        !adopt
      ) {
        return yield* refuseRacedCreate(current, {
          name: domain,
          resourceType: "Railway.CustomDomain",
          logicalId: id,
        });
      }

      let createdId: string | undefined;
      return yield* Effect.gen(function* () {
        if (current === undefined) {
          const attempts = yield* Ref.make(0);
          const ensureDomain = Effect.gen(function* () {
            // A previous attempt may have created the hostname before its response failed.
            const attempt = yield* Ref.getAndUpdate(attempts, (count) => count + 1);
            const observed =
              attempt > 0
                ? yield* observe({ projectId, environmentId, serviceId, domain })
                : undefined;
            if (observed !== undefined) {
              createdId = observed.id;
              return observed;
            }
            const availability = yield* customDomainAvailable(domain);
            if (!availability.available) {
              return yield* new CustomDomainUnavailable({
                domain,
                serviceId,
                reason: availability.message,
              });
            }
            return yield* customDomainCreate({
              domain,
              environmentId,
              projectId,
              serviceId,
              ...(props.targetPort !== undefined ? { targetPort: props.targetPort } : {}),
            }).pipe(
              Effect.tap((created) =>
                Effect.sync(() => {
                  createdId = created.id;
                }),
              ),
              Effect.catchTags({
                RailwayCustomDomainCreateFailed: (failure) =>
                  observe({ projectId, environmentId, serviceId, domain }).pipe(
                    Effect.flatMap(
                      Effect.fnUntraced(function* (found) {
                        if (found === undefined) return yield* failure;
                        createdId = found.id;
                        return found;
                      }),
                    ),
                  ),
                RailwayValidationError: (failure) =>
                  observe({ projectId, environmentId, serviceId, domain }).pipe(
                    Effect.flatMap(
                      Effect.fnUntraced(function* (found) {
                        if (found === undefined) return yield* failure;
                        if (adopt) return found;
                        return yield* refuseRacedCreate(found, {
                          name: domain,
                          resourceType: "Railway.CustomDomain",
                          logicalId: id,
                        });
                      }),
                    ),
                  ),
              }),
            );
          });
          current = yield* withEnvironmentConfigLock(environmentId, ensureDomain).pipe(
            Effect.retry({
              while: (error) => error._tag === "RailwayCustomDomainCreateFailed",
              times: 2,
              schedule: Schedule.spaced("2 seconds"),
            }),
          );
        }

        if (current === undefined || isGone(current)) {
          return yield* new CustomDomainNotCreated({ domain, serviceId });
        }

        const observedPort = current.targetPort ?? null;
        const desiredPort = props.targetPort ?? null;
        if (desiredPort !== observedPort) {
          yield* customDomainUpdate({
            environmentId: current.environmentId,
            id: current.id,
            targetPort: desiredPort,
          });
          current = (yield* getById(current.id, current.projectId ?? projectId)) ?? current;
        }

        current = yield* waitUntilSettled(current, current.projectId ?? projectId);

        return toAttrs(current, { projectId, environmentId });
      }).pipe(
        Effect.onExit((exit) => {
          const orphanId = createdId;
          return Exit.isSuccess(exit) || orphanId === undefined
            ? Effect.void
            : Effect.uninterruptible(
                deleteCustomDomainChecked({
                  customDomainId: orphanId,
                  projectId,
                }).pipe(
                  Effect.andThen(waitUntilGone(orphanId, projectId)),
                  Effect.catchCause((cause) =>
                    Effect.logWarning(
                      `Failed to roll back orphan Railway custom domain ${orphanId}`,
                      cause,
                    ),
                  ),
                ),
              );
        }),
      );
    }),

    delete: Effect.fn(function* ({ output, force }) {
      const customDomainId = output.customDomainId;
      const projectId = output.projectId;
      if (customDomainId.length === 0) return;
      yield* ownership.beforeWriteToService(
        {
          environmentId: output.environmentId,
          serviceId: output.serviceId,
          resourceType: "Railway.CustomDomain",
        },
        { adopt: true, force },
      );
      const observed = yield* getRawById(customDomainId, projectId);
      if (isDeleted(observed)) return;
      if (!isGone(observed)) {
        const send = deleteCustomDomainChecked({
          customDomainId,
          projectId,
        });
        yield* deleteResendingOnGatewayError(send, domainDeletingOrGone(customDomainId, projectId));
      }
      yield* waitUntilGone(customDomainId, projectId);
    }),
  });

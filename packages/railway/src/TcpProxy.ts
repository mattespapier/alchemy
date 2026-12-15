import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import { Railway, type TCPProxy } from "@distilled.cloud/railway";
import { unownedUnlessPrevious } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import { yieldDeclared } from "alchemy/Util/effect";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Schedule from "effect/Schedule";
import {
  createTcpProxy,
  deleteResendingOnGatewayError,
  waitUntilDeleted,
  idPending,
  placementPending,
  environmentIdOf,
  idOf,
  deleteProxy,
} from "./GraphQL.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { listLiveProjectServices } from "./internal/serviceQueries.ts";
import { listInOwnedProjects } from "./Project.ts";
import type { Providers } from "./Providers.ts";

const proxyFields = <E>(proxy: Query<TCPProxy, E>) => ({
  id: proxy.id,
  applicationPort: proxy.applicationPort,
  deletedAt: proxy.deletedAt,
  syncStatus: proxy.syncStatus,
  domain: proxy.domain,
  proxyPort: proxy.proxyPort,
  serviceId: proxy.serviceId,
  environmentId: proxy.environmentId,
});
type CloudProxy = UnwrapPlan<ReturnType<typeof proxyFields>>;

const readTcpProxies = Query.fn((environmentId: string, serviceId: string) =>
  Railway.tcpProxies({ environmentId, serviceId }).pipe(Query.map(proxyFields)),
);

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Service(...)` and `Service(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

/**
 * Service identity a TCP proxy attaches to. Accepts a `Railway.Service`,
 * `Railway.Postgres`, `Railway.MySQL`, `Railway.Mongo`, `Railway.Redis`,
 * or a `{ serviceId }` stub.
 */
export type TcpProxyService = { readonly serviceId: string };

/**
 * Environment identity a TCP proxy is created in. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`, or
 * an `{ environmentId }` stub.
 */
export type TcpProxyEnvironment = { readonly environmentId: string };

export interface TcpProxyProps {
  /**
   * Service to expose. Accepts a `Railway.Service`, `Railway.MySQL`,
   * `Railway.Mongo`, or `{ serviceId }`. Set exactly one of `service`,
   * `postgres` and `redis`. Changing it replaces the proxy.
   */
  service?: Ref<TcpProxyService>;
  /**
   * Postgres service to expose. Same identity as `service`. Changing it
   * replaces the proxy.
   */
  postgres?: Ref<TcpProxyService>;
  /**
   * Redis service to expose. Same identity as `service`. Changing it
   * replaces the proxy.
   */
  redis?: Ref<TcpProxyService>;
  /**
   * Environment the proxy is created in. Accepts a `Railway.Project`
   * (primary environment), a `Railway.Environment`, or `{ environmentId }`.
   * Changing it replaces the proxy.
   */
  environment: Ref<TcpProxyEnvironment>;
  /**
   * Internal application port to proxy to (for example `5432` for
   * Postgres, `6379` for Redis). Changing it replaces the proxy.
   */
  applicationPort: number;
}

export type TcpProxy = Resource<
  "Railway.TcpProxy",
  TcpProxyProps,
  {
    /** Railway TCP proxy id. */
    id: string;
    /** Public proxy hostname (`*.proxy.rlwy.net`). */
    domain: string;
    /** Public proxy port. Pair with `domain` to reach the service. */
    proxyPort: number;
    /** Internal application port being proxied. */
    applicationPort: number;
    /** Service the proxy is attached to. */
    serviceId: string;
    /** Environment the proxy lives in. */
    environmentId: string;
    /** Observed Railway sync status; `ACTIVE` once a deploy returns. */
    syncStatus: string;
  },
  never,
  Providers
>;

const resolveTcpProxyProps = (
  props: TcpProxyProps | Effect.Effect<TcpProxyProps, never, Providers>,
): Effect.Effect<TcpProxyProps, never, Providers> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const service =
      resolved.service === undefined ? undefined : yield* yieldDeclared(resolved.service);
    const postgres =
      resolved.postgres === undefined ? undefined : yield* yieldDeclared(resolved.postgres);
    const redis = resolved.redis === undefined ? undefined : yield* yieldDeclared(resolved.redis);
    const environment = yield* yieldDeclared(resolved.environment);
    return {
      ...resolved,
      ...(service === undefined ? {} : { service }),
      ...(postgres === undefined ? {} : { postgres }),
      ...(redis === undefined ? {} : { redis }),
      environment,
    };
  });

const TcpProxyResource = Resource<TcpProxy>("Railway.TcpProxy");

/**
 * A Railway.TcpProxy exposes a service over public TCP. Identity is the
 * Railway proxy id. There is no in-place update — changing `service`,
 * `postgres`, `redis`, `environment`, or `applicationPort` replaces the
 * proxy.
 *
 * Use it to reach a service from outside Railway's private network, such as
 * a laptop or CI.
 *
 * @see https://docs.railway.com/networking/tcp-proxy
 *
 * ### Postgres
 * A Postgres with `public: true` already has its own proxy on `5432`, so add
 * a TcpProxy only to a private one. A port another proxy already serves is
 * refused at plan with `OwnedBySomeoneElse` (`adopt(true)` takes that proxy
 * over), or with `TcpProxyPortManaged` when the proxy appears after the plan.
 * `domain` and `proxyPort` are the public endpoint (`{domain}:{proxyPort}`).
 *
 * **Example:** Public TCP for Postgres
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const db = yield* Railway.Postgres("Db", { project: site, public: false });
 * const proxy = yield* Railway.TcpProxy("DbProxy", {
 *   postgres: db,
 *   environment: site,
 *   applicationPort: 5432,
 * });
 * ```
 *
 * :::caution[Changing `applicationPort` replaces the proxy]
 * The new proxy gets a new `domain` and `proxyPort`, and the old one is
 * deleted after it.
 * :::
 *
 * ### Redis
 * Same shape on `6379`.
 *
 * **Example:** Public TCP for Redis
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const cache = yield* Railway.Redis("Cache", { project: site });
 * const proxy = yield* Railway.TcpProxy("CacheProxy", {
 *   redis: cache,
 *   environment: site,
 *   applicationPort: 6379,
 * });
 * ```
 *
 * ### Any service
 * Pass a `Railway.Service` or a `{ serviceId }` stub.
 *
 * **Example:** Stub service id
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const proxy = yield* Railway.TcpProxy("ApiProxy", {
 *   service: { serviceId: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee" },
 *   environment: site,
 *   applicationPort: 8080,
 * });
 * ```
 *
 * :::caution[Changing `service` or `environment` replaces the proxy]
 * The proxy is created on the new service/environment. The old proxy is
 * deleted. The new proxy gets a new `domain` and `proxyPort`.
 * :::
 *
 * ### Module-scope declarations
 * Resource-valued props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope Project and proxy
 * ```typescript
 * // src/db.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Db = Railway.Postgres("Db", { project: Site, public: false });
 * export const DbProxy = Railway.TcpProxy("DbProxy", {
 *   postgres: Db,
 *   environment: Site,
 *   applicationPort: 5432,
 * });
 * ```
 *
 * :::caution[Foreign-owned Services require `--adopt`]
 * Targeting a Service owned by another Railway IaC partial fails with
 * `OwnedBySomeoneElse` unless you pass `--adopt` or wrap the TcpProxy in
 * `adopt(true)`.
 * :::
 *
 * @resource
 * @product Networking
 */
export const TcpProxy: typeof TcpProxyResource = Object.assign(
  (id: string, props: TcpProxyProps | Effect.Effect<TcpProxyProps, never, Providers>) =>
    TcpProxyResource(id, resolveTcpProxyProps(props)),
  TcpProxyResource,
);

export class TcpProxyNotCreated extends Data.TaggedError("Railway.TcpProxyNotCreated")<{
  serviceId: string;
  environmentId: string;
  applicationPort: number;
}> {
  override get message(): string {
    return `Railway did not return a TCP proxy on port ${this.applicationPort} for service ${this.serviceId} in environment ${this.environmentId} after creating it.`;
  }
}

/** `applicationPort` is not a whole number from 1 to 65535. Nothing was written. */
export class TcpProxyInvalidPort extends Data.TaggedError("Railway.TcpProxyInvalidPort")<{
  serviceId: string;
  environmentId: string;
  /** The port that was passed. */
  applicationPort: number;
}> {
  override get message(): string {
    return `Railway TCP proxy for service ${this.serviceId} in environment ${this.environmentId} needs an application port from 1 to 65535, got ${this.applicationPort}.`;
  }
}

/** More than one of `service`, `postgres` and `redis` was set. Nothing was written. */
export class TcpProxyTargetConflict extends Data.TaggedError("Railway.TcpProxyTargetConflict")<{
  /** The target props that were set. */
  targets: ReadonlyArray<"service" | "postgres" | "redis">;
}> {
  override get message(): string {
    return `TcpProxy takes exactly one of service, postgres or redis, got ${this.targets.join(", ")}.`;
  }
}

export class TcpProxyTargetMissing extends Data.TaggedError("Railway.TcpProxyTargetMissing")<{
  message: string;
}> {}

/** A TCP proxy Railway did not report ACTIVE within the wait (about 30 s). */
export class TcpProxyNotActive extends Data.TaggedError("Railway.TcpProxyNotActive")<{
  /** Railway TCP proxy id. */
  id: string;
  /** Last sync status Railway reported, if the proxy was listed. */
  syncStatus: string | undefined;
}> {
  override get message(): string {
    return `Railway TCP proxy ${this.id} is not active yet (sync status ${this.syncStatus ?? "unknown"}).`;
  }
}

/**
 * The port already has a TCP proxy this TcpProxy did not create, often a
 * database's `public` endpoint. Alchemy refuses to take it over unless
 * `--adopt` or `adopt(true)` is set.
 */
export class TcpProxyPortManaged extends Data.TaggedError("Railway.TcpProxyPortManaged")<{
  /** Service the proxy is on. */
  serviceId: string;
  /** Application port the proxy forwards to. */
  applicationPort: number;
  /** Id of the proxy already on the port. */
  proxyId: string;
}> {
  override get message(): string {
    return `Port ${this.applicationPort} of service ${this.serviceId} already has a TCP proxy (${this.proxyId}) that this TcpProxy did not create. A Postgres, MySQL, Mongo, or Redis with \`public: true\` manages its own proxy: use its public endpoint, or leave \`public\` unset before adding a TcpProxy.`;
  }
}

const isDeleted = (proxy: CloudProxy | undefined) =>
  proxy === undefined || proxy.deletedAt != null || proxy.syncStatus === "DELETED";

const isGone = (proxy: CloudProxy | undefined) =>
  isDeleted(proxy) || proxy?.syncStatus === "DELETING";

const normalizeDomain = (domain: string) => domain.replace(/\.+$/, "");

const toAttrs = (proxy: CloudProxy): TcpProxy["Attributes"] => ({
  id: proxy.id,
  domain: normalizeDomain(proxy.domain),
  proxyPort: proxy.proxyPort,
  applicationPort: proxy.applicationPort,
  serviceId: proxy.serviceId,
  environmentId: proxy.environmentId,
  syncStatus: proxy.syncStatus,
});

const targetOf = (props: Pick<TcpProxyProps, "service" | "postgres" | "redis">) =>
  props.service ?? props.postgres ?? props.redis;

const listProxies = (environmentId: string, serviceId: string) =>
  readTcpProxies(environmentId, serviceId).pipe(
    Effect.map((items) => items.filter((proxy) => !isGone(proxy))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as ReadonlyArray<CloudProxy>)),
  );

const findById = (environmentId: string, serviceId: string, id: string) =>
  listProxies(environmentId, serviceId).pipe(
    Effect.map((items) => items.find((proxy) => proxy.id === id)),
  );

const findByPort = (environmentId: string, serviceId: string, applicationPort: number) =>
  listProxies(environmentId, serviceId).pipe(
    Effect.map((items) => items.find((proxy) => proxy.applicationPort === applicationPort)),
  );

const waitUntilActive = (environmentId: string, serviceId: string, proxy: CloudProxy) =>
  proxy.syncStatus === "ACTIVE"
    ? Effect.succeed(proxy)
    : findById(environmentId, serviceId, proxy.id).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("3 seconds"),
          until: (found) => found?.syncStatus === "ACTIVE",
          times: 10,
        }),
        Effect.flatMap((found) =>
          found?.syncStatus === "ACTIVE"
            ? Effect.succeed(found)
            : Effect.fail(new TcpProxyNotActive({ id: proxy.id, syncStatus: found?.syncStatus })),
        ),
      );

const proxyGone = (environmentId: string, serviceId: string, id: string) =>
  findById(environmentId, serviceId, id).pipe(Effect.map((proxy) => proxy === undefined));

const proxyDeleted = (environmentId: string, serviceId: string, id: string) =>
  readTcpProxies(environmentId, serviceId).pipe(
    Effect.map((items) => isDeleted(items.find((proxy) => proxy.id === id))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
  );

const waitUntilGone = (environmentId: string, serviceId: string, id: string) =>
  waitUntilDeleted("TcpProxy", id, proxyDeleted(environmentId, serviceId, id));

export const TcpProxyProvider = () =>
  Provider.succeed(TcpProxy, {
    stables: ["id", "domain", "proxyPort", "serviceId", "environmentId"],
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
                listProxies(environmentId, service.id).pipe(
                  Effect.map((proxies) => proxies.map((proxy) => toAttrs(proxy))),
                ),
            ).pipe(Effect.map((rows) => rows.flat())),
          );
          return nested.flat();
        }),
      ),

    diff: Effect.fn(function* ({ news, output }) {
      if (news === undefined || output === undefined) return undefined;
      const target =
        ("service" in news ? news.service : undefined) ??
        ("postgres" in news ? news.postgres : undefined) ??
        ("redis" in news ? news.redis : undefined);
      const environment = "environment" in news ? news.environment : undefined;
      const serviceId = idOf(target, "serviceId");
      const environmentId = environmentIdOf(environment);
      const serviceChanged = serviceId !== undefined && serviceId !== output.serviceId;
      const environmentChanged =
        environmentId !== undefined && environmentId !== output.environmentId;
      if (idPending(target, "serviceId") || placementPending(news)) {
        return { action: "replace" as const, deleteFirst: true };
      }
      if (serviceChanged || environmentChanged) {
        return { action: "replace" as const };
      }
      const applicationPort = "applicationPort" in news ? news.applicationPort : undefined;
      if (
        applicationPort === undefined ||
        Effect.isEffect(applicationPort) ||
        !isResolved(applicationPort)
      ) {
        return { action: "replace" as const, deleteFirst: true };
      }
      if (applicationPort !== output.applicationPort) {
        return { action: "replace" as const };
      }
      return undefined;
    }),

    read: Effect.fn(function* ({ olds, output, previous }) {
      const serviceId = output?.serviceId ?? idOf(targetOf(olds ?? {}), "serviceId");
      const environmentId = output?.environmentId ?? environmentIdOf(olds?.environment);
      if (serviceId === undefined || environmentId === undefined) {
        return undefined;
      }
      const id = output?.id;
      if (id) {
        const found = yield* findById(environmentId, serviceId, id);
        return found === undefined ? undefined : toAttrs(found);
      }
      // Without a recorded id, the proxy on the port may be a database's or another stack's.
      const applicationPort = olds?.applicationPort;
      if (applicationPort === undefined) return undefined;
      const onPort = yield* findByPort(environmentId, serviceId, applicationPort);
      return onPort === undefined
        ? undefined
        : unownedUnlessPrevious(toAttrs(onPort), previous, "id");
    }),

    reconcile: Effect.fn(function* ({ fqn, news, output }) {
      const props = news;
      const targets = (["service", "postgres", "redis"] as const).filter(
        (key) => props[key] !== undefined,
      );
      if (targets.length > 1) return yield* new TcpProxyTargetConflict({ targets });
      const serviceId = idOf(targetOf(props), "serviceId") ?? output?.serviceId;
      const environmentId = environmentIdOf(props.environment) ?? output?.environmentId;
      const applicationPort = props.applicationPort;
      if (serviceId === undefined || environmentId === undefined) {
        return yield* new TcpProxyTargetMissing({
          message: "TcpProxy requires a service (or postgres/redis) and an environment",
        });
      }
      // Railway's config accepts any port key without a proxy appearing.
      if (!Number.isInteger(applicationPort) || applicationPort < 1 || applicationPort > 65535) {
        return yield* new TcpProxyInvalidPort({ serviceId, environmentId, applicationPort });
      }
      const adoptTarget = yield* ownership.resolveAdopt(fqn);
      yield* ownership.beforeWriteToService(
        { environmentId, serviceId, resourceType: "Railway.TcpProxy" },
        { adopt: adoptTarget },
      );

      const ownedId = output?.id;
      const listed = yield* listProxies(environmentId, serviceId);
      let current =
        ownedId !== undefined && ownedId.length > 0
          ? listed.find((proxy) => proxy.id === ownedId)
          : undefined;

      if (current === undefined) {
        const foreign = listed.find((proxy) => proxy.applicationPort === applicationPort);
        if (foreign !== undefined) {
          if (!adoptTarget) {
            return yield* new TcpProxyPortManaged({
              serviceId,
              applicationPort,
              proxyId: foreign.id,
            });
          }
          current = foreign;
        } else {
          const outcome = yield* createTcpProxy({
            environmentId,
            serviceId,
            applicationPort,
            find: findByPort(environmentId, serviceId, applicationPort),
          }).pipe(
            Effect.map((proxy) => ({ proxy, adopted: false })),
            Effect.catchTag("RailwayValidationError", (error) =>
              Effect.gen(function* () {
                const found = yield* findByPort(environmentId, serviceId, applicationPort);
                if (found === undefined) return yield* error;
                if (adoptTarget) return { proxy: found, adopted: true };
                return yield* new TcpProxyPortManaged({
                  serviceId,
                  applicationPort,
                  proxyId: found.id,
                });
              }),
            ),
          );
          current = outcome.proxy;
          if (!outcome.adopted && current !== undefined && !isGone(current)) {
            const made = current;
            const active = yield* waitUntilActive(environmentId, serviceId, made).pipe(
              Effect.onExit((exit) =>
                Exit.isSuccess(exit)
                  ? Effect.void
                  : Effect.uninterruptible(
                      deleteResendingOnGatewayError(
                        deleteProxy(made.id),
                        proxyGone(environmentId, serviceId, made.id),
                      ).pipe(
                        Effect.andThen(waitUntilGone(environmentId, serviceId, made.id)),
                        Effect.catchCause((cause) =>
                          Effect.logWarning(
                            `Failed to roll back orphan Railway TCP proxy ${made.id}`,
                            cause,
                          ),
                        ),
                      ),
                    ),
              ),
            );
            return toAttrs(active);
          }
        }
      }

      if (current === undefined || isGone(current)) {
        return yield* new TcpProxyNotCreated({ serviceId, environmentId, applicationPort });
      }

      const active = yield* waitUntilActive(environmentId, serviceId, current);
      return toAttrs(active);
    }),

    delete: Effect.fn(function* ({ output, force }) {
      const id = output.id;
      if (id.length === 0) return;
      yield* ownership.beforeWriteToService(
        {
          environmentId: output.environmentId,
          serviceId: output.serviceId,
          resourceType: "Railway.TcpProxy",
        },
        { adopt: true, force },
      );
      const observed = yield* readTcpProxies(output.environmentId, output.serviceId).pipe(
        Effect.map((items) => items.find((proxy) => proxy.id === id)),
        Effect.catchTag("RailwayNotFound", () => Effect.undefined),
      );
      if (isDeleted(observed)) return;
      if (!isGone(observed)) {
        yield* deleteResendingOnGatewayError(
          deleteProxy(id),
          proxyGone(output.environmentId, output.serviceId, id),
        );
      }
      yield* waitUntilGone(output.environmentId, output.serviceId, id);
    }),
  });

import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  Railway,
  type PrivateNetwork as RailwayPrivateNetwork,
  type PrivateNetworkEndpoint as RailwayPrivateNetworkEndpoint,
  type PrivateNetworkEndpointSyncStatus,
} from "@distilled.cloud/railway";
import { Unowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import type { InputProps, PropsInput } from "alchemy/Input";
import * as Output from "alchemy/Output";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import { isEffectOf, yieldDeclared } from "alchemy/Util/effect";
import * as Config from "effect/Config";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import {
  environmentPatchCommit,
  readEnvironmentConfig,
  waitForPatches,
  idPending,
  environmentIdOf,
  idOf,
  projectIdOf,
} from "./GraphQL.ts";
import { decodeServiceConfigSlice } from "./internal/environmentPatch.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { refuseRacedCreate } from "./internal/racedCreate.ts";
import { listLiveProjectServices } from "./internal/serviceQueries.ts";
import { sanitizeRailwayName } from "./Metadata.ts";
import { isRailwayHost } from "./MountVolume.ts";
import { listInOwnedProjects } from "./Project.ts";
import type { Providers } from "./Providers.ts";
import { withEnvironmentConfigLock } from "./transient.ts";

const networkFields = <E>(network: Query<RailwayPrivateNetwork, E>) => ({
  createdAt: network.createdAt,
  deletedAt: network.deletedAt,
  dnsName: network.dnsName,
  environmentId: network.environmentId,
  name: network.name,
  networkId: network.networkId,
  projectId: network.projectId,
  publicId: network.publicId,
  tags: network.tags,
});
type PrivateNetworksResultItem = UnwrapPlan<ReturnType<typeof networkFields>>;

const endpointFields = <E>(endpoint: Query<RailwayPrivateNetworkEndpoint, E>) => ({
  createdAt: endpoint.createdAt,
  deletedAt: endpoint.deletedAt,
  dnsName: endpoint.dnsName,
  newDnsName: endpoint.newDnsName,
  privateIps: endpoint.privateIps,
  publicId: endpoint.publicId,
  serviceInstanceId: endpoint.serviceInstanceId,
  syncStatus: endpoint.syncStatus,
  tags: endpoint.tags,
});
type PrivateNetworkEndpointValue = UnwrapPlan<ReturnType<typeof endpointFields>>;

const readPrivateNetworks = Query.fn((environmentId: string) =>
  Railway.privateNetworks({ environmentId }).pipe(Query.map(networkFields)),
);

const readPrivateNetworkEndpoint = Query.fn(
  (input: { environmentId: string; privateNetworkId: string; serviceId: string }) =>
    Railway.privateNetworkEndpoint(input).pipe(Query.map(endpointFields)),
);

const readServiceName = Query.fn((id: string) => ({ name: Railway.service({ id }).name }));

const endpointNameAvailable = Query.fn(
  (input: { environmentId: string; privateNetworkId: string; prefix: string }) =>
    Railway.privateNetworkEndpointNameAvailable(input),
);

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Project(...)` and `Project(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

const PLATFORM_NETWORK_NAME = "railway";

const NetworkConfig = Schema.NullishOr(
  Schema.Struct({
    privateNetworkDisabled: Schema.Boolean.pipe(Schema.NullOr, Schema.optional),
    services: Schema.Record(Schema.String, Schema.Unknown).pipe(Schema.NullOr, Schema.optional),
  }),
);

const ServiceNetworkSlice = Schema.Struct({
  isDeleted: Schema.Boolean.pipe(Schema.NullOr, Schema.optional),
  networking: Schema.Struct({
    privateNetworkEndpoint: Schema.String.pipe(Schema.NullOr, Schema.optional),
  }).pipe(Schema.NullOr, Schema.optional),
});

const readNetworkConfig = Effect.fn(function* (environmentId: string) {
  const environment = yield* readEnvironmentConfig({ id: environmentId });
  return (yield* Schema.decodeEffect(NetworkConfig)(environment.config)) ?? null;
});

const readServiceNetworkConfig = Effect.fn(function* (environmentId: string, serviceId: string) {
  const environment = yield* readEnvironmentConfig({ id: environmentId });
  const network = (yield* Schema.decodeEffect(NetworkConfig)(environment.config)) ?? null;
  const rawService = network?.services?.[serviceId];
  const service =
    rawService != null ? yield* Schema.decodeEffect(ServiceNetworkSlice)(rawService) : undefined;
  return {
    privateNetworkDisabled: network?.privateNetworkDisabled === true,
    hasService: service !== undefined && service.isDeleted !== true,
    privateNetworkEndpoint: service?.networking?.privateNetworkEndpoint ?? null,
  };
});

/**
 * The service's private host, from `config` when the caller already read the environment's.
 * Pass `{ known: true }` when `config` was already fetched (even if `undefined`) so it does not
 * refetch.
 */
export const observePrivateHost = Effect.fn(function* (
  environmentId: string,
  serviceId: string,
  serviceName: string,
  config?: unknown,
  options?: { readonly known?: boolean; readonly projectId?: string },
) {
  const defaultHost = `${serviceName}.railway.internal`;
  const raw =
    config !== undefined || options?.known === true
      ? config
      : yield* readEnvironmentConfig({
          id: environmentId,
          projectId: options?.projectId,
        }).pipe(
          Effect.map((environment) => environment.config),
          Effect.catchTag("RailwayNotFound", () => Effect.succeed(undefined)),
        );
  if (raw === undefined) return defaultHost;
  const service = yield* decodeServiceConfigSlice(raw, serviceId, ServiceNetworkSlice).pipe(
    Effect.catchTag("SchemaError", () => Effect.succeed(undefined)),
  );
  return `${service?.networking?.privateNetworkEndpoint ?? serviceName}.railway.internal`;
});

export class PrivateNetworkConfigPending extends Data.TaggedError(
  "Railway.PrivateNetworkConfigPending",
)<{ environmentId: string; message: string }> {}

const waitForConfigCondition = <A, E, R>(
  environmentId: string,
  read: Effect.Effect<A, E, R>,
  ready: (value: A) => boolean,
  times = 20,
) =>
  read.pipe(
    // Committed patches usually apply in ~4s but can take 30s+ while the
    // environment is applying an earlier change.
    Effect.repeat({
      until: ready,
      schedule: Schedule.spaced("3 seconds"),
      times,
    }),
    Effect.filterOrFail(
      ready,
      () =>
        new PrivateNetworkConfigPending({
          environmentId,
          message: "Waiting for Railway private-network configuration",
        }),
    ),
    Effect.asVoid,
  );

const waitForNetworkConfig = (
  environmentId: string,
  ready: (config: typeof NetworkConfig.Type) => boolean,
  times?: number,
) => waitForConfigCondition(environmentId, readNetworkConfig(environmentId), ready, times);

const waitForServiceEndpoint = (
  environmentId: string,
  serviceId: string,
  expected: string | null,
) =>
  waitForConfigCondition(
    environmentId,
    readServiceNetworkConfig(environmentId, serviceId),
    (observed) => observed.privateNetworkEndpoint === expected,
  );

export class PrivateNetworkNameUnsupported extends Data.TaggedError(
  "Railway.PrivateNetworkNameUnsupported",
)<{ resourceName: string }> {
  override get message() {
    return `Railway manages one private network per environment. Custom network '${this.resourceName}' is no longer supported; remove the legacy declaration and use PrivateNetwork without a name.`;
  }
}

/**
 * Environment identity a private network lives in. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`,
 * or an `{ environmentId, projectId? }` stub.
 */
export type PrivateNetworkEnvironment = {
  readonly environmentId: string;
  readonly projectId?: string;
};

export interface PrivateNetworkProps {
  /**
   * Environment whose platform-managed private network is enabled. Accepts a
   * `Railway.Project`, `Railway.Environment`, or `{ environmentId, projectId }`.
   * Changing it replaces the configuration resource.
   */
  environment: Ref<PrivateNetworkEnvironment>;
  /**
   * Only the platform name `railway` is supported. Custom names are rejected.
   * @deprecated Omit this property; Railway names the environment's network.
   */
  name?: string;
}

export type PrivateNetwork = Resource<
  "Railway.PrivateNetwork",
  PrivateNetworkProps,
  {
    /** Railway public network id (string identity used by endpoint APIs). */
    publicId: string;
    /** Private-networking setting to restore when this resource is removed. */
    previousPrivateNetworkDisabled?: boolean;
    /** Numeric WireGuard network id, as a decimal string. */
    networkId: string;
    /** Physical network name (unique per environment). */
    name: string;
    /** Network DNS label reported by Railway. */
    dnsName: string;
    /** Parent Railway project id. */
    projectId: string;
    /** Environment the network lives in. */
    environmentId: string;
    /** Observed tags. */
    tags: string[];
    /** RFC3339 creation timestamp, if Railway reported one. */
    createdAt: string | undefined;
  },
  never,
  Providers
>;

const resolvePrivateNetworkProps = (
  props: PrivateNetworkProps | Effect.Effect<PrivateNetworkProps, never, Providers>,
): Effect.Effect<PrivateNetworkProps, never, Providers> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const environment = Effect.isEffect(resolved.environment)
      ? yield* resolved.environment as Effect.Effect<PrivateNetworkEnvironment, never, Providers>
      : resolved.environment;
    return { ...resolved, environment };
  });

const PrivateNetworkResource = Resource<PrivateNetwork>("Railway.PrivateNetwork");

/**
 * Enable Railway's platform-managed private network for an environment.
 * This resource manages the environment's networking setting, not a separately
 * created network. Use one PrivateNetwork resource per environment.
 *
 * Destroy restores the setting captured before reconciliation. A network that
 * was already enabled stays enabled; one enabled by this resource is disabled.
 * Platform network objects follow the environment's lifecycle.
 *
 * :::caution[Named networks are no longer supported]
 * Railway removed named-network creation. Remove legacy named-network
 * declarations before adding this environment-managed resource. Custom names
 * are rejected rather than silently mapped to the platform network.
 * :::
 *
 * ### Enable private networking
 * Pass a Project or Environment. `dnsName` is Railway's network DNS label.
 *
 * **Example:** Environment-managed network
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const net = yield* Railway.PrivateNetwork("Mesh", {
 *   environment: site,
 * });
 * ```
 *
 * ### Endpoints
 * Configure a deployed service's DNS prefix via
 * {@link PrivateNetworkEndpoint}.
 *
 * **Example:** Endpoint on the network
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const net = yield* Railway.PrivateNetwork("Mesh", { environment: site });
 * const endpoint = yield* Railway.PrivateNetworkEndpoint("ApiDns", {
 *   network: net,
 *   service: { serviceId: "deployed-service-id" },
 *   name: "api",
 * });
 * ```
 *
 * ### Railway Infrastructure as Code ownership <!-- api-prose -->
 * Alchemy claims the network at `privateNetwork.<name>` (`privateNetwork.railway`)
 * under this stage's named partial, `alchemy-<stack>-<stage>-<hash>`, so one
 * stage manages an environment's networking setting. An address another
 * partial claims fails with `Railway.OwnershipConflict` on tracked or
 * unobserved writes; an existing network with no state under a foreign partial
 * fails with `OwnedBySomeoneElse` unless taken over with `--adopt` (or
 * `adopt(true)`), which moves the claim to this stage. Destroy releases the
 * claim. `alchemy nuke` never lists the platform network.
 *
 * ### Module-scope declarations
 * Resource-valued props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope network
 * ```typescript
 * // src/network.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Mesh = Railway.PrivateNetwork("Mesh", {
 *   environment: Site,
 * });
 * ```
 *
 * @resource
 * @product Networking
 */
export const PrivateNetwork: typeof PrivateNetworkResource = Object.assign(
  (id: string, props: PrivateNetworkProps | Effect.Effect<PrivateNetworkProps, never, Providers>) =>
    PrivateNetworkResource(id, resolvePrivateNetworkProps(props)),
  PrivateNetworkResource,
);

export class PrivateNetworkNotCreated extends Data.TaggedError("Railway.PrivateNetworkNotCreated")<{
  resourceName: string;
  environmentId: string;
}> {
  override get message(): string {
    return `Railway did not return private network "${this.resourceName}" in environment ${this.environmentId}.`;
  }
}

export class PrivateNetworkEnvironmentRequired extends Data.TaggedError(
  "Railway.PrivateNetworkEnvironmentRequired",
)<{ message: string }> {}

type CloudNetwork = PrivateNetworksResultItem;

const isGoneNetwork = (network: CloudNetwork | undefined) =>
  network === undefined || network.deletedAt != null;

const toNetworkAttrs = (
  network: CloudNetwork,
  fallback?: { name?: string; projectId?: string },
): PrivateNetwork["Attributes"] => ({
  publicId: network.publicId,
  networkId: String(network.networkId),
  name: network.name || fallback?.name || "",
  dnsName: network.dnsName,
  projectId: network.projectId || fallback?.projectId || "",
  environmentId: network.environmentId,
  tags: [...network.tags],
  createdAt: network.createdAt ?? undefined,
});

const resolveNetworkName = Effect.fn(function* (name?: string) {
  if (name !== undefined && name !== PLATFORM_NETWORK_NAME) {
    return yield* new PrivateNetworkNameUnsupported({ resourceName: name });
  }
  return PLATFORM_NETWORK_NAME;
});

const listNetworks = (environmentId: string) =>
  readPrivateNetworks(environmentId).pipe(
    Effect.map((items) => items.filter((network) => !isGoneNetwork(network))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as PrivateNetworksResultItem[])),
  );

const findNetwork = (environmentId: string, match: (network: CloudNetwork) => boolean) =>
  listNetworks(environmentId).pipe(Effect.map((networks) => networks.find(match)));

const observeNetwork = Effect.fn(function* (input: {
  environmentId: string;
  publicId?: string;
  name?: string;
}) {
  if (input.publicId !== undefined && input.publicId.length > 0) {
    const byId = yield* findNetwork(
      input.environmentId,
      (network) => network.publicId === input.publicId,
    );
    if (byId !== undefined) return byId;
  }
  if (input.name !== undefined && input.name.length > 0) {
    return yield* findNetwork(input.environmentId, (network) => network.name === input.name);
  }
  return undefined;
});

const ensureNetwork = Effect.fn(function* (environmentId: string) {
  const ensured = yield* withEnvironmentConfigLock(
    environmentId,
    Effect.gen(function* () {
      const config = yield* readNetworkConfig(environmentId);
      const network = yield* observeNetwork({ environmentId, name: PLATFORM_NETWORK_NAME });
      const previousPrivateNetworkDisabled = config?.privateNetworkDisabled === true;
      if (previousPrivateNetworkDisabled || network === undefined) {
        yield* environmentPatchCommit({
          environmentId,
          commitMessage: "Enable private networking",
          patch: { privateNetworkDisabled: false },
        });
        yield* waitForPatches(environmentId);
        yield* waitForNetworkConfig(
          environmentId,
          (observed) => observed?.privateNetworkDisabled === false,
        );
        return { network: undefined, previousPrivateNetworkDisabled };
      }
      return { network, previousPrivateNetworkDisabled };
    }),
  );
  const network =
    ensured.network ??
    (yield* observeNetwork({ environmentId, name: PLATFORM_NETWORK_NAME }).pipe(
      Effect.flatMap((observed) =>
        observed === undefined
          ? Effect.fail(
              new PrivateNetworkNotCreated({ resourceName: PLATFORM_NETWORK_NAME, environmentId }),
            )
          : Effect.succeed(observed),
      ),
      Effect.retry({
        while: (error) => error._tag === "Railway.PrivateNetworkNotCreated",
        schedule: Schedule.spaced("2 seconds"),
        times: 6,
      }),
    ));
  return { network, previousPrivateNetworkDisabled: ensured.previousPrivateNetworkDisabled };
});

export const PrivateNetworkProvider = () =>
  Provider.succeed(PrivateNetwork, {
    stables: ["projectId", "environmentId", "publicId"],
    // Platform-managed networking is released, never independently deleted.
    nuke: { skip: true, dependsOn: ["Railway.Project"] },

    diff: Effect.fn(function* ({ news, output }) {
      if (news === undefined || output === undefined) return undefined;
      if (Output.isExpr(news) || !("environment" in news)) {
        return { action: "replace" as const, deleteFirst: true };
      }
      const { environment, ...rest } = news;
      const environmentId = environmentIdOf(environment);
      const environmentChanged =
        environmentId !== undefined && environmentId !== output.environmentId;
      if (idPending(environment, "environmentId")) {
        return { action: "replace" as const, deleteFirst: true };
      }
      if (environmentChanged) {
        return { action: "replace" as const };
      }
      if (!isResolved(rest)) return { action: "update" as const };
      return undefined;
    }),

    read: Effect.fn(function* ({ olds, output, previous }) {
      const environmentId = output?.environmentId ?? environmentIdOf(olds?.environment);
      const name = output?.name ?? olds?.name ?? PLATFORM_NETWORK_NAME;
      if (environmentId === undefined) return undefined;
      const config = yield* readNetworkConfig(environmentId).pipe(
        Effect.catchTag("RailwayNotFound", () => Effect.undefined),
      );
      if (config === undefined || config?.privateNetworkDisabled === true) {
        return undefined;
      }
      const found = yield* observeNetwork({ environmentId, publicId: output?.publicId, name });
      if (found === undefined) return undefined;
      const attrs = {
        ...toNetworkAttrs(found, {
          name,
          projectId: output?.projectId ?? projectIdOf(olds?.environment),
        }),
        previousPrivateNetworkDisabled:
          output?.previousPrivateNetworkDisabled ??
          (previous?.environmentId === environmentId
            ? previous.previousPrivateNetworkDisabled
            : undefined),
      };
      if (output !== undefined) return attrs;
      const judged = yield* ownership.judgeFound(
        { kind: "privateNetwork", environmentId, name: attrs.name },
        attrs,
      );
      if (judged !== undefined) return judged;
      if (previous?.publicId === found.publicId && previous.environmentId === environmentId) {
        return undefined;
      }
      return attrs;
    }),

    // Every environment has the platform network, and nuke must never be handed it.
    list: () =>
      listInOwnedProjects(
        "privateNetwork",
        ({ project, environmentIds, owns }) =>
          Effect.forEach(environmentIds, (environmentId) =>
            listNetworks(environmentId).pipe(
              Effect.map((networks) =>
                networks
                  .filter(
                    (network) =>
                      network.name !== PLATFORM_NETWORK_NAME &&
                      owns("privateNetwork", network, environmentId),
                  )
                  .map((network) => toNetworkAttrs(network, { projectId: project.projectId })),
              ),
            ),
          ).pipe(Effect.map((nested) => nested.flat())),
        (row) => row.publicId,
      ),

    reconcile: Effect.fn(function* ({ fqn, news, olds, output }) {
      const props = news;
      const environmentId = environmentIdOf(props.environment) ?? output?.environmentId;
      const projectId = projectIdOf(props.environment) ?? output?.projectId;
      if (environmentId === undefined || projectId === undefined) {
        return yield* new PrivateNetworkEnvironmentRequired({
          message:
            "PrivateNetwork requires an environment with environmentId and projectId (pass a Railway.Project or Railway.Environment)",
        });
      }
      const name = yield* resolveNetworkName(props.name ?? output?.name);
      const owned = { kind: "privateNetwork", environmentId, name, creator: { fqn } } as const;
      const current = yield* ownership.withCreateClaim(owned, { output, olds })(
        ensureNetwork(environmentId),
      );
      return {
        ...toNetworkAttrs(current.network, { name, projectId }),
        previousPrivateNetworkDisabled:
          output?.previousPrivateNetworkDisabled ?? current.previousPrivateNetworkDisabled,
      };
    }),

    delete: Effect.fn(function* ({ output, force }) {
      const owned = {
        kind: "privateNetwork",
        environmentId: output.environmentId,
        name: output.name,
      } as const;
      yield* ownership.beforeDelete(owned, { force });
      // Legacy named-network state has no environment setting to restore.
      if (output.previousPrivateNetworkDisabled !== true) {
        return yield* ownership.afterDelete(owned, { force });
      }
      yield* withEnvironmentConfigLock(
        output.environmentId,
        Effect.gen(function* () {
          const config = yield* readNetworkConfig(output.environmentId);
          if (config?.privateNetworkDisabled === true) return;
          yield* environmentPatchCommit({
            environmentId: output.environmentId,
            commitMessage: "Restore private networking setting",
            patch: { privateNetworkDisabled: true },
          });
          yield* waitForPatches(output.environmentId);
          // Since 2026-10 Railway commits `privateNetworkDisabled: true` but
          // never applies it (config stays `false`). That refusal is terminal,
          // so failing here would only block the environment's own delete.
          yield* waitForNetworkConfig(
            output.environmentId,
            (observed) => observed?.privateNetworkDisabled === true,
            3,
          ).pipe(
            Effect.catchTag("Railway.PrivateNetworkConfigPending", () =>
              Effect.logWarning(
                `Railway kept private networking enabled for environment ${output.environmentId}; it could not be restored to disabled.`,
              ),
            ),
          );
        }),
      ).pipe(Effect.catchTag("RailwayNotFound", () => Effect.void));
      yield* ownership.afterDelete(owned, { force });
    }),
  });

/**
 * Network identity an endpoint attaches to. Accepts a
 * `Railway.PrivateNetwork` or a `{ publicId, environmentId? }` stub.
 */
export type PrivateNetworkEndpointNetwork = {
  readonly publicId: string;
  readonly environmentId?: string;
  readonly projectId?: string;
  readonly dnsName?: string;
};

/**
 * Service identity an endpoint attaches to. Accepts a `Railway.Service`
 * or a `{ serviceId, name? }` stub.
 */
export type PrivateNetworkEndpointService = { readonly serviceId: string; readonly name?: string };

export interface PrivateNetworkEndpointProps {
  /**
   * Platform-managed network. Accepts a `Railway.PrivateNetwork` or
   * `{ publicId, environmentId }`. Changing it replaces the configuration resource.
   */
  network: Ref<PrivateNetworkEndpointNetwork>;
  /**
   * Service the endpoint advertises. Accepts a `Railway.Service` or
   * `{ serviceId }`. Changing it replaces the endpoint.
   */
  service: Ref<PrivateNetworkEndpointService>;
  /**
   * Service DNS prefix. Updates in place.
   *
   * @default the service name, sanitized to a Railway name
   */
  name?: string;
}

export type PrivateNetworkEndpoint = Resource<
  "Railway.PrivateNetworkEndpoint",
  PrivateNetworkEndpointProps,
  {
    /** Railway public endpoint id. */
    publicId: string;
    /** Observed DNS prefix, not a fully qualified hostname. */
    dnsName: string;
    /** Pending DNS name while a rename is in flight, if any. */
    newDnsName: string | undefined;
    /** Internal IPs advertised on the mesh. */
    privateIps: string[];
    /** Service instance the endpoint is bound to. */
    serviceInstanceId: string;
    /** Previous DNS override to restore on removal; null restores the platform default. */
    previousDnsPrefix?: string | null;
    /** Parent service id. */
    serviceId: string;
    /** Parent network public id. */
    privateNetworkId: string;
    /** Environment the endpoint lives in. */
    environmentId: string;
    /** Parent Railway project id, if known. */
    projectId: string | undefined;
    /** Observed Railway sync status (`ACTIVE`, `CREATING`, …). */
    syncStatus: PrivateNetworkEndpointSyncStatus;
    /** Observed tags. */
    tags: string[];
    /** RFC3339 creation timestamp, if Railway reported one. */
    createdAt: string | undefined;
  },
  never,
  Providers
>;

const resolvePrivateNetworkEndpointProps = <PropsReq = never>(
  id: string,
  props:
    | PropsInput<PrivateNetworkEndpointProps>
    | Effect.Effect<InputProps<PrivateNetworkEndpointProps>, never, PropsReq>,
): Effect.Effect<InputProps<PrivateNetworkEndpointProps>, never, Providers | PropsReq> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const network = yield* yieldDeclared(resolved.network);
    const service = yield* yieldDeclared(resolved.service);
    const name =
      !Config.isConfig(resolved.name) && isEffectOf<string | undefined>(resolved.name)
        ? yield* resolved.name
        : resolved.name;
    // The service reconciles before this endpoint renames it, so it takes the prefix
    // as a binding.
    const host = Output.isResourceExpr(service) ? service.src : service;
    if (isRailwayHost(host)) {
      yield* host.bind`Railway.PrivateNetworkEndpoint(${id})`({
        privateEndpoint: name ?? null,
      });
    }
    return { ...resolved, network, service, name };
  });

const PrivateNetworkEndpointResource = Resource<PrivateNetworkEndpoint>(
  "Railway.PrivateNetworkEndpoint",
);

/**
 * Configure the DNS prefix of a service's platform-managed endpoint on a
 * {@link PrivateNetwork}. The service must already have an instance in the
 * environment. Use one endpoint configuration resource per service/environment.
 *
 * Destroy restores the previous DNS override if the current override still
 * matches this resource's value. Unrelated or externally changed settings are
 * preserved. The platform endpoint itself follows the service's lifecycle.
 * Legacy state without a captured DNS override cannot be restored: deletion
 * fails explicitly while the endpoint still uses this resource's prefix, rather
 * than silently forgetting it.
 *
 * ### Configure a service
 * Pass the network and service. Omit `name` to use the service name
 * as the DNS prefix.
 *
 * **Example:** Default prefix
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const net = yield* Railway.PrivateNetwork("Mesh", { environment: site });
 * const api = yield* Railway.Service("Api", { project: site, image: "nginx:alpine" });
 * const endpoint = yield* Railway.PrivateNetworkEndpoint("ApiDns", {
 *   network: net,
 *   service: api,
 * });
 * ```
 *
 * ### Custom DNS name
 * `name` sets the service's private DNS prefix.
 * Updating it renames in place.
 *
 * **Example:** Custom prefix
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const net = yield* Railway.PrivateNetwork("Mesh", { environment: site });
 * const api = yield* Railway.Service("Api", { project: site, image: "nginx:alpine" });
 * const endpoint = yield* Railway.PrivateNetworkEndpoint("ApiDns", {
 *   network: net,
 *   service: api,
 *   name: "api",
 * });
 * ```
 *
 * :::caution[Changing the target replaces the configuration resource]
 * Changing `network` or `service` restores the old target's prior DNS
 * override, then applies the prefix to the new target. Neither
 * platform-managed endpoint is deleted.
 * :::
 *
 * :::caution[Existing DNS overrides and foreign-owned Services require `--adopt`]
 * If the Service already has a custom private DNS prefix outside Alchemy state,
 * or another partial owns the target Service, deploys fail with
 * `OwnedBySomeoneElse` unless you pass `--adopt` or wrap the resource in
 * `adopt(true)`.
 * :::
 *
 * @resource
 * @product Networking
 */
export const PrivateNetworkEndpoint: typeof PrivateNetworkEndpointResource = Object.assign(
  <PropsReq = never>(
    id: string,
    props:
      | PropsInput<PrivateNetworkEndpointProps>
      | Effect.Effect<InputProps<PrivateNetworkEndpointProps>, never, PropsReq>,
  ) => PrivateNetworkEndpointResource(id, resolvePrivateNetworkEndpointProps(id, props)),
  PrivateNetworkEndpointResource,
);

export class PrivateNetworkEndpointNotCreated extends Data.TaggedError(
  "Railway.PrivateNetworkEndpointNotCreated",
)<{
  privateNetworkId: string;
  serviceId: string;
  expectedPrefix?: string;
  observedPrefix?: string;
  pendingPrefix?: string;
}> {
  override get message() {
    return `Private endpoint for ${this.serviceId} is not ready: expected ${this.expectedPrefix ?? "an endpoint"}, observed ${this.observedPrefix ?? "missing"}, pending ${this.pendingPrefix ?? "none"}`;
  }
}

export class PrivateNetworkEndpointRestoreUnavailable extends Data.TaggedError(
  "Railway.PrivateNetworkEndpointRestoreUnavailable",
)<{ serviceId: string; environmentId: string }> {
  override get message() {
    return "Cannot restore this endpoint: legacy state has no previous DNS configuration and Railway removed endpoint deletion. Remove its service instance or explicitly release the resource from Alchemy state.";
  }
}

export class PrivateNetworkEndpointTargetMissing extends Data.TaggedError(
  "Railway.PrivateNetworkEndpointTargetMissing",
)<{ message: string }> {}

type CloudEndpoint = PrivateNetworkEndpointValue;

const serviceNameOf = (value: unknown): string | undefined => {
  if (value === null || typeof value !== "object") return undefined;
  const rec = value as { name?: unknown };
  return typeof rec.name === "string" && rec.name.length > 0 ? rec.name : undefined;
};

const goneEndpointStatus = (status: PrivateNetworkEndpointSyncStatus) =>
  status === "DELETED" || status === "DELETING";

const isGoneEndpoint = (endpoint: CloudEndpoint | null | undefined) =>
  endpoint == null || endpoint.deletedAt != null || goneEndpointStatus(endpoint.syncStatus);

const dnsPrefix = (dnsName: string) =>
  dnsName
    .replace(/\.+$/, "")
    .replace(/\.railway\.internal$/i, "")
    .split(".")
    .filter((part) => part.length > 0)[0] ?? dnsName;

const toEndpointAttrs = (
  endpoint: NonNullable<CloudEndpoint>,
  fallback: {
    serviceId: string;
    privateNetworkId: string;
    environmentId: string;
    projectId?: string;
  },
): PrivateNetworkEndpoint["Attributes"] => ({
  publicId: endpoint.publicId,
  dnsName: endpoint.dnsName,
  newDnsName: endpoint.newDnsName ?? undefined,
  privateIps: [...endpoint.privateIps],
  serviceInstanceId: endpoint.serviceInstanceId,
  serviceId: fallback.serviceId,
  privateNetworkId: fallback.privateNetworkId,
  environmentId: fallback.environmentId,
  projectId: fallback.projectId,
  syncStatus: endpoint.syncStatus,
  tags: [...endpoint.tags],
  createdAt: endpoint.createdAt ?? undefined,
});

const getEndpoint = (input: {
  environmentId: string;
  privateNetworkId: string;
  serviceId: string;
}) =>
  readPrivateNetworkEndpoint({
    environmentId: input.environmentId,
    privateNetworkId: input.privateNetworkId,
    serviceId: input.serviceId,
  }).pipe(
    Effect.map((endpoint) => (endpoint == null || isGoneEndpoint(endpoint) ? undefined : endpoint)),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const resolveServiceName = (serviceId: string, hint?: string) =>
  hint !== undefined && hint.length > 0
    ? Effect.succeed(hint)
    : readServiceName(serviceId).pipe(
        Effect.map((service) => service.name),
        Effect.catchTag("RailwayNotFound", () => Effect.succeed(sanitizeRailwayName(serviceId))),
      );

export class PrivateNetworkEndpointNameUnavailable extends Data.TaggedError(
  "Railway.PrivateNetworkEndpointNameUnavailable",
)<{ endpointName: string; privateNetworkId: string; serviceId: string }> {
  override get message(): string {
    return `Railway private endpoint name "${this.endpointName}" is already taken in private network ${this.privateNetworkId} (service ${this.serviceId}).`;
  }
}

const waitUntilEndpointNamed = (input: {
  environmentId: string;
  privateNetworkId: string;
  serviceId: string;
  prefix: string;
}) =>
  getEndpoint(input).pipe(
    Effect.flatMap((endpoint) => {
      if (endpoint == null || dnsPrefix(endpoint.dnsName) !== input.prefix) {
        return Effect.fail(
          new PrivateNetworkEndpointNotCreated({
            privateNetworkId: input.privateNetworkId,
            serviceId: input.serviceId,
            expectedPrefix: input.prefix,
            observedPrefix: endpoint?.dnsName,
            pendingPrefix: endpoint?.newDnsName ?? undefined,
          }),
        );
      }
      return Effect.succeed(endpoint);
    }),
    Effect.retry({
      while: (e) => e._tag === "Railway.PrivateNetworkEndpointNotCreated",
      // DNS renames are observed through the endpoint and can lag the config
      // commit by 10s+.
      times: 10,
      schedule: Schedule.spaced("3 seconds"),
    }),
  );

export const PrivateNetworkEndpointProvider = () =>
  Provider.succeed(PrivateNetworkEndpoint, {
    stables: ["publicId", "serviceId", "privateNetworkId", "environmentId", "serviceInstanceId"],
    nuke: {
      skip: true,
      dependsOn: ["Railway.PrivateNetwork", "Railway.Service", "Railway.Project"],
    },

    diff: Effect.fn(function* ({ news, output }) {
      if (news === undefined || output === undefined) return undefined;
      if (Output.isExpr(news) || !("service" in news) || !("network" in news)) {
        return { action: "replace" as const, deleteFirst: true };
      }
      const { service, network, ...rest } = news;
      const serviceId = idOf(service, "serviceId");
      const serviceChanged = serviceId !== undefined && serviceId !== output.serviceId;
      const networkId = idOf(network, "publicId");
      const networkChanged = networkId !== undefined && networkId !== output.privateNetworkId;
      if (
        idPending(service, "serviceId") ||
        idPending(network, "publicId") ||
        serviceChanged ||
        networkChanged
      ) {
        // The old target keeps the prefix until its override is restored.
        return { action: "replace" as const, deleteFirst: true };
      }
      if (!isResolved(rest)) return { action: "update" as const };
      return undefined;
    }),

    read: Effect.fn(function* ({ olds, output, previous }) {
      const serviceId = output?.serviceId ?? idOf(olds?.service, "serviceId");
      const privateNetworkId = output?.privateNetworkId ?? idOf(olds?.network, "publicId");
      const environmentId = output?.environmentId ?? environmentIdOf(olds?.network);
      if (
        serviceId === undefined ||
        privateNetworkId === undefined ||
        environmentId === undefined
      ) {
        return undefined;
      }
      const found = yield* getEndpoint({ environmentId, privateNetworkId, serviceId });
      if (found === undefined) return undefined;
      const attrs: PrivateNetworkEndpoint["Attributes"] = {
        ...toEndpointAttrs(found, {
          serviceId,
          privateNetworkId,
          environmentId,
          projectId: output?.projectId ?? projectIdOf(olds?.network),
        }),
        previousDnsPrefix: output?.previousDnsPrefix,
      };
      if (output !== undefined) return attrs;
      if (previous?.publicId === found.publicId) {
        return typeof previous.previousDnsPrefix === "string" &&
          previous.previousDnsPrefix.length > 0
          ? Unowned(attrs)
          : undefined;
      }
      const override = yield* readServiceNetworkConfig(environmentId, serviceId).pipe(
        Effect.map((config) => config.privateNetworkEndpoint),
        Effect.catchTag("RailwayNotFound", () => Effect.succeed(null)),
      );
      // An explicit non-default DNS override has no ownership marker, so taking it over requires `--adopt`.
      return typeof override === "string" && override.length > 0 ? Unowned(attrs) : undefined;
    }),

    list: () =>
      listInOwnedProjects("service", ({ project, environmentIds, owns }) =>
        Effect.gen(function* () {
          const networks = (yield* Effect.forEach(environmentIds, listNetworks)).flat();
          const owned = networks.filter((network) => network.name === PLATFORM_NETWORK_NAME);
          const services = (yield* listLiveProjectServices(project.projectId)).filter((service) =>
            owns("service", service),
          );
          const nested = yield* Effect.forEach(owned, (network) =>
            Effect.forEach(
              services.filter((service) => owns("service", service, network.environmentId)),
              (service) =>
                getEndpoint({
                  environmentId: network.environmentId,
                  privateNetworkId: network.publicId,
                  serviceId: service.id,
                }).pipe(
                  Effect.map((endpoint) =>
                    endpoint === undefined
                      ? undefined
                      : toEndpointAttrs(endpoint, {
                          serviceId: service.id,
                          privateNetworkId: network.publicId,
                          environmentId: network.environmentId,
                          projectId: project.projectId,
                        }),
                  ),
                ),
            ).pipe(
              Effect.map((items) =>
                items.filter(
                  (item): item is PrivateNetworkEndpoint["Attributes"] => item !== undefined,
                ),
              ),
            ),
          );
          return nested.flat();
        }),
      ),

    reconcile: Effect.fn(function* ({ id, fqn, news, olds, output }) {
      const props = news;
      const serviceId = idOf(props.service, "serviceId") ?? output?.serviceId;
      const privateNetworkId = idOf(props.network, "publicId") ?? output?.privateNetworkId;
      const environmentId = environmentIdOf(props.network) ?? output?.environmentId;
      const projectId = projectIdOf(props.network) ?? output?.projectId;
      if (
        serviceId === undefined ||
        privateNetworkId === undefined ||
        environmentId === undefined
      ) {
        return yield* new PrivateNetworkEndpointTargetMissing({
          message:
            "PrivateNetworkEndpoint requires a network (publicId + environmentId) and a service",
        });
      }

      const adopt = yield* ownership.resolveAdopt(fqn);
      yield* ownership.beforeWriteToService(
        { environmentId, serviceId, resourceType: "Railway.PrivateNetworkEndpoint" },
        { adopt },
      );

      const serviceName = yield* resolveServiceName(serviceId, serviceNameOf(props.service));
      const desiredOverride = props.name === undefined ? null : sanitizeRailwayName(props.name);
      const desiredPrefix = desiredOverride ?? sanitizeRailwayName(serviceName);

      const network = yield* observeNetwork({ environmentId, publicId: privateNetworkId });
      if (network?.name !== PLATFORM_NETWORK_NAME) {
        return yield* new PrivateNetworkEndpointTargetMissing({
          message:
            "PrivateNetworkEndpoint requires the platform-managed Railway network; legacy named networks are no longer supported",
        });
      }

      const previousDnsPrefix = yield* withEnvironmentConfigLock(
        environmentId,
        Effect.gen(function* () {
          yield* waitForPatches(environmentId);
          const config = yield* readServiceNetworkConfig(environmentId, serviceId);
          if (config.privateNetworkDisabled) {
            return yield* new PrivateNetworkEndpointTargetMissing({
              message:
                "Enable private networking with PrivateNetwork before configuring an endpoint",
            });
          }
          const configuredPrefix = config.privateNetworkEndpoint;
          if (
            olds === undefined &&
            typeof configuredPrefix === "string" &&
            configuredPrefix.length > 0 &&
            !adopt
          ) {
            return yield* refuseRacedCreate(
              { id: serviceId },
              {
                name: configuredPrefix,
                resourceType: "Railway.PrivateNetworkEndpoint",
                logicalId: id,
              },
            );
          }
          if (configuredPrefix === desiredOverride) {
            return configuredPrefix;
          }
          const current = yield* getEndpoint({ environmentId, privateNetworkId, serviceId });
          const hasDesiredName =
            current !== undefined && dnsPrefix(current.dnsName) === desiredPrefix;
          if (!hasDesiredName && dnsPrefix(current?.newDnsName ?? "") !== desiredPrefix) {
            const available = yield* endpointNameAvailable({
              environmentId,
              privateNetworkId,
              prefix: desiredPrefix,
            });
            if (!available) {
              return yield* new PrivateNetworkEndpointNameUnavailable({
                endpointName: desiredPrefix,
                privateNetworkId,
                serviceId,
              });
            }
          }
          yield* environmentPatchCommit({
            environmentId,
            commitMessage: "Configure private networking DNS prefix",
            patch: {
              services: {
                [serviceId]: { networking: { privateNetworkEndpoint: desiredOverride } },
              },
            },
          });
          yield* waitForPatches(environmentId);
          yield* waitForServiceEndpoint(environmentId, serviceId, desiredOverride);
          return configuredPrefix;
        }),
      );
      const current = yield* waitUntilEndpointNamed({
        environmentId,
        privateNetworkId,
        serviceId,
        prefix: desiredPrefix,
      });

      return {
        ...toEndpointAttrs(current, { serviceId, privateNetworkId, environmentId, projectId }),
        previousDnsPrefix:
          output?.previousDnsPrefix !== undefined ? output.previousDnsPrefix : previousDnsPrefix,
      };
    }),

    delete: Effect.fn(function* ({ olds, output, force }) {
      yield* ownership.beforeWriteToService(
        {
          environmentId: output.environmentId,
          serviceId: output.serviceId,
          resourceType: "Railway.PrivateNetworkEndpoint",
        },
        { adopt: true, force },
      );
      const managedPrefix = olds.name === undefined ? null : sanitizeRailwayName(olds.name);
      if (output.previousDnsPrefix === undefined) {
        const configured = yield* waitForPatches(output.environmentId).pipe(
          Effect.andThen(readServiceNetworkConfig(output.environmentId, output.serviceId)),
          Effect.map((config) => config.privateNetworkEndpoint),
          Effect.catchTag("RailwayNotFound", () => Effect.succeed(null)),
        );
        if (configured !== managedPrefix || configured === null) return;
        const endpoint = yield* getEndpoint({
          environmentId: output.environmentId,
          privateNetworkId: output.privateNetworkId,
          serviceId: output.serviceId,
        });
        if (endpoint === undefined) return;
        return yield* new PrivateNetworkEndpointRestoreUnavailable({
          serviceId: output.serviceId,
          environmentId: output.environmentId,
        });
      }
      const previousDnsPrefix = output.previousDnsPrefix;
      yield* withEnvironmentConfigLock(
        output.environmentId,
        Effect.gen(function* () {
          yield* waitForPatches(output.environmentId);
          const config = yield* readServiceNetworkConfig(output.environmentId, output.serviceId);
          // The service instance is gone from the environment: its endpoint
          // went with it and there is no DNS override left to restore.
          if (!config.hasService) return;
          const configuredPrefix = config.privateNetworkEndpoint;
          if (configuredPrefix !== managedPrefix || configuredPrefix === previousDnsPrefix) {
            return;
          }
          yield* environmentPatchCommit({
            environmentId: output.environmentId,
            commitMessage: "Restore private networking DNS prefix",
            patch: {
              services: {
                [output.serviceId]: { networking: { privateNetworkEndpoint: previousDnsPrefix } },
              },
            },
          });
          yield* waitForPatches(output.environmentId);
          yield* waitForServiceEndpoint(output.environmentId, output.serviceId, previousDnsPrefix);
        }),
      ).pipe(Effect.catchTag("RailwayNotFound", () => Effect.void));
    }),
  });

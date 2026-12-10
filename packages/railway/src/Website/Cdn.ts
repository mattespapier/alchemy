import { Query } from "@distilled.cloud/core/query";
import {
  Railway,
  type EdgeConfig,
  type PurgeOnDeploy,
  type UpdateServiceEdgeConfigInput,
} from "@distilled.cloud/railway";
import { OwnedBySomeoneElse, Unowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import type { InputProps, PropsInput } from "alchemy/Input";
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
import { idPending, placementChanged, environmentIdOf, idOf } from "../GraphQL.ts";
import { resolveAdopt } from "../internal/racedCreate.ts";
import type { Providers } from "../Providers.ts";

const EDGE_SETTING_WRITE_RESENDS = 4;

const writeEdgeSetting = Effect.fn(function* <
  A,
  E extends { readonly _tag: string },
  R,
  O,
  EO,
  RO,
>(input: {
  send: Effect.Effect<A, E, R>;
  observe: Effect.Effect<O, EO, RO>;
  matches: (observed: O) => boolean;
}) {
  for (let resends = 0; ; resends++) {
    const sent = yield* Effect.result(input.send);
    if (Result.isSuccess(sent)) return sent.success;
    if (sent.failure._tag !== "RailwayRequestProcessingError") {
      return yield* Effect.fail(sent.failure);
    }
    if (resends < EDGE_SETTING_WRITE_RESENDS) {
      yield* Effect.sleep(Duration.seconds(2 * 2 ** resends));
    }
    const after = yield* Effect.result(input.observe);
    if (Result.isFailure(after)) return yield* Effect.fail(sent.failure);
    if (input.matches(after.success)) return after.success;
    if (resends >= EDGE_SETTING_WRITE_RESENDS) return yield* Effect.fail(sent.failure);
  }
});

type Ref<T> = T | Effect.Effect<T, never, Providers>;

export type CdnService = { readonly serviceId: string };

export type CdnEnvironment = { readonly environmentId: string };

export interface CdnProps {
  /**
   * Parent Railway Service whose domains receive CDN caching.
   */
  service: Ref<CdnService>;
  /**
   * Environment the Service instance lives in.
   */
  environment: Ref<CdnEnvironment>;
  /**
   * HTML caching mode. `"AUTO"` caches HTML only when the origin sends
   * `max-age` / `s-maxage`. `"FORCE"` uses the default TTL. `"NEVER"`
   * skips HTML.
   * @default "AUTO"
   */
  htmlCaching?: "AUTO" | "FORCE" | "NEVER" | (string & {});
  /**
   * What to purge after a successful deploy.
   * @default "HTML"
   */
  purgeOnDeploy?: PurgeOnDeploy;
  /**
   * Fallback TTL in seconds when the origin sends no freshness.
   * @default 7200
   */
  defaultTtlSeconds?: number;
}

export interface Cdn extends Resource<
  "Railway.Website.Cdn",
  CdnProps,
  {
    /** Railway service the CDN fronts. */
    serviceId: string;
    /** Environment of the service instance. */
    environmentId: string;
    /** Railway edge config id for the service instance. */
    edgeConfigId: string;
    /** Whether the CDN is enabled on the service instance. */
    enabled: boolean;
    /** HTML caching mode Railway reports, lowercase (e.g. `"auto"`). */
    htmlCaching: string | undefined;
    /** What Railway purges after a successful deploy. */
    purgeOnDeploy: PurgeOnDeploy | undefined;
    /** Fallback TTL in seconds Railway reports. */
    defaultTtlSeconds: number | undefined;
  },
  never,
  Providers
> {}

const resolveCdnProps = <PropsReq = never>(
  props: PropsInput<CdnProps> | Effect.Effect<InputProps<CdnProps>, never, PropsReq>,
): Effect.Effect<InputProps<CdnProps>, never, Providers | PropsReq> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const service = yield* yieldDeclared(resolved.service);
    const environment = yield* yieldDeclared(resolved.environment);
    return { ...resolved, service, environment };
  });

const CdnResource = Resource<Cdn>("Railway.Website.Cdn");

/**
 * Enable Railway's built-in CDN on a Website Service. Static assets
 * (by Content-Type) are cached at the edge; HTML follows
 * {@link CdnProps.htmlCaching}.
 *
 * Every `Railway.Website` composite already declares one for its
 * Service. Declare it yourself to front a plain `Railway.Service`.
 * The Service needs a public domain before Railway enables caching.
 *
 * :::caution
 * Changing `service` or `environment` replaces the Cdn: caching is
 * switched off on the old Service instance before it is switched on for
 * the new one.
 * :::
 *
 * :::caution[Existing CDN configuration requires `--adopt`]
 * If CDN caching is already enabled on the Service outside Alchemy state,
 * greenfield deploys fail with `OwnedBySomeoneElse` unless you pass `--adopt`
 * or wrap the resource in `adopt(true)`.
 * :::
 *
 * ### Enabling the CDN
 * **Example:** Cache a public Service at the edge
 * ```typescript
 * const project = yield* Railway.Project("App");
 * const api = yield* Railway.Service("Api", {
 *   project,
 *   image: "nginx:alpine",
 *   port: 80,
 * });
 * yield* Railway.Website.Cdn("Cache", {
 *   service: api,
 *   environment: project,
 * });
 * ```
 *
 * ### Caching HTML
 * **Example:** Cache HTML for an hour and purge everything on deploy
 * ```typescript
 * const project = yield* Railway.Project("App");
 * const api = yield* Railway.Service("Api", {
 *   project,
 *   image: "nginx:alpine",
 *   port: 80,
 * });
 * yield* Railway.Website.Cdn("Cache", {
 *   service: api,
 *   environment: project,
 *   htmlCaching: "FORCE",
 *   defaultTtlSeconds: 3600,
 *   purgeOnDeploy: "ALL",
 * });
 * ```
 *
 * @resource
 * @product Website
 */
export const Cdn: typeof CdnResource = Object.assign(
  <PropsReq = never>(
    id: string,
    props: PropsInput<CdnProps> | Effect.Effect<InputProps<CdnProps>, never, PropsReq>,
  ) => CdnResource(id, resolveCdnProps(props)),
  CdnResource,
);

export class CdnServiceMissing extends Data.TaggedError("Railway.Website.CdnServiceMissing")<{
  message: string;
}> {}

const cachingInput = (
  props: Pick<CdnProps, "htmlCaching" | "purgeOnDeploy" | "defaultTtlSeconds">,
) => ({
  htmlCaching: (props.htmlCaching ?? "AUTO").toLowerCase(),
  purgeOnDeploy: props.purgeOnDeploy ?? "HTML",
  defaultTtlSeconds: props.defaultTtlSeconds ?? 7200,
});

const edgeConfigFields = <E>(config: Query<EdgeConfig, E>) => ({
  id: config.id,
  enabled: config.enabled,
  caching: config.caching.pipe(
    Query.map((caching) => ({
      mode: caching.mode,
      htmlCaching: caching.htmlCaching,
      purgeOnDeploy: caching.purgeOnDeploy,
      defaultTtlSeconds: caching.defaultTtlSeconds,
    })),
  ),
});

type ObservedEdgeConfig = {
  readonly id: string;
  readonly enabled: boolean;
  readonly caching: {
    readonly mode: string;
    readonly htmlCaching: string;
    readonly purgeOnDeploy: PurgeOnDeploy;
    readonly defaultTtlSeconds: number;
  } | null;
};

const cachingOn = (config: ObservedEdgeConfig | undefined) =>
  config?.enabled === true && config.caching != null && config.caching.mode.toLowerCase() !== "off";

const cachingMatches = (
  config: ObservedEdgeConfig | undefined,
  desired: ReturnType<typeof cachingInput>,
) =>
  config !== undefined &&
  cachingOn(config) &&
  config.caching?.htmlCaching === desired.htmlCaching &&
  config.caching?.purgeOnDeploy === desired.purgeOnDeploy &&
  config.caching?.defaultTtlSeconds === desired.defaultTtlSeconds;

const attributesOf = (serviceId: string, environmentId: string, config: ObservedEdgeConfig) => ({
  serviceId,
  environmentId,
  edgeConfigId: config.id,
  enabled: cachingOn(config),
  htmlCaching: config.caching?.htmlCaching,
  purgeOnDeploy: config.caching?.purgeOnDeploy,
  defaultTtlSeconds: config.caching?.defaultTtlSeconds,
});

const readEdgeConfig = Query.fn((serviceId: string, environmentId: string) =>
  Railway.serviceInstance({ serviceId, environmentId }).edgeConfig.pipe(
    Query.map(edgeConfigFields),
  ),
);

const readEdgeConfigAndDomains = Query.fn((serviceId: string, environmentId: string) => {
  const instance = Railway.serviceInstance({ serviceId, environmentId });
  return {
    edgeConfig: instance.edgeConfig.pipe(Query.map(edgeConfigFields)),
    domains: {
      serviceDomains: instance.domains.serviceDomains.pipe(
        Query.map((domain) => ({ syncStatus: domain.syncStatus })),
      ),
      customDomains: instance.domains.customDomains.pipe(
        Query.map((domain) => ({ syncStatus: domain.syncStatus })),
      ),
    },
  };
});

const enableServiceCdn = Query.fn((serviceId: string, environmentId: string) =>
  edgeConfigFields(Railway.enableServiceCdn({ input: { environmentId, serviceId } })),
);

const updateServiceEdgeConfig = Query.fn((input: UpdateServiceEdgeConfigInput) =>
  edgeConfigFields(Railway.updateServiceEdgeConfig({ input })),
);

const disableServiceCdn = Query.fn((serviceId: string, environmentId: string) =>
  Railway.disableServiceCdn({ input: { environmentId, serviceId } }),
);

export class CdnPublicDomainPending extends Data.TaggedError(
  "Railway.Website.CdnPublicDomainPending",
)<{ serviceId: string; environmentId: string }> {
  override get message(): string {
    return `Railway service ${this.serviceId} in environment ${this.environmentId} has no active public domain for the CDN yet.`;
  }
}

export class CdnConfigurationPending extends Data.TaggedError(
  "Railway.Website.CdnConfigurationPending",
)<{ serviceId: string; environmentId: string }> {
  override get message(): string {
    return `Railway has not applied the CDN caching configuration for service ${this.serviceId} in environment ${this.environmentId} yet.`;
  }
}

const getConfig = (serviceId: string, environmentId: string) =>
  readEdgeConfig(serviceId, environmentId).pipe(
    Effect.map((edgeConfig) => edgeConfig ?? undefined),
    Effect.catchTag("RailwayNotFound", () => Effect.undefined),
  );

const getReadyConfig = (serviceId: string, environmentId: string) =>
  readEdgeConfigAndDomains(serviceId, environmentId).pipe(
    Effect.flatMap((instance) =>
      [...instance.domains.serviceDomains, ...instance.domains.customDomains].some(
        (domain) => domain.syncStatus === "ACTIVE" || domain.syncStatus === "UNSPECIFIED",
      )
        ? Effect.succeed(instance.edgeConfig ?? undefined)
        : Effect.fail(new CdnPublicDomainPending({ serviceId, environmentId })),
    ),
    Effect.retry({
      while: (error) => error._tag === "Railway.Website.CdnPublicDomainPending",
      times: 6,
      schedule: Schedule.spaced("3 seconds"),
    }),
  );

const disableIfCaching = Effect.fn(function* (serviceId: string, environmentId: string) {
  const current = yield* getConfig(serviceId, environmentId);
  if (!cachingOn(current)) return;
  yield* writeEdgeSetting({
    send: disableServiceCdn(serviceId, environmentId),
    observe: getConfig(serviceId, environmentId),
    matches: (after) => !cachingOn(after),
  });
});

export const CdnProvider = () =>
  Provider.succeed(Cdn, {
    stables: ["serviceId", "environmentId", "edgeConfigId"],
    nuke: { dependsOn: ["Railway.Service"] },

    diff: Effect.fn(function* ({ news, output }) {
      if (news === undefined || output === undefined) return undefined;
      if (Output.isExpr(news) || !("service" in news) || !("environment" in news)) {
        return { action: "replace" as const, deleteFirst: true };
      }
      const { service, environment: _environment, ...rest } = news;
      const serviceId = idOf(service, "serviceId");
      if (
        idPending(service, "serviceId") ||
        placementChanged(news, output) ||
        (serviceId !== undefined && serviceId !== output.serviceId)
      ) {
        return { action: "replace" as const, deleteFirst: true };
      }
      if (!isResolved<Omit<CdnProps, "service" | "environment">>(rest) || !output.enabled) {
        return { action: "update" as const };
      }
      const desired = cachingInput(rest);
      if (
        output.htmlCaching !== desired.htmlCaching ||
        output.purgeOnDeploy !== desired.purgeOnDeploy ||
        output.defaultTtlSeconds !== desired.defaultTtlSeconds
      ) {
        return { action: "update" as const };
      }
      return { action: "noop" as const };
    }),

    list: () => Effect.succeed([]),

    read: Effect.fn(function* ({ olds, output, previous }) {
      const serviceId = output?.serviceId ?? idOf(olds?.service, "serviceId");
      const environmentId = output?.environmentId ?? environmentIdOf(olds?.environment);
      if (serviceId === undefined || environmentId === undefined) return undefined;
      const isPrevious =
        previous?.serviceId === serviceId && previous.environmentId === environmentId;
      if (output === undefined && isPrevious) return undefined;
      const current = yield* getConfig(serviceId, environmentId);
      if (current === undefined || (output === undefined && !cachingOn(current))) {
        return undefined;
      }
      const attrs = attributesOf(serviceId, environmentId, current);
      // Railway CDN enablement carries no ownership marker, so an unrecorded one requires `--adopt`.
      return output !== undefined ? attrs : Unowned(attrs);
    }),

    reconcile: Effect.fn(function* ({ id, fqn, news, output }) {
      const serviceId = idOf(news.service, "serviceId") ?? output?.serviceId ?? "";
      const environmentId = environmentIdOf(news.environment) ?? output?.environmentId ?? "";
      if (serviceId.length === 0 || environmentId.length === 0) {
        return yield* new CdnServiceMissing({
          message: "Railway.Website.Cdn requires a Service and environment.",
        });
      }
      const config = { caching: cachingInput(news) };
      let current = yield* getReadyConfig(serviceId, environmentId);
      const adopt = yield* resolveAdopt(fqn);
      if (output === undefined && cachingOn(current) && !adopt) {
        return yield* new OwnedBySomeoneElse({
          message:
            `Cannot enable Railway.Website.Cdn for service '${serviceId}': CDN caching is ` +
            `already enabled on this service (${current?.id ?? serviceId}) outside Alchemy ` +
            "state. Disable it first, or deploy again with --adopt to take it over.",
          resourceType: "Railway.Website.Cdn",
          logicalId: id,
          physicalName: serviceId,
        });
      }
      let enabledHere = false;
      return yield* Effect.gen(function* () {
        if (!cachingOn(current)) {
          enabledHere = output === undefined;
          current = yield* writeEdgeSetting({
            send: enableServiceCdn(serviceId, environmentId),
            observe: getConfig(serviceId, environmentId),
            matches: cachingOn,
          });
        }
        const caching = current?.caching;
        const changed =
          caching?.htmlCaching !== config.caching.htmlCaching ||
          caching?.purgeOnDeploy !== config.caching.purgeOnDeploy ||
          caching?.defaultTtlSeconds !== config.caching.defaultTtlSeconds;
        if (changed) {
          current = yield* writeEdgeSetting({
            send: updateServiceEdgeConfig({ serviceId, environmentId, config }),
            observe: getConfig(serviceId, environmentId),
            matches: (after) => cachingMatches(after, config.caching),
          });
        }
        const enabled =
          current !== undefined && cachingMatches(current, config.caching)
            ? current
            : yield* getConfig(serviceId, environmentId).pipe(
                Effect.flatMap((observed) =>
                  observed !== undefined && cachingMatches(observed, config.caching)
                    ? Effect.succeed(observed)
                    : Effect.fail(new CdnConfigurationPending({ serviceId, environmentId })),
                ),
                Effect.retry({
                  while: (error) => error._tag === "Railway.Website.CdnConfigurationPending",
                  times: 6,
                  schedule: Schedule.spaced("2 seconds"),
                }),
              );
        return attributesOf(serviceId, environmentId, enabled);
      }).pipe(
        Effect.onExit((exit) =>
          Exit.isSuccess(exit) || !enabledHere
            ? Effect.void
            : Effect.uninterruptible(
                disableIfCaching(serviceId, environmentId).pipe(
                  Effect.catchCause((cause) =>
                    Effect.logWarning(
                      `Failed to roll back Railway CDN enablement for service ${serviceId}`,
                      cause,
                    ),
                  ),
                ),
              ),
        ),
      );
    }),

    delete: Effect.fn(function* ({ output }) {
      if (output === undefined) return;
      yield* disableIfCaching(output.serviceId, output.environmentId);
    }),
  });

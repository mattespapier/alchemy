import { Query } from "@distilled.cloud/core/query";
import { Railway } from "@distilled.cloud/railway";
import * as Data from "effect/Data";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";

/** A comparison of one request attribute. `key` names the header for `http.header`. */
export type EdgeRuleCondition =
  | { attr: "ipv4.src"; op: "eq" | "neq"; value: string }
  | { attr: "ipv4.src"; op: "in" | "not_in"; value: string[] }
  | { attr: "http.host"; op: "eq" | "neq" | "matches"; value: string }
  | { attr: "http.host"; op: "in"; value: string[] }
  | { attr: "http.path"; op: "eq" | "neq" | "contains" | "matches"; value: string }
  | {
      attr: "http.header";
      key: string;
      op: "eq" | "neq" | "contains" | "matches";
      value: string;
    };

/** A condition, or conditions nested under `and`, `or` or `not` (four levels at most). */
export type EdgeRuleExpression =
  | EdgeRuleCondition
  | { and: EdgeRuleExpression[] }
  | { or: EdgeRuleExpression[] }
  | { not: EdgeRuleExpression };

/** What Railway does with a matching request. */
export type EdgeRuleAction =
  | { action: "block"; params?: { status?: number; body?: string } }
  | { action: "allow" }
  | { action: "challenge" }
  | {
      action: "redirect";
      params:
        | {
            host: string;
            status?: 301 | 302 | 307 | 308;
            preserve_path?: boolean;
            preserve_query?: boolean;
          }
        | { location: string; status?: 301 | 302 | 307 | 308 };
    }
  | { action: "cache_override"; params: { ttl_seconds: number } | { bypass: true } };

/**
 * One edge rule, in Railway's ruleset JSON.
 *
 * @see https://docs.railway.com/networking/edge-rules#edit-rules-as-json
 */
export interface EdgeRule {
  /** Rule name, up to 256 characters. */
  description?: string;
  /** Unique evaluation order; lower runs first. */
  priority: number;
  /**
   * Whether Railway evaluates the rule.
   * @default true
   */
  enabled?: boolean;
  /** The match expression. */
  if: EdgeRuleExpression;
  /** The action for a matching request. */
  then: EdgeRuleAction;
  /** Stable rule id. Omit it and Railway assigns a `rul_` id. */
  id?: string;
}

/** One problem Railway found in an edge ruleset. */
export interface EdgeRuleDiagnostic {
  readonly code: string;
  readonly message: string;
  readonly path: string;
}

/**
 * Railway refused the `edgeRules` ruleset (`validateServiceEdgeRules`
 * returned diagnostics). Leaves existing edge rules unchanged.
 */
export class ServiceEdgeRulesInvalid extends Data.TaggedError("Railway.ServiceEdgeRulesInvalid")<{
  serviceId: string;
  diagnostics: ReadonlyArray<EdgeRuleDiagnostic>;
}> {
  override get message() {
    return `Railway refused the edge rules of service ${this.serviceId}: ${this.diagnostics
      .map((d) => `${d.path}: ${d.message}`)
      .join("; ")}`;
  }
}

/**
 * Edge rules need an applied public domain on the service. None became active
 * within the wait.
 */
export class ServiceEdgeDomainPending extends Data.TaggedError("Railway.ServiceEdgeDomainPending")<{
  serviceId: string;
  environmentId: string;
}> {
  override get message() {
    return `Railway service ${this.serviceId} in environment ${this.environmentId} has no active public domain, which edge settings need.`;
  }
}

const readEdge = Query.fn((environmentId: string, serviceId: string) => {
  const instance = Railway.serviceInstance({ environmentId, serviceId });
  return {
    edgeConfig: instance.edgeConfig.pipe(
      Query.map((config) => ({
        edgeRules: config.edgeRules,
      })),
    ),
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

type ObservedEdge = {
  readonly edgeRules: unknown;
  readonly domainApplied: boolean;
};

const observeEdge = (environmentId: string, serviceId: string) =>
  readEdge(environmentId, serviceId).pipe(
    Effect.map((instance): ObservedEdge => ({
      edgeRules: instance.edgeConfig?.edgeRules ?? null,
      domainApplied: [...instance.domains.serviceDomains, ...instance.domains.customDomains].some(
        (domain) => domain.syncStatus === "ACTIVE" || domain.syncStatus === "UNSPECIFIED",
      ),
    })),
  );

const observeEdgeWithDomain = (environmentId: string, serviceId: string) =>
  observeEdge(environmentId, serviceId).pipe(
    Effect.repeat({
      until: (observed) => observed.domainApplied,
      times: 10,
      schedule: Schedule.spaced("3 seconds"),
    }),
    Effect.filterOrFail(
      (observed) => observed.domainApplied,
      () => new ServiceEdgeDomainPending({ serviceId, environmentId }),
    ),
  );

// `edgeRules` is a JSON scalar in Railway's schema.
const decodeRuleset = Schema.decodeUnknownOption(
  Schema.Struct({ rules: Schema.Array(Schema.Record(Schema.String, Schema.Unknown)) }),
);

const observedRules = (edgeRules: unknown): ReadonlyArray<Readonly<Record<string, unknown>>> =>
  decodeRuleset(edgeRules).pipe(
    Option.map((ruleset) => ruleset.rules),
    Option.getOrElse(() => []),
  );

const fields = (value: object): ReadonlyMap<string, unknown> => new Map(Object.entries(value));

// A field the desired rule leaves out must be absent or null in Railway's copy, so removing
// an override is a change.
const sameJson = (observed: unknown, desired: unknown): boolean => {
  if (Array.isArray(desired)) {
    return (
      Array.isArray(observed) &&
      observed.length === desired.length &&
      desired.every((item, index) => sameJson(observed[index], item))
    );
  }
  if (desired !== null && typeof desired === "object") {
    if (observed === null || typeof observed !== "object" || Array.isArray(observed)) return false;
    const live = fields(observed);
    const wanted = fields(desired);
    return [...new Set([...live.keys(), ...wanted.keys()])].every((key) => {
      const value = wanted.get(key);
      return value === undefined ? live.get(key) == null : sameJson(live.get(key), value);
    });
  }
  return observed === desired;
};

const byPriority = <T extends { readonly priority?: unknown }>(rules: ReadonlyArray<T>) =>
  [...rules].sort((a, b) => Number(a.priority) - Number(b.priority));

const sameRule = (
  observed: Readonly<Record<string, unknown>> | undefined,
  desired: EdgeRule,
): boolean => {
  if (observed === undefined) return false;
  // Railway assigns an id to a rule that has none.
  const { id, ...rest } = observed;
  return sameJson(
    { ...rest, enabled: rest.enabled ?? true, ...(desired.id === undefined ? {} : { id }) },
    { ...desired, enabled: desired.enabled ?? true },
  );
};

const sameEdgeRules = (observed: unknown, desired: ReadonlyArray<EdgeRule>) => {
  const live = byPriority(observedRules(observed));
  const wanted = byPriority(desired);
  return (
    live.length === wanted.length && wanted.every((rule, index) => sameRule(live[index], rule))
  );
};

const validateEdgeRules = Query.fn(
  (input: { environmentId: string; serviceId: string; edgeRules: unknown }) =>
    Railway.validateServiceEdgeRules({ input }).pipe(
      Query.map((d) => ({ code: d.code, message: d.message, path: d.path })),
    ),
);

const updateEdgeRules = Query.fn(
  (input: { environmentId: string; serviceId: string; edgeRules: unknown }) => ({
    id: Railway.updateServiceEdgeRules({ input }).id,
  }),
);

const EDGE_SETTING_WRITE_RESENDS = 4;

/**
 * Write an edge setting, resending `RailwayRequestProcessingError` (intermittent right
 * after a deploy in the same environment) with 2, 4, 8 and 16 second waits. Re-reads
 * after each wait so a setting Railway already applied is not rewritten.
 */
export const writeEdgeSetting = Effect.fn(function* <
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

/**
 * Sync edge rules from one read of the service's edge settings.
 * `undefined` leaves them untouched; `null` or `[]` clears them.
 */
export const syncServiceEdge = Effect.fn(function* (input: {
  environmentId: string;
  serviceId: string;
  edgeRules: ReadonlyArray<EdgeRule> | null | undefined;
}) {
  if (input.edgeRules === undefined) return false;
  const observed = yield* observeEdge(input.environmentId, input.serviceId);
  const desired = input.edgeRules ?? [];
  if (sameEdgeRules(observed.edgeRules, desired)) return false;
  if (!observed.domainApplied) {
    yield* observeEdgeWithDomain(input.environmentId, input.serviceId);
  }
  const edgeRules = desired.length === 0 ? null : { version: 1, rules: desired };
  if (edgeRules !== null) {
    const diagnostics = yield* validateEdgeRules({
      environmentId: input.environmentId,
      serviceId: input.serviceId,
      edgeRules,
    });
    if (diagnostics.length > 0) {
      return yield* new ServiceEdgeRulesInvalid({ serviceId: input.serviceId, diagnostics });
    }
  }
  yield* writeEdgeSetting({
    send: updateEdgeRules({
      environmentId: input.environmentId,
      serviceId: input.serviceId,
      edgeRules,
    }),
    observe: observeEdge(input.environmentId, input.serviceId),
    matches: (after) => sameEdgeRules(after.edgeRules, desired),
  });
  return true;
});

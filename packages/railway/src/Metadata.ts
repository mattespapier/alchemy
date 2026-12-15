import { createPhysicalName } from "alchemy/PhysicalName";
import { ResourceContext } from "alchemy/ResourceContext";
import { Stack } from "alchemy/Stack";
import { Stage } from "alchemy/Stage";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

/**
 * Railway has no labels. Ownership is stamped into the physical name via
 * `createPhysicalName` (lowercase, max 32, leading letter). Railway's
 * `projectCreate` rejects longer generated names (`Invalid project name`).
 * `list()` also requires ownership by an Alchemy named partial, since a person can
 * choose a name of the same shape.
 */
export const RAILWAY_NAME_MAX_LENGTH = 32;

/**
 * Railway generates `{serviceName}-{environmentName}.up.railway.app` on
 * `serviceDomainCreate`. That first DNS label must be ≤ 63 characters
 * (`32 + 1 + 32 = 65` fails with "please try again"). Extra environments
 * stay shorter so a 32-char service name still fits.
 */
export const RAILWAY_ENVIRONMENT_NAME_MAX_LENGTH = 24;

const clipName = (raw: string, maxLength: number) => {
  const clipped = raw.length > maxLength ? raw.slice(0, maxLength) : raw;
  const forced = /^[a-z]/.test(clipped) ? clipped : `r${clipped}`.slice(0, maxLength);
  return forced.replace(/-+$/g, "") || "r";
};

/**
 * Railway Project / Service / Volume / Variable physical names:
 * `createPhysicalName({ lowercase: true, maxLength: 32 })`, then force a
 * leading letter (`r` prefix if needed). Unique per workspace.
 */
export const createRailwayName = Effect.fn(function* (id: string) {
  const raw = yield* createPhysicalName({
    id,
    lowercase: true,
    maxLength: RAILWAY_NAME_MAX_LENGTH,
  });
  return clipName(raw, RAILWAY_NAME_MAX_LENGTH);
});

/**
 * Like {@link createRailwayName}, or `undefined` when running outside a
 * resource context (such as `alchemy nuke`, where no stage-derived physical
 * name exists).
 */
export const optionalRailwayName = Effect.fn(function* (id: string) {
  const stack = yield* Effect.serviceOption(Stack);
  const stage = yield* Effect.serviceOption(Stage);
  const resource = yield* Effect.serviceOption(ResourceContext);
  if (
    Option.isNone(stack) ||
    Option.isNone(stage) ||
    Option.isNone(resource) ||
    resource.value.instanceId.length === 0
  ) {
    return undefined;
  }
  return yield* createRailwayName(id).pipe(
    Effect.provideService(Stack, stack.value),
    Effect.provideService(Stage, stage.value),
    Effect.provideService(ResourceContext, resource.value),
  );
});

/** Extra-environment names. See {@link RAILWAY_ENVIRONMENT_NAME_MAX_LENGTH}. */
export const createRailwayEnvironmentName = Effect.fn(function* (id: string) {
  const raw = yield* createPhysicalName({
    id,
    lowercase: true,
    maxLength: RAILWAY_ENVIRONMENT_NAME_MAX_LENGTH,
  });
  return clipName(raw, RAILWAY_ENVIRONMENT_NAME_MAX_LENGTH);
});

/**
 * Sanitize a user-supplied Railway name: lowercase, DNS-compatible
 * (`[a-z0-9-]`), force a leading letter, max 32 chars.
 */
const sanitizeTo = (name: string, maxLength: number): string => {
  const lowered = name
    .toLowerCase()
    .replace(/[^a-z0-9-]+/g, "-")
    .replace(/-+/g, "-")
    .replace(/^-+|-+$/g, "");
  return clipName(lowered.length === 0 ? "r" : lowered, maxLength);
};

export const sanitizeRailwayName = (name: string): string =>
  sanitizeTo(name, RAILWAY_NAME_MAX_LENGTH);

export const sanitizeRailwayEnvironmentName = (name: string): string =>
  sanitizeTo(name, RAILWAY_ENVIRONMENT_NAME_MAX_LENGTH);

export const sanitize = sanitizeRailwayName;

/**
 * True when `name` has the shape {@link createRailwayName} generates (pass
 * {@link RAILWAY_ENVIRONMENT_NAME_MAX_LENGTH} for
 * {@link createRailwayEnvironmentName}).
 */
export const matchesAlchemyPhysicalName = (
  name: string | undefined,
  maxLength: number = RAILWAY_NAME_MAX_LENGTH,
): boolean => {
  if (name === undefined || name.length > maxLength || !/^[a-z][a-z0-9-]*$/.test(name)) {
    return false;
  }
  if (/-.*-.*-[a-z2-7]{16}$/.test(name)) return true;
  if (name.length < maxLength) return false;
  if (/[a-z2-7]{24}$/.test(name)) return true;
  return /^r[^a-z]/.test(name) && /(-.*-.*-[a-z2-7]{15}|[a-z2-7]{23})$/.test(name);
};

/**
 * True for an extra environment's generated name. Older extra environments were
 * named by {@link createRailwayName}, so both shapes count.
 */
export const matchesAlchemyEnvironmentName = (name: string | undefined): boolean =>
  matchesAlchemyPhysicalName(name, RAILWAY_ENVIRONMENT_NAME_MAX_LENGTH) ||
  matchesAlchemyPhysicalName(name);

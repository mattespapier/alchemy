import { unwrapRedactedMarker } from "alchemy/RuntimeContext";
import * as Config from "effect/Config";

/**
 * A connection URI from configuration, `""` when unset. Alchemy binds the
 * URI Redacted, so its marker is unwrapped like any `Config` read of a
 * bound secret.
 */
export const envUri = (key: string): Config.Config<string> =>
  Config.String(key).pipe(Config.map(unwrapRedactedMarker), Config.withDefault(""));

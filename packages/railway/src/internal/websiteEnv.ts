import type * as Output from "alchemy/Output";
import * as Redacted from "effect/Redacted";

export const buildEnvRecord = (
  env:
    | Record<string, string | Redacted.Redacted<string> | Output.Output<string | undefined>>
    | undefined,
): Record<string, string | Output.Output<string | undefined>> | undefined => {
  if (env === undefined) return undefined;
  const entries = Object.entries(env).filter(
    (entry): entry is [string, string | Output.Output<string | undefined>] =>
      !Redacted.isRedacted(entry[1]),
  );
  return entries.length === 0 ? undefined : Object.fromEntries(entries);
};

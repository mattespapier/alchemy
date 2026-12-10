import { Environment } from "@alchemy.run/railway/ProjectEnvironment";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import { suiteProject } from "../suiteProject.ts";

/**
 * Optional shared partition environment provided by an `inPartition` case.
 * When absent, {@link ActivePartition} falls back to {@link Partition}.
 */
export class SuiteEnvironment extends Context.Service<
  SuiteEnvironment,
  { readonly environmentId: string; readonly projectId: string }
>()("SuiteEnvironment") {}

/**
 * Shared live-test project. This is the cached Effect from
 * `suiteProject`, not a stack Resource — so `stack.destroy()` cannot
 * delete it.
 */
export const Site = suiteProject;

/**
 * Empty extra environment on the suite project. Do not retain — destroy
 * removes the partition. Do not pass `sourceEnvironmentId`.
 */
export const Partition = Environment("Partition", { project: Site });

/** Shared partition when {@link SuiteEnvironment} is provided, else {@link Partition}. */
export const ActivePartition = Effect.gen(function* () {
  const env = yield* Effect.serviceOption(SuiteEnvironment);
  if (Option.isSome(env)) return env.value;
  return yield* Partition;
});

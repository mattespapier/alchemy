import * as Railway from "@alchemy.run/railway";
import { PLACEHOLDER_STAGE } from "alchemy/Alchemist/Operations";
import * as Provider from "alchemy/Provider";
import { Stack } from "alchemy/Stack";
import { Stage } from "alchemy/Stage";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";

// `alchemy nuke` builds providers under a placeholder stage, so every stage's claim is another
// stage's partial to it.
export const nukeContext = Effect.map(Effect.context<never>(), (context) =>
  Context.add(
    Context.add(context, Stack, {
      name: "nuke",
      stage: PLACEHOLDER_STAGE,
      resources: {},
      bindings: {},
      actions: {},
    }),
    Stage,
    PLACEHOLDER_STAGE,
  ),
);

export const listedIds = Effect.gen(function* () {
  const [environmentProvider, projectProvider] = yield* Effect.all([
    Provider.findProvider(Railway.Environment),
    Provider.findProvider(Railway.Project),
  ]);
  const [environments, projects] = yield* Effect.all(
    [environmentProvider.list(), projectProvider.list()],
    { concurrency: 2 },
  );
  return {
    environments: environments.map((row) => row.environmentId),
    projects: projects.map((row) => row.projectId),
  };
});

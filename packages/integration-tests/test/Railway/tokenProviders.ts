import { fromCredentials } from "@alchemy.run/railway/Environment";
import { Project, ProjectProvider } from "@alchemy.run/railway/Project";
import { Environment, EnvironmentProvider } from "@alchemy.run/railway/ProjectEnvironment";
import { Providers as RailwayProviders } from "@alchemy.run/railway/Providers";
import { Service } from "@alchemy.run/railway/Service";
import { ServiceProvider } from "@alchemy.run/railway/ServiceProvider";
import { Variable, VariableProvider } from "@alchemy.run/railway/Variable";
import { CredentialsFromToken, GraphQLLive } from "@distilled.cloud/railway";
import * as Provider from "alchemy/Provider";
import { Random, RandomProvider } from "alchemy/Random";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";

/** The Railway API with one given token in place of the profile's. */
export const railwayWith = (token: string, tokenKind: "project" | "account") =>
  Layer.mergeAll(GraphQLLive, FetchHttpClient.layer).pipe(
    Layer.provideMerge(CredentialsFromToken({ token: Redacted.make(token), tokenKind })),
  );

/** Project, Environment, Service and Variable providers that call Railway through `railway`. */
export const providersWith = (railway: ReturnType<typeof railwayWith>) =>
  Layer.effect(
    RailwayProviders,
    Provider.collection([Project, Environment, Service, Variable, Random]),
  ).pipe(
    Layer.provide(
      Layer.mergeAll(
        ProjectProvider(),
        EnvironmentProvider(),
        ServiceProvider(),
        VariableProvider(),
        RandomProvider(),
      ),
    ),
    Layer.provideMerge(fromCredentials()),
    Layer.provideMerge(railway),
  );

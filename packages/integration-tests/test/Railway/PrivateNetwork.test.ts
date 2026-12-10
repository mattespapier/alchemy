import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import type { EnvironmentConfig } from "@distilled.cloud/railway";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import { adopt as adoptPolicy } from "alchemy/AdoptPolicy";
import * as Provider from "alchemy/Provider";
import * as Effect from "effect/Effect";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import { testName } from "../names.ts";
import { makeRailwayPartitionTest } from "./railwayTest.ts";
import { deleteServiceAndWait } from "./serviceQueries.ts";
import { suitePartition } from "./suiteProject.ts";

const {
  test,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest({ providers: Railway.providers() }, "PrivateNetwork");

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const NetworkConfig = Schema.Struct({
  privateNetworkDisabled: Schema.optional(Schema.NullOr(Schema.Boolean)),
  services: Schema.optional(
    Schema.NullOr(
      Schema.Record(
        Schema.String,
        Schema.NullOr(
          Schema.Struct({
            networking: Schema.optional(
              Schema.NullOr(
                Schema.Struct({
                  privateNetworkEndpoint: Schema.optional(Schema.NullOr(Schema.String)),
                  serviceDomains: Schema.optional(
                    Schema.NullOr(Schema.Record(Schema.String, Schema.Unknown)),
                  ),
                }),
              ),
            ),
          }),
        ),
      ),
    ),
  ),
});

const readEnvironmentConfig = Query.fn((id: string) => ({
  config: RailwayApi.environment({ id }).config,
}));

const createService = Query.fn(
  (input: { projectId: string; environmentId: string; name: string; image: string }) => {
    const service = RailwayApi.serviceCreate({
      input: {
        projectId: input.projectId,
        environmentId: input.environmentId,
        name: input.name,
        source: { image: input.image },
      },
    });
    return { id: service.id, name: service.name };
  },
);

const commitEnvironmentPatch = Query.fn((environmentId: string, patch: EnvironmentConfig) =>
  RailwayApi.environmentPatchCommit({ environmentId, patch }),
);

const readPrivateNetworks = Query.fn((environmentId: string) =>
  RailwayApi.privateNetworks({ environmentId }).pipe(
    Query.map((network) => ({
      publicId: network.publicId,
      name: network.name,
      dnsName: network.dnsName,
      deletedAt: network.deletedAt,
    })),
  ),
);

const readEnvironmentPatches = Query.fn((environmentId: string) =>
  RailwayApi.environmentPatches({ environmentId, first: 5 }).pipe(
    Query.map((patch) => ({ status: patch.status, lastAppliedError: patch.lastAppliedError })),
  ),
);

const readPrivateNetworkEndpoint = Query.fn(
  (input: { environmentId: string; privateNetworkId: string; serviceId: string }) =>
    RailwayApi.privateNetworkEndpoint(input).pipe(
      Query.map((endpoint) => ({
        publicId: endpoint.publicId,
        dnsName: endpoint.dnsName,
        deletedAt: endpoint.deletedAt,
        syncStatus: endpoint.syncStatus,
      })),
    ),
);

const readConfig = Effect.fn(function* (environmentId: string) {
  const environment = yield* readEnvironmentConfig(environmentId);
  return {
    config: yield* Schema.decodeUnknownEffect(NetworkConfig)(environment.config),
  };
});

const networkStack = (
  partition: typeof sharedPartition | typeof suitePartition = sharedPartition,
) =>
  Effect.gen(function* () {
    const { project, environment } = yield* partition;
    const network = yield* Railway.PrivateNetwork("Mesh", { environment });
    return { project, environment, network };
  });

const unsupportedName = (
  name: string,
  partition: typeof sharedPartition | typeof suitePartition = sharedPartition,
) =>
  Effect.gen(function* () {
    const { environment } = yield* partition;
    return yield* Railway.PrivateNetwork("UnsupportedMesh", { environment, name });
  });

const readEndpoint = (input: {
  environmentId: string;
  privateNetworkId: string;
  serviceId: string;
}) =>
  readPrivateNetworkEndpoint(input).pipe(
    Effect.catchTag("RailwayNotFound", () => Effect.succeed(null)),
    Effect.map((endpoint) =>
      endpoint?.deletedAt == null &&
      endpoint?.syncStatus !== "DELETED" &&
      endpoint?.syncStatus !== "DELETING"
        ? endpoint
        : null,
    ),
  );

const waitForEndpoint = (input: Parameters<typeof readEndpoint>[0], dnsName?: string) =>
  readEndpoint(input).pipe(
    Effect.repeat({
      schedule: Schedule.spaced("4 seconds"),
      times: 10,
      until: (endpoint) =>
        endpoint != null && (dnsName === undefined || endpoint.dnsName === dnsName),
    }),
    Effect.tap((endpoint) =>
      Effect.sync(() => {
        expect(endpoint).not.toBeNull();
        if (dnsName !== undefined) expect(endpoint?.dnsName).toBe(dnsName);
      }),
    ),
  );

const tags = [
  "provider:railway",
  "provider:railway:privatenetwork",
  "provider:railway:project",
  "provider:railway:projectenvironment",
  "live",
];

inPartition(
  "private network manages an already-enabled environment and leaves it enabled",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const partition = yield* sharedPartition;
      const environmentId = partition.environment.environmentId;
      const before = yield* readConfig(environmentId);
      expect(before.config.privateNetworkDisabled ?? false).toBe(false);

      for (const name of ["backend", "legacy-network"]) {
        const rejected = yield* stack.deploy(unsupportedName(name)).pipe(Effect.flip);
        expect(rejected).toMatchObject({
          _tag: "Railway.PrivateNetworkNameUnsupported",
          resourceName: name,
        });
      }

      const created = yield* stack.deploy(networkStack());
      expect(created.network.name).toBe("railway");
      expect(created.network.environmentId).toBe(environmentId);
      expect(created.network.projectId).toBe(partition.project.projectId);
      expect(created.network.previousPrivateNetworkDisabled).toBe(false);
      const enabled = yield* readConfig(environmentId);
      expect(enabled.config.privateNetworkDisabled ?? false).toBe(false);
      const networks = yield* readPrivateNetworks(environmentId);
      expect(
        networks.find(
          (network) => network.publicId === created.network.publicId && network.deletedAt == null,
        ),
      ).toMatchObject({ name: "railway", dnsName: created.network.dnsName });

      // Nuke must never be handed the platform network.
      const provider = yield* Provider.findProvider(Railway.PrivateNetwork);
      const listed = (yield* provider.list()).map((network) => network.publicId);
      expect(listed).not.toContain(created.network.publicId);

      const repeated = yield* stack.deploy(networkStack());
      expect(repeated.network.publicId).toBe(created.network.publicId);
      expect((yield* readConfig(environmentId)).config).toEqual(enabled.config);

      const moved = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const network = yield* Railway.PrivateNetwork("Mesh", { environment: project });
          return { environment, network };
        }),
      );
      expect(moved.network.environmentId).toBe(partition.project.environmentId);
      expect(moved.network.publicId).not.toBe(created.network.publicId);
      // Compare the config itself rather than the etag to confirm no patch ran.
      const left = yield* readConfig(environmentId);
      expect(left.config).toEqual(enabled.config);

      // Removing the resource restores the captured (enabled) setting: no patch.
      yield* stack.destroy();
      const after = yield* readConfig(environmentId);
      expect(after.config).toEqual(enabled.config);
      expect(after.config.privateNetworkDisabled ?? false).toBe(false);
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.orDie)), logLevel),
  { tags, timeout: 240_000, exclusive: "railway:suite-primary" },
);

// Permanent Railway behavior: `environmentPatchCommit({ patch: {
// privateNetworkDisabled: true } })` returns patch status `COMMITTED` with
// `lastAppliedError: null`, but `environment.config.privateNetworkDisabled`
// stays `false`, so the disabled precondition cannot be established on Railway.
test.provider.skip(
  "private network enables the environment and restores its previous disabled flag",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const partition = yield* stack.deploy(suitePartition);
      const environmentId = partition.environment.environmentId;
      const service = yield* Effect.acquireRelease(
        createService({
          projectId: partition.project.projectId,
          environmentId,
          name: testName("private-network-disable-fixture"),
          image: "nginx:alpine",
        }),
        (service) => deleteServiceAndWait(service.id, environmentId).pipe(Effect.orDie),
      );
      const [platformNetwork] = yield* readPrivateNetworks(environmentId);
      yield* waitForEndpoint({
        environmentId,
        privateNetworkId: platformNetwork!.publicId,
        serviceId: service.id,
      });
      const disablePatch = yield* commitEnvironmentPatch(environmentId, {
        privateNetworkDisabled: true,
      });
      yield* Effect.logInfo("Private-network disable commit", { disablePatch });
      const disabled = yield* readConfig(environmentId).pipe(
        Effect.repeat({
          schedule: Schedule.spaced("1 second"),
          times: 8,
          until: ({ config }) => config.privateNetworkDisabled === true,
        }),
      );
      yield* Effect.logInfo("Private-network disabled state", {
        privateNetworkDisabled: disabled.config.privateNetworkDisabled,
        patches: yield* readEnvironmentPatches(environmentId),
        networks: yield* readPrivateNetworks(environmentId),
      });
      expect(disabled.config.privateNetworkDisabled).toBe(true);

      for (const name of ["backend", "legacy-network"]) {
        const rejected = yield* stack
          .deploy(unsupportedName(name, suitePartition))
          .pipe(Effect.flip);
        expect(rejected).toMatchObject({
          _tag: "Railway.PrivateNetworkNameUnsupported",
          resourceName: name,
        });
      }
      expect((yield* readConfig(environmentId)).config).toEqual(disabled.config);

      const created = yield* stack.deploy(networkStack(suitePartition));
      expect(created.network.name).toBe("railway");
      expect(created.network.environmentId).toBe(environmentId);
      expect(created.network.projectId).toBe(partition.project.projectId);
      expect(created.network.previousPrivateNetworkDisabled).toBe(true);
      const enabled = yield* readConfig(environmentId);
      expect(enabled.config.privateNetworkDisabled).toBe(false);
      const networks = yield* readPrivateNetworks(environmentId);
      expect(
        networks.find(
          (network) => network.publicId === created.network.publicId && network.deletedAt == null,
        ),
      ).toMatchObject({ name: "railway", dnsName: created.network.dnsName });

      const repeated = yield* stack.deploy(networkStack(suitePartition));
      expect(repeated.network.publicId).toBe(created.network.publicId);
      expect(repeated.network.previousPrivateNetworkDisabled).toBe(true);
      expect((yield* readConfig(environmentId)).config).toEqual(enabled.config);

      const retained = yield* stack.deploy(suitePartition);
      expect(retained.environment.environmentId).toBe(environmentId);
      const restored = yield* readConfig(environmentId);
      expect(restored.config.privateNetworkDisabled).toBe(true);
    }).pipe(Effect.scoped, Effect.ensuring(stack.destroy().pipe(Effect.orDie)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:privatenetwork",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 240_000,
  },
);

const deployServiceInstance = Query.fn((environmentId: string, serviceId: string) =>
  RailwayApi.serviceInstanceDeploy({ environmentId, serviceId }),
);

const setPrefix = (environmentId: string, serviceId: string, prefix: string | null) =>
  commitEnvironmentPatch(environmentId, {
    services: { [serviceId]: { networking: { privateNetworkEndpoint: prefix } } },
  });

const endpointTags = [
  "provider:railway",
  "provider:railway:privatenetwork",
  "provider:railway:privatenetworkendpoint",
  "provider:railway:project",
  "provider:railway:projectenvironment",
  "live",
];

const withService = <A, E, R>(
  input: { projectId: string; environmentId: string; name: string },
  use: (service: { id: string; name: string }) => Effect.Effect<A, E, R>,
) =>
  Effect.acquireUseRelease(
    createService({
      projectId: input.projectId,
      environmentId: input.environmentId,
      name: input.name,
      image: "nginx:alpine",
    }),
    use,
    (service) => deleteServiceAndWait(service.id, input.environmentId).pipe(Effect.orDie),
  );

// Railway lists a service's endpoint once its instance deploys.
const ensureEndpoint = (input: Parameters<typeof readEndpoint>[0]) =>
  Effect.gen(function* () {
    if ((yield* readEndpoint(input)) === null) {
      yield* deployServiceInstance(input.environmentId, input.serviceId);
    }
    return yield* waitForEndpoint(input);
  });

inPartition(
  "private endpoint updates platform DNS and restores only its own changes",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const base = yield* stack.deploy(networkStack());
      const environmentId = base.environment.environmentId;

      yield* withService(
        {
          projectId: base.project.projectId,
          environmentId,
          name: testName("endpoint-fixture"),
        },
        (service) =>
          Effect.gen(function* () {
            const serviceRef = { serviceId: service.id, name: service.name };
            const input = {
              environmentId,
              privateNetworkId: base.network.publicId,
              serviceId: service.id,
            };
            const platformEndpoint = yield* ensureEndpoint(input);
            const domainKey = yield* Effect.sync(() => crypto.randomUUID());
            yield* commitEnvironmentPatch(environmentId, {
              services: {
                [service.id]: {
                  networking: {
                    privateNetworkEndpoint: "original",
                    serviceDomains: { [domainKey]: {} },
                  },
                },
              },
            });
            yield* waitForEndpoint(input, "original");
            const baseline = yield* readConfig(environmentId);
            const baselineDomains =
              baseline.config.services?.[service.id]?.networking?.serviceDomains;
            expect(baselineDomains).toBeDefined();
            expect(Object.keys(baselineDomains ?? {}).length).toBeGreaterThan(0);

            const deployEndpoint = (name?: string, adopt = false) =>
              stack
                .deploy(
                  Effect.gen(function* () {
                    const partition = yield* networkStack();
                    const resource = Railway.PrivateNetworkEndpoint("ApiDns", {
                      network: partition.network,
                      service: serviceRef,
                      ...(name === undefined ? {} : { name }),
                    });
                    const endpoint = yield* adopt ? resource.pipe(adoptPolicy(true)) : resource;
                    return { ...partition, endpoint };
                  }),
                )
                .pipe(
                  Effect.tapError(() =>
                    readConfig(environmentId).pipe(
                      Effect.tap(({ config }) =>
                        Effect.logInfo("Endpoint configuration after failure", {
                          requested: name ?? null,
                          observed:
                            config.services?.[service.id]?.networking?.privateNetworkEndpoint ??
                            null,
                        }),
                      ),
                    ),
                  ),
                );
            const assertConfig = (prefix: string | null) =>
              Effect.gen(function* () {
                const { config } = yield* readConfig(environmentId);
                const networking = config.services?.[service.id]?.networking;
                expect(networking?.privateNetworkEndpoint ?? null).toBe(prefix);
                expect(networking?.serviceDomains).toEqual(baselineDomains);
                expect(config.privateNetworkDisabled).toBe(baseline.config.privateNetworkDisabled);
              });
            const refused = yield* Effect.flip(deployEndpoint("api"));
            expect(refused._tag).toBe("OwnedBySomeoneElse");
            const created = yield* deployEndpoint("api", true);
            expect(created.endpoint.publicId).toBe(platformEndpoint?.publicId);
            expect(created.endpoint.serviceId).toBe(service.id);
            expect(created.endpoint.environmentId).toBe(environmentId);
            expect(created.endpoint.privateNetworkId).toBe(base.network.publicId);
            expect(created.endpoint.previousDnsPrefix).toBe("original");
            expect(created.endpoint.dnsName).toBe("api");
            yield* waitForEndpoint(input, created.endpoint.dnsName);
            yield* assertConfig("api");

            const repeated = yield* deployEndpoint("api");
            expect(repeated.endpoint.publicId).toBe(created.endpoint.publicId);
            expect(repeated.endpoint.previousDnsPrefix).toBe("original");
            yield* assertConfig("api");

            const renamed = yield* deployEndpoint("gateway");
            expect(renamed.endpoint.publicId).toBe(created.endpoint.publicId);
            expect(renamed.endpoint.previousDnsPrefix).toBe("original");
            expect(renamed.endpoint.dnsName).toBe("gateway");
            yield* waitForEndpoint(input, renamed.endpoint.dnsName);
            yield* assertConfig("gateway");

            const reset = yield* deployEndpoint();
            expect(reset.endpoint.publicId).toBe(created.endpoint.publicId);
            expect(reset.endpoint.previousDnsPrefix).toBe("original");
            expect(reset.endpoint.dnsName).toBe(service.name);
            yield* waitForEndpoint(input, reset.endpoint.dnsName);
            yield* assertConfig(null);

            const retained = yield* stack.deploy(networkStack());
            expect(retained.environment.environmentId).toBe(environmentId);
            expect(retained.network.publicId).toBe(base.network.publicId);
            yield* assertConfig("original");
            const restored = yield* waitForEndpoint(input, "original");
            expect(restored?.publicId).toBe(created.endpoint.publicId);

            const refusedAgain = yield* Effect.flip(deployEndpoint("api"));
            expect(refusedAgain._tag).toBe("OwnedBySomeoneElse");
            const managedAgain = yield* deployEndpoint("api", true);
            expect(managedAgain.endpoint.previousDnsPrefix).toBe("original");
            yield* setPrefix(environmentId, service.id, "external");
            yield* waitForEndpoint(input, "external");
            yield* stack.deploy(networkStack());
            yield* assertConfig("external");
            const external = yield* waitForEndpoint(input, "external");
            expect(external?.publicId).toBe(created.endpoint.publicId);
          }),
      );
      yield* stack.destroy();
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  { tags: endpointTags, timeout: 240_000 },
);

inPartition(
  "a taken prefix is refused, and an endpoint moved to another service takes its prefix along",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const base = yield* stack.deploy(networkStack());
      const environmentId = base.environment.environmentId;
      const projectId = base.project.projectId;
      const endpointOn = (
        id: string,
        service: { serviceId: string; name?: string },
        name?: string,
      ) =>
        stack.deploy(
          Effect.gen(function* () {
            const partition = yield* networkStack();
            const endpoint = yield* Railway.PrivateNetworkEndpoint(id, {
              network: partition.network,
              service,
              ...(name === undefined ? {} : { name }),
            });
            return { ...partition, endpoint };
          }),
        );

      const holderName = testName("endpoint-holder");
      const claimerName = testName("endpoint-claimer");
      yield* withService({ projectId, environmentId, name: holderName }, (holder) =>
        withService({ projectId, environmentId, name: claimerName }, (claimer) =>
          Effect.gen(function* () {
            const holderInput = {
              environmentId,
              privateNetworkId: base.network.publicId,
              serviceId: holder.id,
            };
            const claimerInput = { ...holderInput, serviceId: claimer.id };
            yield* ensureEndpoint(holderInput);
            yield* ensureEndpoint(claimerInput);

            const unchanged = yield* readConfig(environmentId);
            const taken = yield* endpointOn(
              "TakenDns",
              { serviceId: claimer.id, name: claimer.name },
              holder.name,
            ).pipe(Effect.flip);
            expect(taken).toMatchObject({
              _tag: "Railway.PrivateNetworkEndpointNameUnavailable",
              endpointName: holder.name,
            });
            expect((yield* readConfig(environmentId)).config).toEqual(unchanged.config);
            yield* stack.deploy(networkStack());

            const prefix = testName("edge");
            const onHolder = yield* endpointOn(
              "EdgeDns",
              { serviceId: holder.id, name: holder.name },
              prefix,
            );
            expect(onHolder.endpoint.dnsName).toBe(prefix);

            const onClaimer = yield* endpointOn(
              "EdgeDns",
              { serviceId: claimer.id, name: claimer.name },
              prefix,
            );
            expect(onClaimer.endpoint.serviceId).toBe(claimer.id);
            expect(onClaimer.endpoint.dnsName).toBe(prefix);
            yield* waitForEndpoint(claimerInput, prefix);
            yield* waitForEndpoint(holderInput, holder.name);
            const { config } = yield* readConfig(environmentId);
            expect(
              config.services?.[holder.id]?.networking?.privateNetworkEndpoint ?? null,
            ).toBeNull();

            yield* stack.deploy(networkStack());
          }),
        ),
      );
      yield* stack.destroy();
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  { tags: endpointTags, timeout: 240_000 },
);

inPartition(
  "a Service's dnsName follows its renamed private endpoint",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (name?: string) =>
        Effect.gen(function* () {
          const partition = yield* networkStack();
          const api = yield* Railway.Service("Api", {
            project: partition.project,
            environment: partition.environment,
            image: "nginx:alpine",
            port: 80,
            publicDomain: false,
          });
          const endpoint = yield* Railway.PrivateNetworkEndpoint("ApiAlias", {
            network: partition.network,
            service: api,
            ...(name === undefined ? {} : { name }),
          });
          return { ...partition, api, endpoint };
        });
      const created = yield* stack.deploy(program("aliased"));
      expect(created.endpoint.dnsName).toBe("aliased");
      expect(created.api.dnsName).toBe("aliased.railway.internal");
      const input = {
        environmentId: created.environment.environmentId,
        privateNetworkId: created.network.publicId,
        serviceId: created.api.serviceId,
      };
      const assertConfig = (prefix: string | null) =>
        Effect.gen(function* () {
          const { config } = yield* readConfig(input.environmentId);
          expect(
            config.services?.[input.serviceId]?.networking?.privateNetworkEndpoint ?? null,
          ).toBe(prefix);
        });

      const renamed = yield* stack.deploy(program("renamed"));
      expect(renamed.api.dnsName).toBe("renamed.railway.internal");
      yield* assertConfig("renamed");
      yield* waitForEndpoint(input, "renamed");

      const reset = yield* stack.deploy(program());
      expect(reset.api.dnsName).toBe(`${reset.api.name}.railway.internal`);
      yield* assertConfig(null);
      yield* waitForEndpoint(input, reset.api.name);

      yield* stack.destroy();
    }).pipe(logLevel),
  { tags: [...endpointTags, "provider:railway:service"], timeout: 240_000 },
);

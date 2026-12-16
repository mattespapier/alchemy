import * as Railway from "@alchemy.run/railway";
import { idOf, idPending, placementChanged } from "@alchemy.run/railway/GraphQL";
import { collectBindingState } from "@alchemy.run/railway/hosted";
import { isTransientConnectError } from "@alchemy.run/railway/internal/sqlMigrations";
import { createRailwayName, optionalRailwayName } from "@alchemy.run/railway/Metadata";
import { rpcEnvKeys } from "@alchemy.run/railway/rpc-token";
import { assert, describe, expect } from "@alchemy.run/test";
import * as Test from "@alchemy.run/test/Alchemy";
import * as Apply from "alchemy/Apply";
import * as Output from "alchemy/Output";
import * as Plan from "alchemy/Plan";
import { ResourceContext } from "alchemy/ResourceContext";
import { unwrapRedactedMarker } from "alchemy/RuntimeContext";
import * as Stack from "alchemy/Stack";
import { Stage } from "alchemy/Stage";
import { InMemoryService, State, type ResourceState } from "alchemy/State";
import { sha256 } from "alchemy/Util/sha256";
import { ServerProvider as WebsiteServerProvider } from "alchemy/Website/Server";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Redacted from "effect/Redacted";
import { cloneFixture } from "../Cloudflare/Utils/Fixture.ts";

const TEST_STACK = "railway-plan-diff";
const OTHER_STACK = "railway-plan-diff-other";
const TEST_STAGE = "unit";
const INSTANCE_ID = "852f6ec2e19b66589825efe14dca2971";

const freshState = Layer.effect(
  State,
  Effect.sync(() => InMemoryService({})),
);

const { test } = Test.make({
  providers: Railway.providers(),
  state: freshState,
});

const seedStack = (stackName: string, resources: Record<string, ResourceState>) =>
  Effect.gen(function* () {
    const stateService = yield* State;
    const state = yield* stateService;
    for (const [fqn, value] of Object.entries(resources)) {
      yield* state.set({ stack: stackName, stage: TEST_STAGE, fqn, value });
    }
  }).pipe(Effect.orDie);

const planProviders = () => Layer.mergeAll(Railway.providers(), WebsiteServerProvider());

type RailwayPlanProviders = Layer.Success<ReturnType<typeof planProviders>>;

const runPlan = <A, Err = never, Req extends RailwayPlanProviders | Stack.StackServices = never>(
  stackName: string,
  effect: Effect.Effect<A, Err, Req>,
) =>
  Effect.gen(function* () {
    const existingState = yield* State;
    const providers = planProviders();
    const stackSpec = yield* effect.pipe(
      Stack.make({
        name: stackName,
        providers,
        state: Layer.succeed(State, existingState),
      }),
      Effect.provideService(Stage, TEST_STAGE),
    );
    return yield* Plan.make(stackSpec).pipe(
      Effect.provide(providers),
      Effect.provideService(Stack.Stack, stackSpec),
      Effect.provideService(Stage, TEST_STAGE),
    );
  });

const createdRow = (
  fqn: string,
  resourceType: string,
  props: Record<string, unknown>,
  attr: Record<string, unknown>,
): ResourceState => ({
  instanceId: INSTANCE_ID,
  providerVersion: 0,
  logicalId: fqn,
  fqn,
  namespace: undefined,
  resourceType,
  status: "created",
  props,
  attr,
  bindings: [],
  downstream: [],
});

const projectSeed = (description = "initial") =>
  createdRow(
    "Project",
    "Railway.Project",
    { description },
    {
      projectId: "proj-1",
      name: "proj-1-name",
      workspaceId: "ws-1",
      environmentId: "env-1",
      url: "https://railway.com/project/proj-1",
    },
  );

describe(
  "Railway plan diff and offline guards",
  { tags: ["unit", "provider:railway", "local"] },
  () => {
    test(
      "idOf, idPending, and placementChanged read resolved stables on Output.ResourceExpr proxies",
      Effect.sync(() => {
        const raw = {
          LogicalId: "Env",
          Type: "Railway.Environment",
          Namespace: undefined,
          FQN: "Env",
        };
        // Widen the minimal runtime stub past ResourceLike's phantom Attributes, Provider, and Binding fields.
        const src = raw as unknown as ConstructorParameters<typeof Output.ResourceExpr>[0];
        const settled = new Output.ResourceExpr(src, {
          projectId: "proj-1",
          environmentId: "env-1",
        });
        const pending = new Output.ResourceExpr(src);

        expect(typeof settled).toBe("function");
        expect(idOf(settled, "projectId")).toBe("proj-1");
        expect(idOf(settled, "environmentId")).toBe("env-1");
        expect(idPending(settled, "projectId")).toBe(false);
        expect(idPending(settled, "environmentId")).toBe(false);
        expect(
          placementChanged(
            { project: settled, environment: settled },
            { projectId: "proj-1", environmentId: "env-1" },
          ),
        ).toBe(false);
        expect(
          placementChanged(
            { project: settled, environment: settled },
            { projectId: "proj-1", environmentId: "env-2" },
          ),
        ).toBe(true);

        expect(idOf(pending, "projectId")).toBeUndefined();
        expect(idOf(pending, "environmentId")).toBeUndefined();
        expect(idPending(pending, "projectId")).toBe(true);
        expect(idPending(pending, "environmentId")).toBe(true);
        expect(
          placementChanged(
            { project: pending, environment: pending },
            { projectId: "proj-1", environmentId: "env-1" },
          ),
        ).toBe(true);
      }),
    );

    test(
      "optionalRailwayName returns undefined outside ResourceContext (such as Nuke.destroy) and generates the physical name inside ResourceContext",
      Effect.gen(function* () {
        const outside = yield* optionalRailwayName("Db-ha");
        expect(outside).toBeUndefined();

        const provideResource = <A, E>(
          eff: Effect.Effect<A, E, ResourceContext | Stack.Stack | Stage>,
        ) =>
          eff.pipe(
            Effect.provideService(Stage, TEST_STAGE),
            Effect.provideService(Stack.Stack, {
              name: TEST_STACK,
              stage: TEST_STAGE,
              resources: {},
              bindings: {},
              actions: {},
            }),
            Effect.provideService(ResourceContext, {
              logicalId: "Db",
              fqn: "Db",
              instanceId: INSTANCE_ID,
              type: "Railway.Postgres",
            }),
          );
        const inside = yield* provideResource(optionalRailwayName("Db-ha"));
        const expected = yield* provideResource(createRailwayName("Db-ha"));
        expect(inside).toBe(expected);
      }),
    );

    test(
      "Group.diff replaces when omitted environment inherits a pending Project replacement and updates on unresolved name",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        yield* seedStack(TEST_STACK, {
          Project: projectSeed("initial"),
          Grp: createdRow(
            "Grp",
            "Railway.Group",
            { project: ref, environment: ref, name: "grp-1", resources: [] },
            {
              groupId: "grp-id-1",
              name: "grp-1",
              projectId: "proj-1",
              environmentId: "env-1",
              color: undefined,
              icon: undefined,
              collapsed: false,
              serviceIds: [],
              volumeIds: [],
              bucketIds: [],
            },
          ),
        });

        const replacedProjectPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", {
              description: "initial",
              workspaceId: "ws-2",
            });
            yield* Railway.Group("Grp", {
              project,
              name: "grp-1",
              resources: [],
            });
          }),
        );
        expect(replacedProjectPlan.resources.Project?.action).toBe("replace");
        expect(replacedProjectPlan.resources.Grp?.action).toBe("replace");

        const unresolvedNamePlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const fresh = yield* Railway.Service("FreshSvc", {
              project: ref,
              image: "hashicorp/http-echo",
              port: 5678,
            });
            const unresolvedText = Output.map(fresh.url, (url) => url ?? "next-id");
            yield* Railway.Group("Grp", {
              project: ref,
              environment: ref,
              name: unresolvedText,
              resources: [],
            });
          }),
        );
        expect(unresolvedNamePlan.resources.Grp?.action).toBe("update");
      }),
    );

    test(
      "Template.diff replaces on unresolved templateId or when explicit environment is removed on a project stub",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        yield* seedStack(TEST_STACK, {
          Tpl: createdRow(
            "Tpl",
            "Railway.Template",
            {
              project: { projectId: "proj-1" },
              environment: { environmentId: "env-1" },
              templateId: "postgres",
            },
            {
              templateId: "tpl-uuid-1",
              code: "postgres",
              name: "Postgres",
              projectId: "proj-1",
              environmentId: "env-1",
              workspaceId: "ws-1",
              workflowId: undefined,
              serviceIds: ["svc-tpl-1"],
              volumeIds: [],
              ownsProject: false,
              url: "https://railway.com/project/proj-1",
            },
          ),
        });

        const unresolvedTemplatePlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const fresh = yield* Railway.Service("FreshSvc", {
              project: ref,
              image: "hashicorp/http-echo",
              port: 5678,
            });
            const unresolvedText = Output.map(fresh.url, (url) => url ?? "postgres");
            yield* Railway.Template("Tpl", {
              project: ref,
              environment: ref,
              templateId: unresolvedText,
            });
          }),
        );
        expect(unresolvedTemplatePlan.resources.Tpl?.action).toBe("replace");

        const removedEnvPlan = yield* runPlan(
          TEST_STACK,
          Railway.Template("Tpl", {
            project: { projectId: "proj-1" },
            templateId: "postgres",
          }),
        );
        expect(removedEnvPlan.resources.Tpl?.action).toBe("replace");
      }),
    );

    test(
      "UsageLimit.diff plans delete-first replace when clearing explicit workspace or project scope",
      Effect.gen(function* () {
        yield* seedStack(TEST_STACK, {
          SpendCap: createdRow(
            "SpendCap",
            "Railway.UsageLimit",
            {
              workspace: { workspaceId: "ws-explicit" },
              limit: 100,
            },
            {
              usageLimitId: "lim-1",
              customerId: "cust-1",
              workspaceId: "ws-explicit",
              projectId: undefined,
              softLimitDollars: 100,
              hardLimitDollars: undefined,
            },
          ),
        });

        const clearScopePlan = yield* runPlan(
          TEST_STACK,
          Railway.UsageLimit("SpendCap", {
            limit: 100,
          }),
        );
        expect(clearScopePlan.resources.SpendCap?.action).toBe("replace");
        if (clearScopePlan.resources.SpendCap?.action === "replace") {
          expect(clearScopePlan.resources.SpendCap.deleteFirst).toBe(true);
        }
      }),
    );

    test(
      "UsageLimit.diff does not plan replace on an in-place Project update",
      Effect.gen(function* () {
        yield* seedStack(TEST_STACK, {
          Project: projectSeed("before"),
          SpendCap: createdRow(
            "SpendCap",
            "Railway.UsageLimit",
            {
              project: { projectId: "proj-1", workspaceId: "ws-1" },
              limit: 100,
            },
            {
              usageLimitId: "lim-1",
              customerId: "cust-1",
              workspaceId: "ws-1",
              projectId: "proj-1",
              softLimitDollars: 100,
              hardLimitDollars: undefined,
            },
          ),
        });

        const plan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", {
              description: "after",
            });
            yield* Railway.UsageLimit("SpendCap", {
              project,
              limit: 100,
            });
          }),
        );
        expect(plan.resources.Project?.action).toBe("update");
        expect(plan.resources.SpendCap?.action).not.toBe("replace");
      }),
    );

    test(
      "keeps CloudAgent at noop on in-place Project update, replaces on unresolved name, and deletes first when variables change on an explicit name",
      Effect.gen(function* () {
        yield* seedStack(TEST_STACK, {
          Project: projectSeed("initial"),
          Agent: createdRow(
            "Agent",
            "Railway.CloudAgent",
            {
              environment: { projectId: "proj-1", environmentId: "env-1" },
              name: "agent-1",
            },
            {
              cloudAgentId: "ca-1",
              name: "agent-1",
              environmentId: "env-1",
              projectId: "proj-1",
              status: "RUNNING",
              domain: undefined,
              domains: [],
              consoleTargetId: undefined,
              createdAt: "2026-01-01T00:00:00Z",
            },
          ),
        });

        const inPlacePlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "updated" });
            yield* Railway.CloudAgent("Agent", {
              environment: project,
              name: "agent-1",
            });
          }),
        );
        expect(inPlacePlan.resources.Project?.action).toBe("update");
        expect(inPlacePlan.resources.Agent?.action).toBe("noop");

        const unresolvedPropPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "updated" });
            const fresh = yield* Railway.Service("Fresh", {
              project,
              image: "hashicorp/http-echo",
              port: 5678,
            });
            const dynamicText = Output.map(fresh.url, (url) => url ?? "us-east4");
            yield* Railway.CloudAgent("Agent", {
              environment: project,
              name: dynamicText,
            });
          }),
        );
        expect(unresolvedPropPlan.resources.Agent?.action).toBe("replace");

        const varsPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            yield* Railway.CloudAgent("Agent", {
              environment: project,
              name: "agent-1",
              variables: { FOO: "bar" },
            });
          }),
        );
        expect(varsPlan.resources.Agent?.action).toBe("replace");
        if (varsPlan.resources.Agent?.action === "replace") {
          expect(varsPlan.resources.Agent.deleteFirst).toBe(true);
        }
      }),
    );

    test(
      "Volume.diff is pure offline: plans update (never replace) for region changes and restored copies",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const svcRef = { serviceId: "svc-1", projectId: "proj-1", environmentId: "env-1" };
        const expectedRestoredName = yield* createRailwayName("RestoredVol").pipe(
          Effect.provideService(Stage, TEST_STAGE),
          Effect.provideService(Stack.Stack, {
            name: TEST_STACK,
            stage: TEST_STAGE,
            resources: {},
            bindings: {},
            actions: {},
          }),
          Effect.provideService(ResourceContext, {
            logicalId: "RestoredVol",
            fqn: "RestoredVol",
            instanceId: INSTANCE_ID,
            type: "Railway.Volume",
          }),
        );
        yield* seedStack(TEST_STACK, {
          UnmountedVol: createdRow(
            "UnmountedVol",
            "Railway.Volume",
            { project: ref, mountPath: "/data", region: "us-west2" },
            {
              volumeId: "vol-1",
              volumeInstanceId: "voli-1",
              name: "vol-1-name",
              projectId: "proj-1",
              environmentId: "env-1",
              mountPath: "/data",
              region: "us-west2",
              serviceId: undefined,
              state: "READY",
              sizeMB: 500,
              createdAt: "2026-01-01T00:00:00Z",
            },
          ),
          MountedVol: createdRow(
            "MountedVol",
            "Railway.Volume",
            { project: ref, service: svcRef, mountPath: "/data", region: "us-west2" },
            {
              volumeId: "vol-2",
              volumeInstanceId: "voli-2",
              name: "vol-2-name",
              projectId: "proj-1",
              environmentId: "env-1",
              mountPath: "/data",
              region: "us-west2",
              serviceId: "svc-1",
              state: "READY",
              sizeMB: 500,
              createdAt: "2026-01-01T00:00:00Z",
            },
          ),
          RestoredVol: createdRow(
            "RestoredVol",
            "Railway.Volume",
            { project: ref, service: svcRef, mountPath: "/data" },
            {
              volumeId: "vol-3-restored",
              volumeInstanceId: "voli-3-restored",
              name: `${expectedRestoredName.slice(0, 20)}-2026-12-02 00:34 UTC`,
              projectId: "proj-1",
              environmentId: "env-1",
              mountPath: "/data",
              region: "us-west2",
              serviceId: "svc-1",
              state: "READY",
              sizeMB: 500,
              createdAt: "2026-01-01T00:00:00Z",
            },
          ),
        });

        const unmountedPlan = yield* runPlan(
          TEST_STACK,
          Railway.Volume("UnmountedVol", {
            project: ref,
            mountPath: "/data",
            region: "us-east4-eqdc4a",
          }),
        );
        expect(unmountedPlan.resources.UnmountedVol?.action).toBe("update");

        const mountedPlan = yield* runPlan(
          TEST_STACK,
          Railway.Volume("MountedVol", {
            project: ref,
            service: svcRef,
            mountPath: "/data",
            region: "us-east4-eqdc4a",
          }),
        );
        expect(mountedPlan.resources.MountedVol?.action).toBe("update");

        const restoredPlan = yield* runPlan(
          TEST_STACK,
          Railway.Volume("RestoredVol", {
            project: ref,
            service: svcRef,
            mountPath: "/data",
          }),
        );
        expect(restoredPlan.resources.RestoredVol?.action).toBe("update");
      }),
    );

    test(
      "VolumeBackup.diff replaces when name is an unresolved Output",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const volRef = {
          volumeId: "vol-1",
          volumeInstanceId: "voli-1",
          projectId: "proj-1",
          environmentId: "env-1",
        };
        yield* seedStack(TEST_STACK, {
          Backup: createdRow(
            "Backup",
            "Railway.VolumeBackup",
            { volume: volRef, name: "snap-1" },
            {
              volumeInstanceBackupId: "bk-1",
              volumeId: "vol-1",
              volumeInstanceId: "voli-1",
              projectId: "proj-1",
              environmentId: "env-1",
              name: "snap-1",
              schedules: [],
              createdAt: "2026-01-01T00:00:00Z",
            },
          ),
        });

        const unresolvedPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const fresh = yield* Railway.Service("FreshSvc", {
              project: ref,
              image: "hashicorp/http-echo",
              port: 5678,
            });
            const unresolvedText = Output.map(fresh.url, (url) => url ?? "snap-2");
            yield* Railway.VolumeBackup("Backup", {
              volume: volRef,
              name: unresolvedText,
            });
          }),
        );
        expect(unresolvedPlan.resources.Backup?.action).toBe("replace");
      }),
    );

    test(
      "Bucket.diff rejects BucketRegionImmutable even with unresolved sibling props",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        yield* seedStack(TEST_STACK, {
          Project: projectSeed("initial"),
          Data: createdRow(
            "Data",
            "Railway.Bucket",
            { project: ref, name: "data", region: "sjc" },
            {
              bucketId: "bkt-1",
              name: "data",
              projectId: "proj-1",
              environmentId: "env-1",
              region: "sjc",
              s3BucketName: "data-s3",
              endpoint: "https://t3.storage.dev",
              urlStyle: "path",
              s3Region: "auto",
              accessKeyId: Redacted.make("key-1"),
              secretAccessKey: Redacted.make("sec-1"),
              createdAt: "2026-01-01T00:00:00Z",
            },
          ),
        });

        const regionError = yield* Effect.flip(
          runPlan(
            TEST_STACK,
            Effect.gen(function* () {
              const project = yield* Railway.Project("Project", { description: "updated" });
              const fresh = yield* Railway.Service("Fresh", {
                project,
                image: "hashicorp/http-echo",
                port: 5678,
              });
              const dynamicName = Output.map(fresh.url, (url) => url ?? "data");
              yield* Railway.Bucket("Data", {
                project,
                name: dynamicName,
                region: "iad",
              });
            }),
          ),
        );
        expect(regionError).toBeInstanceOf(Railway.BucketRegionImmutable);
      }),
    );

    test(
      "CustomDomain.diff replaces on unresolved domain and ServiceDomain.diff plans delete-first replace when moving services or replacing the parent Service",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const svcA = { serviceId: "svc-a", projectId: "proj-1", environmentId: "env-1" };
        const svcB = { serviceId: "svc-b", projectId: "proj-1", environmentId: "env-1" };
        yield* seedStack(TEST_STACK, {
          Domain: createdRow(
            "Domain",
            "Railway.CustomDomain",
            { environment: ref, service: svcA, domain: "old.example.com" },
            {
              customDomainId: "cd-1",
              projectId: "proj-1",
              environmentId: "env-1",
              serviceId: "svc-a",
              domain: "old.example.com",
              targetPort: 3000,
              dnsRecords: [],
            },
          ),
          Api: createdRow(
            "Api",
            "Railway.Service",
            {
              project: ref,
              name: "api-v1",
              image: "hashicorp/http-echo",
              port: 5678,
            },
            {
              serviceId: "svc-a",
              name: "api-v1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "hashicorp/http-echo",
              repo: undefined,
              healthcheckPath: undefined,
              healthcheckTimeout: undefined,
              replicas: 1,
              buildCommand: undefined,
              startCommand: undefined,
              cronSchedule: undefined,
              rootDirectory: undefined,
              region: "us-west2",
              limits: undefined,
              registryCredentialsDigest: undefined,
              ipv6Egress: undefined,
              imageUpdates: undefined,
              waitForChecks: undefined,
              port: 5678,
              url: undefined,
              domain: undefined,
              dnsName: "api-v1.railway.internal",
              rpcToken: Redacted.make("tok-1"),
              domainId: undefined,
              deploymentId: "dep-1",
              code: { hash: "hash-1" },
            },
          ),
          Extra: createdRow(
            "Extra",
            "Railway.ServiceDomain",
            {
              service: svcA,
              targetPort: 5678,
              subdomain: "shared-label",
            },
            {
              domainId: "dom-1",
              domain: "shared-label.up.railway.app",
              url: "https://shared-label.up.railway.app",
              targetPort: 5678,
              serviceId: "svc-a",
              projectId: "proj-1",
              environmentId: "env-1",
            },
          ),
        });

        const unresolvedCustomDomainPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const fresh = yield* Railway.Service("FreshSvc", {
              project: ref,
              image: "hashicorp/http-echo",
              port: 5678,
            });
            const unresolvedText = Output.map(fresh.url, (url) => url ?? "new.example.com");
            yield* Railway.CustomDomain("Domain", {
              environment: ref,
              service: svcA,
              domain: unresolvedText,
            });
          }),
        );
        expect(unresolvedCustomDomainPlan.resources.Domain?.action).toBe("replace");

        const movePlan = yield* runPlan(
          TEST_STACK,
          Railway.ServiceDomain("Extra", {
            service: svcB,
            targetPort: 5678,
            subdomain: "shared-label",
          }),
        );
        expect(movePlan.resources.Extra?.action).toBe("replace");
        if (movePlan.resources.Extra?.action === "replace") {
          expect(movePlan.resources.Extra.deleteFirst).toBe(true);
        }

        const parentReplacePlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const api = Railway.Service("Api", {
              project: ref,
              environment: { environmentId: "env-2" },
              name: "api-v1",
              image: "hashicorp/http-echo",
              port: 5678,
            });
            return yield* Railway.ServiceDomain("Extra", {
              service: api,
              targetPort: 5678,
              subdomain: "shared-label",
            });
          }),
        );
        expect(parentReplacePlan.resources.Api?.action).toBe("replace");
        expect(parentReplacePlan.resources.Extra?.action).toBe("replace");
        if (parentReplacePlan.resources.Extra?.action === "replace") {
          expect(parentReplacePlan.resources.Extra.deleteFirst).toBe(true);
        }
      }),
    );

    test(
      "TcpProxy.diff replaces when applicationPort is an unresolved Output",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const svcRef = { serviceId: "svc-1", projectId: "proj-1", environmentId: "env-1" };
        yield* seedStack(TEST_STACK, {
          Proxy: createdRow(
            "Proxy",
            "Railway.TcpProxy",
            { environment: ref, service: svcRef, applicationPort: 5432 },
            {
              id: "px-1",
              environmentId: "env-1",
              serviceId: "svc-1",
              applicationPort: 5432,
              proxyPort: 25432,
              domain: "monorail.proxy.rlwy.net",
              syncStatus: "ACTIVE",
            },
          ),
        });

        const unresolvedPortPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const fresh = yield* Railway.Service("FreshSvc", {
              project: ref,
              image: "hashicorp/http-echo",
              port: 5678,
            });
            const unresolvedPort = Output.map(fresh.url, (url) => (url ? 6432 : 5432));
            yield* Railway.TcpProxy("Proxy", {
              environment: ref,
              service: svcRef,
              applicationPort: unresolvedPort,
            });
          }),
        );
        expect(unresolvedPortPlan.resources.Proxy?.action).toBe("replace");
        if (unresolvedPortPlan.resources.Proxy?.action === "replace") {
          expect(unresolvedPortPlan.resources.Proxy.deleteFirst).toBe(true);
        }
      }),
    );

    test(
      "TcpProxy.diff replaces delete-first when service or environment is pending",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const svcRef = { serviceId: "svc-1", projectId: "proj-1", environmentId: "env-1" };
        yield* seedStack(TEST_STACK, {
          Proxy: createdRow(
            "Proxy",
            "Railway.TcpProxy",
            { environment: ref, service: svcRef, applicationPort: 5432 },
            {
              id: "px-1",
              environmentId: "env-1",
              serviceId: "svc-1",
              applicationPort: 5432,
              proxyPort: 25432,
              domain: "monorail.proxy.rlwy.net",
              syncStatus: "ACTIVE",
            },
          ),
        });

        const pendingServicePlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const fresh = yield* Railway.Service("FreshSvc", {
              project: ref,
              image: "hashicorp/http-echo",
              port: 5432,
            });
            yield* Railway.TcpProxy("Proxy", {
              environment: ref,
              service: fresh,
              applicationPort: 5432,
            });
          }),
        );
        expect(pendingServicePlan.resources.Proxy?.action).toBe("replace");
        if (pendingServicePlan.resources.Proxy?.action === "replace") {
          expect(pendingServicePlan.resources.Proxy.deleteFirst).toBe(true);
        }

        const pendingEnvPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const freshEnv = yield* Railway.Environment("FreshEnv", { project: ref });
            yield* Railway.TcpProxy("Proxy", {
              environment: freshEnv,
              service: svcRef,
              applicationPort: 5432,
            });
          }),
        );
        expect(pendingEnvPlan.resources.Proxy?.action).toBe("replace");
        if (pendingEnvPlan.resources.Proxy?.action === "replace") {
          expect(pendingEnvPlan.resources.Proxy.deleteFirst).toBe(true);
        }
      }),
    );

    test(
      "PrivateNetwork.diff replaces delete-first when environment is pending",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        yield* seedStack(TEST_STACK, {
          Net: createdRow(
            "Net",
            "Railway.PrivateNetwork",
            { environment: ref },
            {
              publicId: "net-1",
              name: "railway",
              dnsName: "railway.internal",
              networkId: "1",
              environmentId: "env-1",
              projectId: "proj-1",
              tags: [],
              createdAt: undefined,
            },
          ),
        });

        const pendingPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const freshEnv = yield* Railway.Environment("FreshEnv", { project: ref });
            yield* Railway.PrivateNetwork("Net", { environment: freshEnv });
          }),
        );
        expect(pendingPlan.resources.Net?.action).toBe("replace");
        if (pendingPlan.resources.Net?.action === "replace") {
          expect(pendingPlan.resources.Net.deleteFirst).toBe(true);
        }

        const otherEnvPlan = yield* runPlan(
          TEST_STACK,
          Railway.PrivateNetwork("Net", {
            environment: { projectId: "proj-1", environmentId: "env-2" },
          }),
        );
        expect(otherEnvPlan.resources.Net?.action).toBe("replace");
        if (otherEnvPlan.resources.Net?.action === "replace") {
          expect(otherEnvPlan.resources.Net.deleteFirst).not.toBe(true);
        }
      }),
    );

    test(
      "Variable.diff replaces on pending Project replacement or unresolved name",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        yield* seedStack(TEST_STACK, {
          Project: projectSeed("initial"),
          Var: createdRow(
            "Var",
            "Railway.Variable",
            { project: ref, name: "API_URL", value: "v1" },
            {
              projectId: "proj-1",
              environmentId: "env-1",
              serviceId: undefined,
              name: "API_URL",
              digest: "hash-1",
            },
          ),
        });

        const replacedProjectPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", {
              description: "initial",
              workspaceId: "ws-2",
            });
            yield* Railway.Variable("Var", {
              project,
              name: "API_URL",
              value: "v1",
            });
          }),
        );
        expect(replacedProjectPlan.resources.Project?.action).toBe("replace");
        expect(replacedProjectPlan.resources.Var?.action).toBe("replace");

        const unresolvedNamePlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const fresh = yield* Railway.Service("FreshSvc", {
              project: ref,
              image: "hashicorp/http-echo",
              port: 5678,
            });
            const unresolvedText = Output.map(fresh.url, (url) => url ?? "NEXT_URL");
            yield* Railway.Variable("Var", {
              project: ref,
              name: unresolvedText,
              value: "v1",
            });
          }),
        );
        expect(unresolvedNamePlan.resources.Var?.action).toBe("replace");
        if (unresolvedNamePlan.resources.Var?.action === "replace") {
          expect(unresolvedNamePlan.resources.Var.deleteFirst).toBe(true);
        }
      }),
    );

    test(
      "detects staggered duplicate Railway.Variable keys in the same stack and stage while isolating distinct stacks",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const priorVarTwo = createdRow(
          "VarTwo",
          "Railway.Variable",
          { project: ref, name: "SHARED_KEY", value: "old" },
          {
            projectId: "proj-1",
            environmentId: "env-1",
            serviceId: undefined,
            name: "SHARED_KEY",
            digest: "hash-old",
          },
        );
        yield* seedStack(TEST_STACK, {
          VarOne: createdRow(
            "VarOne",
            "Railway.Variable",
            { project: ref, name: "SHARED_KEY", value: "one" },
            {
              projectId: "proj-1",
              environmentId: "env-1",
              serviceId: undefined,
              name: "SHARED_KEY",
              digest: "hash-one",
            },
          ),
          VarTwo: priorVarTwo,
        });
        yield* seedStack(OTHER_STACK, {
          VarTwo: priorVarTwo,
        });

        const tokenConfigLayer = ConfigProvider.layer(
          ConfigProvider.fromUnknown({
            RAILWAY_TOKEN: "offline-placeholder",
            RAILWAY_API_URL: "http://127.0.0.1:1",
          }),
        );

        const sameStackPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            yield* Railway.Variable("VarOne", {
              project: ref,
              name: "SHARED_KEY",
              value: "one",
            });
            yield* Railway.Variable("VarTwo", {
              project: ref,
              name: "SHARED_KEY",
              value: "two",
            });
          }),
        );
        expect(sameStackPlan.resources.VarOne?.action).toBe("noop");
        expect(sameStackPlan.resources.VarTwo?.action).toBe("update");

        const conflict = yield* Apply.apply(sameStackPlan).pipe(
          Effect.provide(Railway.providers()),
          Effect.provide(tokenConfigLayer),
          Effect.provideService(Stage, TEST_STAGE),
          Effect.provideService(Stack.Stack, {
            name: TEST_STACK,
            stage: TEST_STAGE,
            resources: {},
            bindings: {},
            actions: {},
          }),
          Effect.flip,
        );
        expect(conflict).toBeInstanceOf(Railway.VariableConflict);

        const otherStackPlan = yield* runPlan(
          OTHER_STACK,
          Railway.Variable("VarTwo", {
            project: ref,
            name: "SHARED_KEY",
            value: "two",
          }),
        );
        expect(otherStackPlan.resources.VarTwo?.action).toBe("update");

        const otherStackError = yield* Apply.apply(otherStackPlan).pipe(
          Effect.provide(Railway.providers()),
          Effect.provide(tokenConfigLayer),
          Effect.provideService(Stage, TEST_STAGE),
          Effect.provideService(Stack.Stack, {
            name: OTHER_STACK,
            stage: TEST_STAGE,
            resources: {},
            bindings: {},
            actions: {},
          }),
          Effect.flip,
        );
        expect(otherStackError).not.toBeInstanceOf(Railway.VariableConflict);
      }),
    );

    test(
      "preserves a persisted Railway.Variable claim when an in-place update fails so a later duplicate still hits VariableConflict",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const priorVarOne = createdRow(
          "VarOne",
          "Railway.Variable",
          { project: ref, name: "SHARED_KEY", value: "one" },
          {
            projectId: "proj-1",
            environmentId: "env-1",
            serviceId: undefined,
            name: "SHARED_KEY",
            digest: "hash-one",
          },
        );
        yield* seedStack(TEST_STACK, { VarOne: priorVarOne });

        const tokenConfigLayer = ConfigProvider.layer(
          ConfigProvider.fromUnknown({
            RAILWAY_TOKEN: "offline-placeholder",
            RAILWAY_API_URL: "http://127.0.0.1:1",
          }),
        );

        const failedUpdatePlan = yield* runPlan(
          TEST_STACK,
          Railway.Variable("VarOne", {
            project: ref,
            name: "SHARED_KEY",
            value: "one-updated",
          }),
        );
        expect(failedUpdatePlan.resources.VarOne?.action).toBe("update");

        const { updateError, conflictError } = yield* Effect.gen(function* () {
          const updateError = yield* Apply.apply(failedUpdatePlan).pipe(Effect.flip);
          // Seed VarTwo after hydration so Plan.make plans an offline update while
          // Apply.apply relies on the already-hydrated in-memory claims for VarOne.
          yield* seedStack(TEST_STACK, {
            VarOne: priorVarOne,
            VarTwo: createdRow(
              "VarTwo",
              "Railway.Variable",
              { project: ref, name: "SHARED_KEY", value: "old" },
              {
                projectId: "proj-1",
                environmentId: "env-1",
                serviceId: undefined,
                name: "SHARED_KEY",
                digest: "hash-old",
              },
            ),
          });
          const duplicatePlan = yield* runPlan(
            TEST_STACK,
            Effect.gen(function* () {
              yield* Railway.Variable("VarOne", {
                project: ref,
                name: "SHARED_KEY",
                value: "one",
              });
              yield* Railway.Variable("VarTwo", {
                project: ref,
                name: "SHARED_KEY",
                value: "two",
              });
            }),
          );
          expect(duplicatePlan.resources.VarOne?.action).toBe("noop");
          expect(duplicatePlan.resources.VarTwo?.action).toBe("update");
          const conflictError = yield* Apply.apply(duplicatePlan).pipe(Effect.flip);
          return { updateError, conflictError };
        }).pipe(
          Effect.provide(Railway.providers()),
          Effect.provide(tokenConfigLayer),
          Effect.provideService(Stage, TEST_STAGE),
          Effect.provideService(Stack.Stack, {
            name: TEST_STACK,
            stage: TEST_STAGE,
            resources: {},
            bindings: {},
            actions: {},
          }),
        );

        expect(updateError).not.toBeInstanceOf(Railway.VariableConflict);
        expect(conflictError).toBeInstanceOf(Railway.VariableConflict);
      }),
    );

    test(
      "keeps Sandbox at noop on in-place Project update, replaces on unresolved region, and updates SandboxCheckpoint on unresolved name",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const boxRef = {
          sandboxId: "sb-1",
          projectId: "proj-1",
          environmentId: "env-1",
        };
        yield* seedStack(TEST_STACK, {
          Project: projectSeed("initial"),
          Box: createdRow(
            "Box",
            "Railway.Sandbox",
            { environment: { projectId: "proj-1", environmentId: "env-1" }, region: "us-west2" },
            {
              sandboxId: "sb-1",
              environmentId: "env-1",
              projectId: "proj-1",
              region: "us-west2",
              status: "RUNNING",
              idleTimeoutMinutes: undefined,
              networkIsolation: "ISOLATED",
              createdAt: "2026-01-01T00:00:00Z",
              domains: [],
            },
          ),
          Ckpt: createdRow(
            "Ckpt",
            "Railway.SandboxCheckpoint",
            { sandbox: boxRef, name: "cp-1" },
            {
              sandboxCheckpointId: "cp-id-1",
              key: "cp-1",
              name: "cp-1",
              sandboxId: "sb-1",
              environmentId: "env-1",
              createdAt: "2026-01-01T00:00:00Z",
            },
          ),
        });

        const inPlacePlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "updated" });
            yield* Railway.Sandbox("Box", {
              environment: project,
              region: "us-west2",
            });
          }),
        );
        expect(inPlacePlan.resources.Project?.action).toBe("update");
        expect(inPlacePlan.resources.Box?.action).toBe("noop");

        const unresolvedPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "updated" });
            const fresh = yield* Railway.Service("Fresh", {
              project: ref,
              image: "hashicorp/http-echo",
              port: 5678,
            });
            const dynamicText = Output.map(fresh.url, (url) => url ?? "us-east4");
            yield* Railway.Sandbox("Box", {
              environment: project,
              region: dynamicText,
            });
            yield* Railway.SandboxCheckpoint("Ckpt", {
              sandbox: boxRef,
              name: dynamicText,
            });
          }),
        );
        expect(unresolvedPlan.resources.Box?.action).toBe("replace");
        expect(unresolvedPlan.resources.Ckpt?.action).toBe("update");
      }),
    );

    test(
      "plans Sandbox replace for image, registryCredentials password rotation, and idleTimeoutMinutes 0 transitions",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const baseAttr = {
          sandboxId: "sb-1",
          environmentId: "env-1",
          projectId: "proj-1",
          region: "us-west2",
          status: "RUNNING",
          image: "alpine:3.21",
          failureReason: undefined,
          idleTimeoutMinutes: 0,
          networkIsolation: "ISOLATED",
          createdAt: "2026-01-01T00:00:00Z",
          domains: [],
        };
        const baseProps = {
          environment: ref,
          image: "alpine:3.21",
          registryCredentials: { username: "bot", password: Redacted.make("old-pass") },
          idleTimeoutMinutes: 0,
        };
        yield* seedStack(TEST_STACK, {
          Box: createdRow("Box", "Railway.Sandbox", baseProps, baseAttr),
        });

        const planBox = (props: Railway.SandboxProps) =>
          runPlan(TEST_STACK, Railway.Sandbox("Box", props)).pipe(
            Effect.map((p) => p.resources.Box?.action),
          );

        expect(yield* planBox(baseProps)).toBe("noop");
        expect(yield* planBox({ ...baseProps, image: "node:22-slim" })).toBe("replace");
        expect(yield* planBox({ ...baseProps, image: undefined })).toBe("replace");
        expect(
          yield* planBox({
            ...baseProps,
            registryCredentials: { username: "bot", password: Redacted.make("new-pass") },
          }),
        ).toBe("replace");
        expect(yield* planBox({ ...baseProps, registryCredentials: undefined })).toBe("replace");
        expect(yield* planBox({ ...baseProps, idleTimeoutMinutes: undefined })).toBe("replace");
        expect(yield* planBox({ ...baseProps, idleTimeoutMinutes: 5 })).toBe("replace");

        yield* seedStack(OTHER_STACK, {
          Box: createdRow(
            "Box",
            "Railway.Sandbox",
            { environment: ref },
            { ...baseAttr, image: undefined, idleTimeoutMinutes: undefined },
          ),
        });
        const zeroFromUnset = yield* runPlan(
          OTHER_STACK,
          Railway.Sandbox("Box", { environment: ref, idleTimeoutMinutes: 0 }),
        );
        expect(zeroFromUnset.resources.Box?.action).toBe("replace");
      }),
    );

    test(
      "isolates ConnectSandbox token on SandboxGateway even when SandboxGateway is provided after ConnectSandboxHttp",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        yield* seedStack(TEST_STACK, {
          Project: projectSeed("initial"),
          Box: createdRow(
            "Box",
            "Railway.Sandbox",
            { environment: ref },
            {
              sandboxId: "sb-1",
              environmentId: "env-1",
              projectId: "proj-1",
              region: "us-west2",
              status: "RUNNING",
              image: undefined,
              failureReason: undefined,
              idleTimeoutMinutes: undefined,
              networkIsolation: "ISOLATED",
              createdAt: "2026-01-01T00:00:00Z",
              domains: [],
            },
          ),
        });

        const token = Redacted.make("secret-sandbox-token");
        const plan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const box = yield* Railway.Sandbox("Box", { environment: ref });
            return yield* Railway.Service(
              "Caller",
              { project: ref, main: import.meta.url },
              Effect.gen(function* () {
                yield* Railway.ConnectSandbox(box, { token });
                return {};
              }).pipe(
                // Gateway provided AFTER ConnectSandboxHttp on purpose to verify Layer-order independence.
                Effect.provide(
                  Railway.SandboxGateway({ project: ref }).pipe(
                    Layer.provideMerge(Railway.ConnectSandboxHttp),
                  ),
                ),
              ),
            );
          }),
        );

        const callerNode = plan.resources.Caller;
        const gatewayNode = Object.values(plan.resources).find(
          (node) =>
            node.resource.Type === "Railway.Service" && node.resource.LogicalId !== "Caller",
        );
        assert(callerNode !== undefined && callerNode.action === "create");
        assert(gatewayNode !== undefined && gatewayNode.action === "create");

        const callerEnv = (callerNode.props as { env?: Record<string, unknown> }).env ?? {};
        const callerBound = collectBindingState(callerNode.bindings);
        const gatewayBound = collectBindingState(gatewayNode.bindings);
        const gatewayProps = gatewayNode.props as { healthcheckPath?: string };

        expect(gatewayProps.healthcheckPath).toBe("/");
        expect(callerEnv.RAILWAY_SANDBOX_BOX_TOKEN).toBe("");
        expect(callerBound.env.RAILWAY_SANDBOX_BOX_TOKEN).toBeUndefined();
        const gatewayToken = gatewayBound.env.RAILWAY_SANDBOX_BOX_TOKEN;
        expect(Redacted.isRedacted(gatewayToken)).toBe(true);
        expect(Redacted.isRedacted(gatewayToken) ? Redacted.value(gatewayToken) : "").toContain(
          "secret-sandbox-token",
        );
      }),
    );

    test(
      "binds distinct env keys for multiple dynamic unresolved CreateSandbox and ConnectSandbox stubs in one host",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const plan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const envA = yield* Railway.Environment("EnvA", { project: ref, name: "env-a" });
            const envB = yield* Railway.Environment("EnvB", { project: ref, name: "env-b" });
            const boxA = yield* Railway.Sandbox("BoxA", { environment: envA });
            const boxB = yield* Railway.Sandbox("BoxB", { environment: envB });
            return yield* Railway.Service(
              "MultiStubHost",
              { project: ref, main: import.meta.url },
              Effect.gen(function* () {
                yield* Railway.CreateSandbox(
                  { environmentId: envA.environmentId },
                  { token: Redacted.make("tok-env-a") },
                );
                yield* Railway.CreateSandbox(
                  { environmentId: envB.environmentId },
                  { token: Redacted.make("tok-env-b") },
                );
                yield* Railway.CreateSandbox(
                  { environmentId: Output.map(envA.environmentId, (id) => id) },
                  { token: Redacted.make("tok-anon-env-1") },
                );
                yield* Railway.CreateSandbox(
                  { environmentId: Output.map(envB.environmentId, (id) => id) },
                  { token: Redacted.make("tok-anon-env-2") },
                );
                yield* Railway.ConnectSandbox(
                  { sandboxId: boxA.sandboxId, environmentId: boxA.environmentId },
                  { token: Redacted.make("tok-box-a") },
                );
                yield* Railway.ConnectSandbox(
                  { sandboxId: boxB.sandboxId, environmentId: boxB.environmentId },
                  { token: Redacted.make("tok-box-b") },
                );
                yield* Railway.ConnectSandbox(
                  {
                    sandboxId: Output.map(boxA.sandboxId, (id) => id),
                    environmentId: boxA.environmentId,
                  },
                  { token: Redacted.make("tok-anon-box-1") },
                );
                yield* Railway.ConnectSandbox(
                  {
                    sandboxId: Output.map(boxB.sandboxId, (id) => id),
                    environmentId: boxB.environmentId,
                  },
                  { token: Redacted.make("tok-anon-box-2") },
                );
                return {};
              }).pipe(
                Effect.provide(
                  Layer.mergeAll(Railway.CreateSandboxHttp, Railway.ConnectSandboxHttp),
                ),
              ),
            );
          }),
        );

        const hostNode = plan.resources.MultiStubHost;
        assert(hostNode !== undefined && hostNode.action === "create");
        const hostEnv = (hostNode.props as { env?: Record<string, unknown> }).env ?? {};

        const readSecret = (key: string) => {
          const value = hostEnv[key];
          if (Redacted.isRedacted(value)) return Redacted.value(value);
          return typeof value === "string" ? unwrapRedactedMarker(value) : undefined;
        };

        expect(hostEnv.RAILWAY_SANDBOX_ENV_ENVA_ENVIRONMENTID_ID).toBeDefined();
        expect(hostEnv.RAILWAY_SANDBOX_ENV_ENVB_ENVIRONMENTID_ID).toBeDefined();
        expect(hostEnv.RAILWAY_SANDBOX_ENV_DEFAULT_ID).toBeDefined();
        expect(hostEnv.RAILWAY_SANDBOX_ENV_DEFAULT_2_ID).toBeDefined();
        expect(readSecret("RAILWAY_SANDBOX_ENV_ENVA_ENVIRONMENTID_TOKEN")).toBe("tok-env-a");
        expect(readSecret("RAILWAY_SANDBOX_ENV_ENVB_ENVIRONMENTID_TOKEN")).toBe("tok-env-b");
        expect(readSecret("RAILWAY_SANDBOX_ENV_DEFAULT_TOKEN")).toBe("tok-anon-env-1");
        expect(readSecret("RAILWAY_SANDBOX_ENV_DEFAULT_2_TOKEN")).toBe("tok-anon-env-2");

        expect(hostEnv.RAILWAY_SANDBOX_BOXA_SANDBOXID_ID).toBeDefined();
        expect(hostEnv.RAILWAY_SANDBOX_BOXA_SANDBOXID_ENVIRONMENT_ID).toBeDefined();
        expect(hostEnv.RAILWAY_SANDBOX_BOXB_SANDBOXID_ID).toBeDefined();
        expect(hostEnv.RAILWAY_SANDBOX_BOXB_SANDBOXID_ENVIRONMENT_ID).toBeDefined();
        expect(hostEnv.RAILWAY_SANDBOX_DEFAULT_ID).toBeDefined();
        expect(hostEnv.RAILWAY_SANDBOX_DEFAULT_2_ID).toBeDefined();
        expect(readSecret("RAILWAY_SANDBOX_BOXA_SANDBOXID_TOKEN")).toBe("tok-box-a");
        expect(readSecret("RAILWAY_SANDBOX_BOXB_SANDBOXID_TOKEN")).toBe("tok-box-b");
        expect(readSecret("RAILWAY_SANDBOX_DEFAULT_TOKEN")).toBe("tok-anon-box-1");
        expect(readSecret("RAILWAY_SANDBOX_DEFAULT_2_TOKEN")).toBe("tok-anon-box-2");
      }),
    );

    test(
      "wires Output<string> PrivateNetworkEndpoint.name onto Service bindings during Plan.make",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1" } as const;

        yield* seedStack(TEST_STACK, {
          Mesh: createdRow(
            "Mesh",
            "Railway.PrivateNetwork",
            { environment: ref },
            {
              publicId: "net-1",
              networkId: "100",
              name: "railway",
              dnsName: "Mesh-Alpha",
              projectId: "proj-1",
              environmentId: "env-1",
              tags: [],
              createdAt: "2026-01-01T00:00:00Z",
            },
          ),
        });

        const existingState = yield* State;
        const stackSpec = yield* Effect.gen(function* () {
          const mesh = yield* Railway.PrivateNetwork("Mesh", { environment: ref });
          const api = yield* Railway.Service("Api", {
            project: ref,
            name: "api-svc",
            image: "hashicorp/http-echo",
            port: 5678,
          });
          const dynamicPrefix = Output.map(mesh.dnsName, (label) => `${label}-rpc`);
          yield* Railway.PrivateNetworkEndpoint("ApiDns", {
            network: mesh,
            service: api,
            name: dynamicPrefix,
          });
          const caller = yield* Railway.Service("Caller", {
            project: ref,
            image: "hashicorp/http-echo",
            port: 5678,
          });
          const keys = rpcEnvKeys("Api");
          yield* caller.bind`Railway.Service(Api)`({
            env: {
              [keys.host]: api.dnsName,
              [keys.port]: api.port ?? 3000,
              [keys.token]: api.rpcToken,
            },
          });
          return { mesh, api, caller };
        }).pipe(
          Stack.make({
            name: TEST_STACK,
            providers: Railway.providers(),
            state: Layer.succeed(State, existingState),
          }),
          Effect.provideService(Stage, TEST_STAGE),
        );

        const plan = yield* Plan.make(stackSpec).pipe(
          Effect.provide(Railway.providers()),
          Effect.provideService(Stack.Stack, stackSpec),
          Effect.provideService(Stage, TEST_STAGE),
        );

        const apiNode = plan.resources.Api;
        assert(apiNode !== undefined);
        expect(apiNode.action).toBe("create");

        const boundOnPlan = collectBindingState(apiNode.bindings);
        expect(boundOnPlan.privateEndpoint).toBe("mesh-alpha-rpc");
      }),
    );

    test(
      "accepts healthcheck: null on Service and plans an in-place update when clearing it",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        yield* seedStack(TEST_STACK, {
          Api: createdRow(
            "Api",
            "Railway.Service",
            {
              project: ref,
              image: "hashicorp/http-echo",
              port: 5678,
              healthcheck: "/health",
            },
            {
              serviceId: "svc-1",
              name: "api",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "hashicorp/http-echo",
              repo: undefined,
              healthcheckPath: "/health",
              healthcheckTimeout: 300,
              replicas: 1,
              buildCommand: undefined,
              startCommand: undefined,
              cronSchedule: undefined,
              rootDirectory: undefined,
              region: "us-west2",
              limits: undefined,
              registryCredentialsDigest: undefined,
              ipv6Egress: undefined,
              imageUpdates: undefined,
              waitForChecks: undefined,
              port: 5678,
              url: undefined,
              domain: undefined,
              dnsName: "api.railway.internal",
              rpcToken: Redacted.make("tok-1"),
              domainId: undefined,
              deploymentId: "dep-1",
              code: { hash: "hash-1" },
            },
          ),
        });

        const clearPlan = yield* runPlan(
          TEST_STACK,
          Railway.Service("Api", {
            project: ref,
            image: "hashicorp/http-echo",
            port: 5678,
            healthcheck: null,
          }),
        );
        expect(clearPlan.resources.Api?.action).toBe("update");
      }),
    );

    test(
      "Service.diff plans an in-place update for plain-string persisted rpcToken and noop when Redacted",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const baseServiceAttr = {
          serviceId: "svc-1",
          name: "api",
          projectId: "proj-1",
          environmentId: "env-1",
          image: "hashicorp/http-echo",
          repo: undefined,
          healthcheckPath: undefined,
          healthcheckTimeout: undefined,
          replicas: 1,
          buildCommand: undefined,
          startCommand: undefined,
          cronSchedule: undefined,
          rootDirectory: undefined,
          region: "us-west2",
          port: 5678,
          url: undefined,
          domain: undefined,
          dnsName: "api.railway.internal",
          domainId: undefined,
          deploymentId: "dep-1",
          code: { hash: "" },
        };
        const serviceProps = {
          project: ref,
          environment: undefined,
          image: "hashicorp/http-echo",
          port: 5678,
          isExternal: true,
        };

        yield* seedStack(TEST_STACK, {
          Api: createdRow("Api", "Railway.Service", serviceProps, {
            ...baseServiceAttr,
            rpcToken: "tok-1",
          }),
        });
        const legacyPlan = yield* runPlan(
          TEST_STACK,
          Railway.Service("Api", {
            project: ref,
            image: "hashicorp/http-echo",
            port: 5678,
          }),
        );
        expect(legacyPlan.resources.Api?.action).toBe("update");

        yield* seedStack(OTHER_STACK, {
          Api: createdRow("Api", "Railway.Service", serviceProps, {
            ...baseServiceAttr,
            rpcToken: Redacted.make(""),
          }),
        });
        const redactedPlan = yield* runPlan(
          OTHER_STACK,
          Railway.Service("Api", {
            project: ref,
            image: "hashicorp/http-echo",
            port: 5678,
          }),
        );
        expect(redactedPlan.resources.Api?.action).toBe("noop");
      }),
    );

    test(
      "Service.diff replaces delete-first on pending placement only with matching explicit name",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const baseAttr = {
          serviceId: "svc-1",
          name: "api",
          projectId: "proj-1",
          environmentId: "env-1",
          image: "hashicorp/http-echo",
          startCommand: undefined,
          cronSchedule: undefined,
          rootDirectory: undefined,
          region: "us-west2",
          port: 5678,
          url: undefined,
          domain: undefined,
          dnsName: "api.railway.internal",
          domainId: undefined,
          deploymentId: "dep-1",
          code: { hash: "" },
          rpcToken: Redacted.make(""),
        };
        yield* seedStack(TEST_STACK, {
          Api: createdRow(
            "Api",
            "Railway.Service",
            {
              project: ref,
              environment: undefined,
              name: "api",
              image: "hashicorp/http-echo",
              port: 5678,
              isExternal: true,
            },
            baseAttr,
          ),
        });

        const pendingNamedPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const freshEnv = yield* Railway.Environment("FreshEnv", { project: ref });
            yield* Railway.Service("Api", {
              project: ref,
              environment: freshEnv,
              name: "api",
              image: "hashicorp/http-echo",
              port: 5678,
            });
          }),
        );
        expect(pendingNamedPlan.resources.Api?.action).toBe("replace");
        if (pendingNamedPlan.resources.Api?.action === "replace") {
          expect(pendingNamedPlan.resources.Api.deleteFirst).toBe(true);
        }

        const pendingGeneratedPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const freshEnv = yield* Railway.Environment("FreshEnv", { project: ref });
            yield* Railway.Service("Api", {
              project: ref,
              environment: freshEnv,
              image: "hashicorp/http-echo",
              port: 5678,
            });
          }),
        );
        expect(pendingGeneratedPlan.resources.Api?.action).toBe("replace");
        if (pendingGeneratedPlan.resources.Api?.action === "replace") {
          expect(pendingGeneratedPlan.resources.Api.deleteFirst).not.toBe(true);
        }

        const otherEnvPlan = yield* runPlan(
          TEST_STACK,
          Railway.Service("Api", {
            project: ref,
            environment: { environmentId: "env-2" },
            name: "api",
            image: "hashicorp/http-echo",
            port: 5678,
          }),
        );
        expect(otherEnvPlan.resources.Api?.action).toBe("replace");
        if (otherEnvPlan.resources.Api?.action === "replace") {
          expect(otherEnvPlan.resources.Api.deleteFirst).toBe(true);
        }
      }),
    );

    test(
      "Function.diff plans an in-place update for plain-string persisted rpcToken and noop when Redacted",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const rpcToken = Redacted.make("tok-1");
        const source = "export default { fetch: () => new Response('ok') };";
        const codeHash = yield* sha256(source);
        const baseFnAttr = {
          serviceId: "svc-fn",
          name: "fn",
          projectId: "proj-1",
          environmentId: "env-1",
          image: "ghcr.io/railwayapp/function-bun:latest",
          runtime: "bun",
          cronSchedule: undefined,
          sleepApplication: undefined,
          region: "us-west2",
          port: undefined,
          dnsName: "fn.railway.internal",
          url: undefined,
          domain: undefined,
          domainId: undefined,
          deploymentId: "dep-fn",
          code: { hash: codeHash },
        };
        const fnProps = {
          project: ref,
          environment: undefined,
          source,
          rpcToken,
          isExternal: true,
        };
        const tokenRow: ResourceState = {
          ...createdRow("FnRpcToken", "Alchemy.Random", {}, { text: rpcToken }),
          downstream: ["Fn"],
        };

        yield* seedStack(TEST_STACK, {
          FnRpcToken: tokenRow,
          Fn: createdRow("Fn", "Railway.Function", fnProps, {
            ...baseFnAttr,
            rpcToken: "tok-1",
          }),
        });
        const legacyPlan = yield* runPlan(
          TEST_STACK,
          Railway.Function("Fn", {
            project: ref,
            source,
          }),
        );
        expect(legacyPlan.resources.Fn?.action).toBe("update");

        yield* seedStack(OTHER_STACK, {
          FnRpcToken: tokenRow,
          Fn: createdRow("Fn", "Railway.Function", fnProps, {
            ...baseFnAttr,
            rpcToken,
          }),
        });
        const redactedPlan = yield* runPlan(
          OTHER_STACK,
          Railway.Function("Fn", {
            project: ref,
            source,
          }),
        );
        expect(redactedPlan.resources.Fn?.action).toBe("noop");
      }),
    );

    test(
      "Function.diff replaces delete-first on pending placement only with matching explicit name",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const source = 'export default { fetch: () => new Response("ok") };';
        const rpcToken = Redacted.make("tok-1");
        const tokenRow: ResourceState = {
          ...createdRow("FnRpcToken", "Alchemy.Random", {}, { text: rpcToken }),
          downstream: ["Fn"],
        };
        yield* seedStack(TEST_STACK, {
          FnRpcToken: tokenRow,
          Fn: createdRow(
            "Fn",
            "Railway.Function",
            {
              project: ref,
              environment: undefined,
              name: "worker",
              source,
              rpcToken,
              isExternal: true,
            },
            {
              serviceId: "svc-fn",
              name: "worker",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "ghcr.io/railwayapp/function-bun:latest",
              runtime: "bun",
              cronSchedule: undefined,
              sleepApplication: undefined,
              region: "us-west2",
              port: undefined,
              dnsName: "worker.railway.internal",
              url: undefined,
              domain: undefined,
              domainId: undefined,
              deploymentId: "dep-fn",
              code: { hash: "" },
              rpcToken,
            },
          ),
        });

        const pendingNamedPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const freshEnv = yield* Railway.Environment("FreshEnv", { project: ref });
            yield* Railway.Function("Fn", {
              project: ref,
              environment: freshEnv,
              name: "worker",
              source,
            });
          }),
        );
        expect(pendingNamedPlan.resources.Fn?.action).toBe("replace");
        if (pendingNamedPlan.resources.Fn?.action === "replace") {
          expect(pendingNamedPlan.resources.Fn.deleteFirst).toBe(true);
        }

        const pendingGeneratedPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const freshEnv = yield* Railway.Environment("FreshEnv", { project: ref });
            yield* Railway.Function("Fn", {
              project: ref,
              environment: freshEnv,
              source,
            });
          }),
        );
        expect(pendingGeneratedPlan.resources.Fn?.action).toBe("replace");
        if (pendingGeneratedPlan.resources.Fn?.action === "replace") {
          expect(pendingGeneratedPlan.resources.Fn.deleteFirst).not.toBe(true);
        }

        const otherEnvPlan = yield* runPlan(
          TEST_STACK,
          Railway.Function("Fn", {
            project: ref,
            environment: { environmentId: "env-2" },
            name: "worker",
            source,
          }),
        );
        expect(otherEnvPlan.resources.Fn?.action).toBe("replace");
        if (otherEnvPlan.resources.Fn?.action === "replace") {
          expect(otherEnvPlan.resources.Fn.deleteFirst).toBe(true);
        }
      }),
    );

    test(
      "Cdn.diff upgrades legacy state, detects drift, replaces delete-first on target change, and no-ops on in-place Service updates",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const baseServiceRow = (port: number) =>
          createdRow(
            "Api",
            "Railway.Service",
            { project: ref, image: "hashicorp/http-echo", port },
            {
              serviceId: "svc-1",
              name: "api",
              projectId: "proj-1",
              environmentId: "env-1",
              port,
              code: { hash: "" },
              rpcToken: "",
            },
          );
        const fullCdnAttr = {
          serviceId: "svc-1",
          environmentId: "env-1",
          edgeConfigId: "edge-1",
          enabled: true,
          htmlCaching: "auto",
          purgeOnDeploy: "HTML",
          defaultTtlSeconds: 7200,
        };

        yield* seedStack(TEST_STACK, {
          Cache: createdRow(
            "Cache",
            "Railway.Website.Cdn",
            { service: { serviceId: "svc-1" }, environment: { environmentId: "env-1" } },
            {
              serviceId: "svc-1",
              environmentId: "env-1",
              edgeConfigId: "edge-1",
              enabled: true,
            },
          ),
        });
        const legacyUpgrade = yield* runPlan(
          TEST_STACK,
          Railway.Website.Cdn("Cache", {
            service: { serviceId: "svc-1" },
            environment: { environmentId: "env-1" },
          }),
        );
        expect(legacyUpgrade.resources.Cache?.action).toBe("update");

        yield* seedStack(TEST_STACK, {
          Cache: createdRow(
            "Cache",
            "Railway.Website.Cdn",
            { service: { serviceId: "svc-1" }, environment: { environmentId: "env-1" } },
            { ...fullCdnAttr, enabled: false },
          ),
        });
        const disabledDrift = yield* runPlan(
          TEST_STACK,
          Railway.Website.Cdn("Cache", {
            service: { serviceId: "svc-1" },
            environment: { environmentId: "env-1" },
          }),
        );
        expect(disabledDrift.resources.Cache?.action).toBe("update");

        yield* seedStack(TEST_STACK, {
          Cache: createdRow(
            "Cache",
            "Railway.Website.Cdn",
            { service: { serviceId: "svc-1" }, environment: { environmentId: "env-1" } },
            fullCdnAttr,
          ),
        });
        const cachingDrift = yield* runPlan(
          TEST_STACK,
          Railway.Website.Cdn("Cache", {
            service: { serviceId: "svc-1" },
            environment: { environmentId: "env-1" },
            htmlCaching: "FORCE",
            defaultTtlSeconds: 3600,
            purgeOnDeploy: "ALL",
          }),
        );
        expect(cachingDrift.resources.Cache?.action).toBe("update");

        const changedService = yield* runPlan(
          TEST_STACK,
          Railway.Website.Cdn("Cache", {
            service: { serviceId: "svc-2" },
            environment: { environmentId: "env-1" },
          }),
        );
        expect(changedService.resources.Cache?.action).toBe("replace");
        if (changedService.resources.Cache?.action === "replace") {
          expect(changedService.resources.Cache.deleteFirst).toBe(true);
        }

        const changedEnv = yield* runPlan(
          TEST_STACK,
          Railway.Website.Cdn("Cache", {
            service: { serviceId: "svc-1" },
            environment: { environmentId: "env-2" },
          }),
        );
        expect(changedEnv.resources.Cache?.action).toBe("replace");
        if (changedEnv.resources.Cache?.action === "replace") {
          expect(changedEnv.resources.Cache.deleteFirst).toBe(true);
        }

        const pendingService = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const fresh = yield* Railway.Service("Fresh", {
              project: ref,
              image: "hashicorp/http-echo",
              port: 5678,
            });
            return yield* Railway.Website.Cdn("Cache", {
              service: fresh,
              environment: ref,
            });
          }),
        );
        expect(pendingService.resources.Cache?.action).toBe("replace");
        if (pendingService.resources.Cache?.action === "replace") {
          expect(pendingService.resources.Cache.deleteFirst).toBe(true);
        }

        yield* seedStack(TEST_STACK, {
          Api: baseServiceRow(5678),
          Cache: createdRow(
            "Cache",
            "Railway.Website.Cdn",
            { service: { serviceId: "svc-1" }, environment: { environmentId: "env-1" } },
            fullCdnAttr,
          ),
        });
        const inPlaceServiceUpdate = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const api = yield* Railway.Service("Api", {
              project: ref,
              image: "hashicorp/http-echo",
              port: 8080,
            });
            return yield* Railway.Website.Cdn("Cache", {
              service: api,
              environment: ref,
            });
          }),
        );
        expect(inPlaceServiceUpdate.resources.Api?.action).toBe("update");
        expect(inPlaceServiceUpdate.resources.Cache?.action).toBe("noop");
      }),
    );

    test(
      "StaticSite hands a Redacted env value to its Service still redacted",
      Effect.gen(function* () {
        yield* seedStack(TEST_STACK, { Project: projectSeed("initial") });
        const path = yield* Path.Path;
        const cwd = yield* cloneFixture(
          path.join(import.meta.dirname, "Website", "fixtures", "staticsite"),
          {
            prefix: "alchemy-staticsite-env-",
            tempRoot: path.join(import.meta.dirname, "..", "..", ".tmp"),
            entries: ["src", "build.sh"],
          },
        );
        const plan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            return yield* Railway.Website.StaticSite("Blog", {
              project,
              cwd,
              command: "bash build.sh",
              shell: true,
              outdir: "dist",
              env: { PUBLIC: "ok", SECRET: Redacted.make("hunter2") },
            });
          }),
        );
        const node = plan.resources.Blog;
        expect(node?.action).toEqual("create");
        const env = node?.action === "create" ? node.props.env : undefined;
        expect(Redacted.isRedacted(env?.SECRET)).toBe(true);
        const buildNode = Object.values(plan.resources).find(
          (entry) => entry?.resource.LogicalId === "Build",
        );
        expect(buildNode?.action).toEqual("create");
        const buildEnv = buildNode?.action === "create" ? buildNode.props.env : undefined;
        expect(buildEnv).toEqual({ PUBLIC: "ok" });
      }),
    );

    test(
      "a framework site hands a Redacted env value to its Service still redacted",
      Effect.gen(function* () {
        yield* seedStack(TEST_STACK, { Project: projectSeed("initial") });
        const path = yield* Path.Path;
        const rootDir = yield* cloneFixture(
          path.resolve(import.meta.dirname, "../Cloudflare/Website/vite-spa-fixture"),
          {
            prefix: "alchemy-vite-env-railway-",
            tempRoot: path.join(import.meta.dirname, "..", "..", ".tmp"),
            entries: ["index.html", "package.json", "src"],
          },
        );
        const plan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            return yield* Railway.Website.Vite("Web", {
              project,
              rootDir,
              env: { SECRET: Redacted.make("hunter2") },
            });
          }),
        );
        const envOf = (logicalId: string) => {
          const node = Object.values(plan.resources).find(
            (node) => node?.resource.LogicalId === logicalId,
          );
          return node?.action === "create" ? node.props.env : undefined;
        };
        expect(Redacted.isRedacted(envOf("Service")?.SECRET)).toBe(true);
      }),
    );

    test(
      "rejects invalid ServiceLimits during Plan.make before apply",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        yield* seedStack(TEST_STACK, {
          Api: createdRow(
            "Api",
            "Railway.Service",
            { project: ref, image: "hashicorp/http-echo", port: 5678 },
            {
              serviceId: "svc-1",
              name: "api",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "hashicorp/http-echo",
              repo: undefined,
              healthcheckPath: undefined,
              healthcheckTimeout: undefined,
              replicas: 1,
              buildCommand: undefined,
              startCommand: undefined,
              cronSchedule: undefined,
              rootDirectory: undefined,
              region: "us-west2",
              limits: undefined,
              registryCredentialsDigest: undefined,
              ipv6Egress: undefined,
              imageUpdates: undefined,
              waitForChecks: undefined,
              port: 5678,
              url: undefined,
              domain: undefined,
              dnsName: "api.railway.internal",
              rpcToken: Redacted.make("tok-1"),
              domainId: undefined,
              deploymentId: "dep-1",
              code: { hash: "hash-1" },
            },
          ),
        });

        const error = yield* Effect.flip(
          runPlan(
            TEST_STACK,
            Railway.Service("Api", {
              project: ref,
              image: "hashicorp/http-echo",
              port: 5678,
              limits: { cpu: -1 },
            }),
          ),
        );
        expect(error).toBeInstanceOf(Railway.ServiceLimitsInvalid);
      }),
    );

    test(
      "keeps Postgres, MySQL, Mongo, and Redis at noop on in-place Project update and updates on passwordRotation",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        yield* seedStack(TEST_STACK, {
          Project: projectSeed("initial"),
          Pg: createdRow(
            "Pg",
            "Railway.Postgres",
            { project: ref, name: "pg-1", public: false },
            {
              serviceId: "svc-pg",
              name: "pg-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "ghcr.io/railwayapp-templates/postgres-ssl:16",
              imageUpdates: undefined,
              region: "us-west2",
              volumeId: "vol-pg",
              volumeInstanceId: "voli-pg",
              volumeSizeMB: 5120,
              backups: [],
              highAvailability: undefined,
              pooler: undefined,
              frontServiceId: "svc-pg",
              tcpProxyId: undefined,
              tcpProxyDomain: undefined,
              tcpProxyPort: undefined,
              user: "postgres",
              database: "railway",
              connectionUri: Redacted.make("postgresql://u:p@pg-1.railway.internal:5432/railway"),
              directConnectionUri: Redacted.make(
                "postgresql://u:p@pg-1.railway.internal:5432/railway",
              ),
              publicConnectionUri: Redacted.make(""),
              publicDirectConnectionUri: Redacted.make(""),
              pointInTimeRecovery: false,
              pointInTimeRecoveryBucketId: undefined,
              migrationsDir: undefined,
              migrationsTable: undefined,
              migrationsHashes: {},
              importHashes: {},
            },
          ),
          My: createdRow(
            "My",
            "Railway.MySQL",
            { project: ref, name: "my-1", public: false },
            {
              serviceId: "svc-my",
              name: "my-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "mysql:8",
              imageUpdates: undefined,
              region: "us-west2",
              volumeId: "vol-my",
              volumeInstanceId: "voli-my",
              volumeSizeMB: 5120,
              backups: [],
              pointInTimeRecovery: false,
              pointInTimeRecoveryBucketId: undefined,
              highAvailability: undefined,
              frontServiceId: "svc-my",
              tcpProxyId: undefined,
              tcpProxyDomain: undefined,
              tcpProxyPort: undefined,
              user: "root",
              database: "railway",
              connectionUri: Redacted.make("mysql://u:p@my-1.railway.internal:3306/railway"),
              publicConnectionUri: Redacted.make(""),
              migrationsDir: undefined,
              migrationsTable: undefined,
              migrationsHashes: {},
              importHashes: {},
            },
          ),
          Mg: createdRow(
            "Mg",
            "Railway.Mongo",
            { project: ref, name: "mg-1", public: false },
            {
              serviceId: "svc-mg",
              name: "mg-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "mongo:8",
              imageUpdates: undefined,
              region: "us-west2",
              volumeId: "vol-mg",
              volumeInstanceId: "voli-mg",
              volumeSizeMB: 5120,
              backups: [],
              frontServiceId: "svc-mg",
              tcpProxyId: undefined,
              tcpProxyDomain: undefined,
              tcpProxyPort: undefined,
              user: "mongo",
              connectionUri: Redacted.make("mongodb://u:p@mg-1.railway.internal:27017"),
              publicConnectionUri: Redacted.make(""),
              highAvailability: undefined,
            },
          ),
          Rd: createdRow(
            "Rd",
            "Railway.Redis",
            { project: ref, name: "rd-1", public: false },
            {
              serviceId: "svc-rd",
              name: "rd-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "redis:7",
              imageUpdates: undefined,
              region: "us-west2",
              port: 6379,
              privateHost: "rd-1.railway.internal",
              frontServiceId: "svc-rd",
              frontServiceName: "rd-1",
              volumeId: "vol-rd",
              volumeInstanceId: "voli-rd",
              volumeSizeMB: 5120,
              backups: [],
              tcpProxyId: undefined,
              tcpProxyDomain: undefined,
              tcpProxyPort: undefined,
              user: "default",
              connectionUri: Redacted.make("redis://default:p@rd-1.railway.internal:6379"),
              publicConnectionUri: Redacted.make(""),
              highAvailability: undefined,
            },
          ),
        });

        const noopPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "updated" });
            yield* Railway.Postgres("Pg", { project, name: "pg-1" });
            yield* Railway.MySQL("My", { project, name: "my-1" });
            yield* Railway.Mongo("Mg", { project, name: "mg-1" });
            yield* Railway.Redis("Rd", { project, name: "rd-1" });
          }),
        );
        expect(noopPlan.resources.Project?.action).toBe("update");
        expect(noopPlan.resources.Pg?.action).toBe("noop");
        expect(noopPlan.resources.My?.action).toBe("noop");
        expect(noopPlan.resources.Mg?.action).toBe("noop");
        expect(noopPlan.resources.Rd?.action).toBe("noop");

        const rotatePlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            yield* Railway.Postgres("Pg", { project, name: "pg-1", passwordRotation: 1 });
            yield* Railway.MySQL("My", { project, name: "my-1", passwordRotation: 1 });
            yield* Railway.Mongo("Mg", { project, name: "mg-1", passwordRotation: 1 });
            yield* Railway.Redis("Rd", { project, name: "rd-1", passwordRotation: 1 });
          }),
        );
        expect(rotatePlan.resources.Pg?.action).toBe("update");
        expect(rotatePlan.resources.My?.action).toBe("update");
        expect(rotatePlan.resources.Mg?.action).toBe("update");
        expect(rotatePlan.resources.Rd?.action).toBe("update");
      }),
    );

    test(
      "plans in-place update (never replace) for beta.88-shaped Postgres, MySQL, Mongo, and Redis state",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        yield* seedStack(TEST_STACK, {
          Project: projectSeed("initial"),
          Pg: createdRow(
            "Pg",
            "Railway.Postgres",
            { project: ref, name: "pg-1" },
            {
              serviceId: "svc-pg",
              name: "pg-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "postgres:16",
              region: "us-west2",
              volumeId: "vol-pg",
              volumeInstanceId: "voli-pg",
              tcpProxyId: "proxy-pg",
              tcpProxyDomain: "pg.proxy.rlwy.net",
              tcpProxyPort: 15432,
              user: "postgres",
              database: "railway",
              connectionUri: "postgresql://postgres:secret@pg-1.railway.internal:5432/railway",
              publicConnectionUri: "postgresql://postgres:secret@pg.proxy.rlwy.net:15432/railway",
              deploymentId: "dep-pg",
            },
          ),
          My: createdRow(
            "My",
            "Railway.MySQL",
            { project: ref, name: "my-1" },
            {
              serviceId: "svc-my",
              name: "my-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "mysql:8",
              imageUpdates: undefined,
              region: "us-west2",
              volumeId: "vol-my",
              volumeInstanceId: "voli-my",
              tcpProxyId: "proxy-my",
              tcpProxyDomain: "my.proxy.rlwy.net",
              tcpProxyPort: 13306,
              user: "root",
              database: "railway",
              connectionUri: "mysql://root:secret@my-1.railway.internal:3306/railway",
              publicConnectionUri: "mysql://root:secret@my.proxy.rlwy.net:13306/railway",
              deploymentId: "dep-my",
            },
          ),
          Mg: createdRow(
            "Mg",
            "Railway.Mongo",
            { project: ref, name: "mg-1" },
            {
              serviceId: "svc-mg",
              name: "mg-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "mongo:8",
              imageUpdates: undefined,
              region: "us-west2",
              volumeId: "vol-mg",
              volumeInstanceId: "voli-mg",
              tcpProxyId: "proxy-mg",
              tcpProxyDomain: "mg.proxy.rlwy.net",
              tcpProxyPort: 27017,
              user: "mongo",
              database: "railway",
              connectionUri: "mongodb://mongo:secret@mg-1.railway.internal:27017/railway",
              publicConnectionUri: "mongodb://mongo:secret@mg.proxy.rlwy.net:27017/railway",
              deploymentId: "dep-mg",
            },
          ),
          Rd: createdRow(
            "Rd",
            "Railway.Redis",
            { project: ref, name: "rd-1" },
            {
              serviceId: "svc-rd",
              name: "rd-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "redis:7",
              imageUpdates: undefined,
              region: "us-west2",
              port: 6379,
              privateHost: "rd-1.railway.internal",
              deploymentId: "dep-rd",
            },
          ),
        });

        const upgradePlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            yield* Railway.Postgres("Pg", { project, name: "pg-1", public: true });
            yield* Railway.MySQL("My", { project, name: "my-1", public: true });
            yield* Railway.Mongo("Mg", { project, name: "mg-1", public: true });
            yield* Railway.Redis("Rd", { project, name: "rd-1" });
          }),
        );
        expect(upgradePlan.resources.Pg?.action).toBe("update");
        expect(upgradePlan.resources.My?.action).toBe("update");
        expect(upgradePlan.resources.Mg?.action).toBe("update");
        expect(upgradePlan.resources.Rd?.action).toBe("update");
      }),
    );

    test(
      "plans delete-first replace when moving a named database to a sibling environment in the same project",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const siblingEnv = { environmentId: "env-2" };
        const otherProject = { projectId: "proj-2", environmentId: "env-3", workspaceId: "ws-1" };
        yield* seedStack(TEST_STACK, {
          Project: projectSeed("initial"),
          Pg: createdRow(
            "Pg",
            "Railway.Postgres",
            { project: ref, name: "pg-1", public: false },
            {
              serviceId: "svc-pg",
              name: "pg-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "ghcr.io/railwayapp-templates/postgres-ssl:16",
              imageUpdates: undefined,
              region: "us-west2",
              volumeId: "vol-pg",
              volumeInstanceId: "voli-pg",
              volumeSizeMB: 5120,
              backups: [],
              highAvailability: undefined,
              pooler: undefined,
              frontServiceId: "svc-pg",
              tcpProxyId: undefined,
              tcpProxyDomain: undefined,
              tcpProxyPort: undefined,
              user: "postgres",
              database: "railway",
              connectionUri: Redacted.make("postgresql://u:p@pg-1.railway.internal:5432/railway"),
              directConnectionUri: Redacted.make(
                "postgresql://u:p@pg-1.railway.internal:5432/railway",
              ),
              publicConnectionUri: Redacted.make(""),
              publicDirectConnectionUri: Redacted.make(""),
              pointInTimeRecovery: false,
              pointInTimeRecoveryBucketId: undefined,
            },
          ),
        });

        const sameProjectEnvMovePlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            yield* Railway.Postgres("Pg", { project, environment: siblingEnv, name: "pg-1" });
          }),
        );
        expect(sameProjectEnvMovePlan.resources.Pg?.action).toBe("replace");
        if (sameProjectEnvMovePlan.resources.Pg?.action === "replace") {
          expect(sameProjectEnvMovePlan.resources.Pg.deleteFirst).toBe(true);
        }

        const renamedEnvMovePlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            yield* Railway.Postgres("Pg", { project, environment: siblingEnv, name: "pg-2" });
          }),
        );
        expect(renamedEnvMovePlan.resources.Pg?.action).toBe("replace");
        if (renamedEnvMovePlan.resources.Pg?.action === "replace") {
          expect(renamedEnvMovePlan.resources.Pg.deleteFirst).toBeFalsy();
        }

        const crossProjectMovePlan = yield* runPlan(
          TEST_STACK,
          Railway.Postgres("Pg", { project: otherProject, name: "pg-1" }),
        );
        expect(crossProjectMovePlan.resources.Pg?.action).toBe("replace");
        if (crossProjectMovePlan.resources.Pg?.action === "replace") {
          expect(crossProjectMovePlan.resources.Pg.deleteFirst).toBeFalsy();
        }
      }),
    );

    test(
      "managed database diffs list planned deletes when disabling HA, PITR, or pooling, including with combined or unresolved updates",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const pgHa = {
          groupId: "grp-pg",
          proxyServiceId: "svc-pg-proxy",
          proxies: 1,
          replicaServiceIds: ["svc-pg-rep-1", "svc-pg-rep-2"],
          coordinatorServiceIds: ["svc-pg-etcd-1"],
          volumeIds: ["vol-pg-rep-1", "vol-pg-rep-2"],
        };
        const myHa = {
          groupId: "grp-my",
          proxyServiceId: "svc-my-proxy",
          proxies: 1,
          replicaServiceIds: ["svc-my-rep-1"],
          volumeIds: ["vol-my-rep-1"],
        };
        const rdHa = {
          groupId: "grp-rd",
          proxyServiceId: "svc-rd-proxy",
          proxyName: "rd-1-ha",
          proxies: 1,
          replicaServiceIds: ["svc-rd-rep-1"],
          volumeIds: ["vol-rd-rep-1"],
        };
        const mgHa = {
          groupId: "grp-mg",
          proxyServiceId: "svc-mg-proxy",
          proxyName: "mg-1-ha",
          proxies: 1,
          replicaServiceIds: ["svc-mg-rep-1"],
          volumeIds: ["vol-mg-rep-1"],
        };
        yield* seedStack(TEST_STACK, {
          Project: projectSeed("initial"),
          Pg: createdRow(
            "Pg",
            "Railway.Postgres",
            {
              project: ref,
              name: "pg-1",
              public: false,
              highAvailability: true,
              pointInTimeRecovery: true,
              pooling: { mode: "transaction" },
            },
            {
              serviceId: "svc-pg",
              name: "pg-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "ghcr.io/railwayapp-templates/postgres-ssl:16",
              imageUpdates: undefined,
              region: "us-west2",
              volumeId: "vol-pg",
              volumeInstanceId: "voli-pg",
              volumeSizeMB: 5120,
              backups: [],
              highAvailability: pgHa,
              pooler: { serviceId: "svc-pg-bouncer", mode: "transaction" },
              frontServiceId: "svc-pg-bouncer",
              tcpProxyId: undefined,
              tcpProxyDomain: undefined,
              tcpProxyPort: undefined,
              user: "postgres",
              database: "railway",
              connectionUri: Redacted.make("postgresql://u:p@pg-1.railway.internal:5432/railway"),
              directConnectionUri: Redacted.make(
                "postgresql://u:p@pg-1.railway.internal:5432/railway",
              ),
              publicConnectionUri: Redacted.make(""),
              publicDirectConnectionUri: Redacted.make(""),
              pointInTimeRecovery: true,
              pointInTimeRecoveryBucketId: "bkt-pg-wal",
            },
          ),
          My: createdRow(
            "My",
            "Railway.MySQL",
            {
              project: ref,
              name: "my-1",
              public: false,
              highAvailability: true,
              pointInTimeRecovery: true,
            },
            {
              serviceId: "svc-my",
              name: "my-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "mysql:8",
              imageUpdates: undefined,
              region: "us-west2",
              volumeId: "vol-my",
              volumeInstanceId: "voli-my",
              volumeSizeMB: 5120,
              backups: [],
              highAvailability: myHa,
              frontServiceId: "svc-my-proxy",
              tcpProxyId: undefined,
              tcpProxyDomain: undefined,
              tcpProxyPort: undefined,
              user: "root",
              database: "railway",
              connectionUri: Redacted.make("mysql://root:p@my-1.railway.internal:3306/railway"),
              publicConnectionUri: Redacted.make(""),
              pointInTimeRecovery: true,
              pointInTimeRecoveryBucketId: "bkt-my-binlog",
            },
          ),
          Rd: createdRow(
            "Rd",
            "Railway.Redis",
            { project: ref, name: "rd-1", public: false, highAvailability: true },
            {
              serviceId: "svc-rd",
              name: "rd-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "redis:7",
              imageUpdates: undefined,
              region: "us-west2",
              port: 6379,
              privateHost: "rd-1-ha.railway.internal",
              frontServiceId: "svc-rd-proxy",
              frontServiceName: "rd-1-ha",
              volumeId: "vol-rd",
              volumeInstanceId: "voli-rd",
              volumeSizeMB: 5120,
              backups: [],
              tcpProxyId: undefined,
              tcpProxyDomain: undefined,
              tcpProxyPort: undefined,
              connectionUri: Redacted.make("redis://default:p@rd-1-ha.railway.internal:6379"),
              publicConnectionUri: Redacted.make(""),
              highAvailability: rdHa,
            },
          ),
          Mg: createdRow(
            "Mg",
            "Railway.Mongo",
            { project: ref, name: "mg-1", public: false, highAvailability: true },
            {
              serviceId: "svc-mg",
              name: "mg-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "mongo:8",
              imageUpdates: undefined,
              region: "us-west2",
              volumeId: "vol-mg",
              volumeInstanceId: "voli-mg",
              volumeSizeMB: 5120,
              backups: [],
              frontServiceId: "svc-mg-proxy",
              tcpProxyId: undefined,
              tcpProxyDomain: undefined,
              tcpProxyPort: undefined,
              user: "mongo",
              connectionUri: Redacted.make("mongodb://mongo:p@mg-1-ha.railway.internal:27017"),
              publicConnectionUri: Redacted.make(""),
              highAvailability: mgHa,
            },
          ),
        });

        const expectedPgDeletes = [
          { name: "WAL archive bucket bkt-pg-wal", type: "Railway.Bucket" },
          { name: "svc-pg-proxy", type: "Railway.Service" },
          { name: "svc-pg-rep-1", type: "Railway.Service" },
          { name: "svc-pg-rep-2", type: "Railway.Service" },
          { name: "svc-pg-etcd-1", type: "Railway.Service" },
          { name: "vol-pg-rep-1", type: "Railway.Volume" },
          { name: "vol-pg-rep-2", type: "Railway.Volume" },
          { name: "PgBouncer svc-pg-bouncer", type: "Railway.Service" },
        ];

        // Combined update (rename + volume grow) still reports deletes when disabling features.
        const combinedDisablePlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            yield* Railway.Postgres("Pg", {
              project,
              name: "pg-renamed",
              volumeSizeMB: 10240,
              highAvailability: false,
              pointInTimeRecovery: false,
              pooling: false,
            });
            yield* Railway.MySQL("My", {
              project,
              name: "my-1",
              highAvailability: false,
              pointInTimeRecovery: false,
            });
            yield* Railway.Redis("Rd", { project, name: "rd-1" });
            yield* Railway.Mongo("Mg", { project, name: "mg-1", highAvailability: false });
          }),
        );
        expect(combinedDisablePlan.resources.Pg).toMatchObject({
          action: "update",
          deletes: expectedPgDeletes,
        });
        expect(combinedDisablePlan.resources.My).toMatchObject({
          action: "update",
          deletes: [
            { name: "binlog archive bucket bkt-my-binlog", type: "Railway.Bucket" },
            { name: "svc-my-proxy", type: "Railway.Service" },
            { name: "svc-my-rep-1", type: "Railway.Service" },
            { name: "vol-my-rep-1", type: "Railway.Volume" },
          ],
        });
        expect(combinedDisablePlan.resources.Rd).toMatchObject({
          action: "update",
          deletes: [
            { name: "svc-rd-proxy", type: "Railway.Service" },
            { name: "svc-rd-rep-1", type: "Railway.Service" },
            { name: "vol-rd-rep-1", type: "Railway.Volume" },
          ],
        });
        expect(combinedDisablePlan.resources.Mg).toMatchObject({
          action: "update",
          deletes: [
            { name: "svc-mg-proxy", type: "Railway.Service" },
            { name: "svc-mg-rep-1", type: "Railway.Service" },
            { name: "vol-mg-rep-1", type: "Railway.Volume" },
          ],
        });

        // Unresolved sibling prop must not hide planned deletes.
        const unresolvedSiblingPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            const fresh = yield* Railway.Service("FreshSvc", {
              project: ref,
              image: "hashicorp/http-echo",
              port: 5678,
            });
            yield* Railway.Postgres("Pg", {
              project,
              name: Output.map(fresh.url, (url) => url ?? "pg-next"),
              highAvailability: false,
              pointInTimeRecovery: false,
              pooling: false,
            });
          }),
        );
        expect(unresolvedSiblingPlan.resources.Pg).toMatchObject({
          action: "update",
          deletes: expectedPgDeletes,
        });

        // Keeping features enabled on a non-destructive update reports no deletes.
        const keepOnPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            yield* Railway.Postgres("Pg", {
              project,
              name: "pg-1",
              volumeSizeMB: 10240,
              highAvailability: { proxies: 2 },
              pointInTimeRecovery: true,
              pooling: { mode: "session" },
            });
          }),
        );
        expect(keepOnPlan.resources.Pg?.action).toBe("update");
        if (keepOnPlan.resources.Pg?.action === "update") {
          expect(keepOnPlan.resources.Pg.deletes).toBeUndefined();
        }
      }),
    );

    test(
      "plans imageUpdates across Postgres, MySQL, Mongo, and Redis and validates windows at plan time",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const canonicalPolicy: Railway.ObservedImageUpdates = {
          type: "patch",
          tagMode: "semver",
          schedule: [
            { day: 0, startHour: 2, endHour: 4 },
            { day: 6, startHour: 1, endHour: 5 },
          ],
        };
        const seedWithPolicy = (imageUpdates: Railway.ObservedImageUpdates | undefined) =>
          seedStack(TEST_STACK, {
            Project: projectSeed("initial"),
            Pg: createdRow(
              "Pg",
              "Railway.Postgres",
              { project: ref, name: "pg-1", public: false },
              {
                serviceId: "svc-pg",
                name: "pg-1",
                projectId: "proj-1",
                environmentId: "env-1",
                image: "ghcr.io/railwayapp-templates/postgres-ssl:16",
                imageUpdates,
                region: "us-west2",
                volumeId: "vol-pg",
                volumeInstanceId: "voli-pg",
                volumeSizeMB: 5120,
                backups: [],
                highAvailability: undefined,
                pooler: undefined,
                frontServiceId: "svc-pg",
                tcpProxyId: undefined,
                tcpProxyDomain: undefined,
                tcpProxyPort: undefined,
                user: "postgres",
                database: "railway",
                connectionUri: Redacted.make("postgresql://u:p@pg-1.railway.internal:5432/railway"),
                directConnectionUri: Redacted.make(
                  "postgresql://u:p@pg-1.railway.internal:5432/railway",
                ),
                publicConnectionUri: Redacted.make(""),
                publicDirectConnectionUri: Redacted.make(""),
                pointInTimeRecovery: false,
                pointInTimeRecoveryBucketId: undefined,
              },
            ),
            My: createdRow(
              "My",
              "Railway.MySQL",
              { project: ref, name: "my-1", public: false },
              {
                serviceId: "svc-my",
                name: "my-1",
                projectId: "proj-1",
                environmentId: "env-1",
                image: "mysql:8",
                imageUpdates,
                region: "us-west2",
                volumeId: "vol-my",
                volumeInstanceId: "voli-my",
                volumeSizeMB: 5120,
                backups: [],
                pointInTimeRecovery: false,
                pointInTimeRecoveryBucketId: undefined,
                highAvailability: undefined,
                frontServiceId: "svc-my",
                tcpProxyId: undefined,
                tcpProxyDomain: undefined,
                tcpProxyPort: undefined,
                user: "root",
                database: "railway",
                connectionUri: Redacted.make("mysql://u:p@my-1.railway.internal:3306/railway"),
                publicConnectionUri: Redacted.make(""),
              },
            ),
            Mg: createdRow(
              "Mg",
              "Railway.Mongo",
              { project: ref, name: "mg-1", public: false },
              {
                serviceId: "svc-mg",
                name: "mg-1",
                projectId: "proj-1",
                environmentId: "env-1",
                image: "mongo:8",
                imageUpdates,
                region: "us-west2",
                volumeId: "vol-mg",
                volumeInstanceId: "voli-mg",
                volumeSizeMB: 5120,
                backups: [],
                frontServiceId: "svc-mg",
                tcpProxyId: undefined,
                tcpProxyDomain: undefined,
                tcpProxyPort: undefined,
                user: "mongo",
                connectionUri: Redacted.make("mongodb://u:p@mg-1.railway.internal:27017"),
                publicConnectionUri: Redacted.make(""),
                highAvailability: undefined,
              },
            ),
            Rd: createdRow(
              "Rd",
              "Railway.Redis",
              { project: ref, name: "rd-1", public: false },
              {
                serviceId: "svc-rd",
                name: "rd-1",
                projectId: "proj-1",
                environmentId: "env-1",
                image: "redis:7",
                imageUpdates,
                region: "us-west2",
                port: 6379,
                privateHost: "rd-1.railway.internal",
                frontServiceId: "svc-rd",
                frontServiceName: "rd-1",
                volumeId: "vol-rd",
                volumeInstanceId: "voli-rd",
                volumeSizeMB: 5120,
                backups: [],
                tcpProxyId: undefined,
                tcpProxyDomain: undefined,
                tcpProxyPort: undefined,
                user: "default",
                connectionUri: Redacted.make("redis://default:p@rd-1.railway.internal:6379"),
                publicConnectionUri: Redacted.make(""),
                highAvailability: undefined,
              },
            ),
          });

        // 1. Setting imageUpdates plans an in-place update with no deletes.
        yield* seedWithPolicy(undefined);
        const setPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            const imageUpdates: Railway.ImageUpdates = {
              type: "patch",
              tagMode: "semver",
              schedule: [{ day: 6, startHour: 2, endHour: 6 }],
            };
            yield* Railway.Postgres("Pg", { project, name: "pg-1", imageUpdates });
            yield* Railway.MySQL("My", { project, name: "my-1", imageUpdates });
            yield* Railway.Mongo("Mg", { project, name: "mg-1", imageUpdates });
            yield* Railway.Redis("Rd", { project, name: "rd-1", imageUpdates });
          }),
        );
        for (const id of ["Pg", "My", "Mg", "Rd"] as const) {
          const entry = setPlan.resources[id];
          expect(entry?.action).toBe("update");
          if (entry?.action === "update") {
            expect(entry.deletes).toBeUndefined();
          }
        }

        // 2. Reordered schedule windows matching canonical output.imageUpdates plan noop.
        yield* seedWithPolicy(canonicalPolicy);
        const reorderedPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            const imageUpdates: Railway.ImageUpdates = {
              type: "patch",
              tagMode: "semver",
              schedule: [
                { day: 6, startHour: 1, endHour: 5 },
                { day: 0, startHour: 2, endHour: 4 },
              ],
            };
            yield* Railway.Postgres("Pg", { project, name: "pg-1", imageUpdates });
            yield* Railway.MySQL("My", { project, name: "my-1", imageUpdates });
            yield* Railway.Mongo("Mg", { project, name: "mg-1", imageUpdates });
            yield* Railway.Redis("Rd", { project, name: "rd-1", imageUpdates });
          }),
        );
        for (const id of ["Pg", "My", "Mg", "Rd"] as const) {
          expect(reorderedPlan.resources[id]?.action).toBe("noop");
        }

        // 3. Omitting imageUpdates when output.imageUpdates is set leaves Railway's policy alone (noop).
        const omittedPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            yield* Railway.Postgres("Pg", { project, name: "pg-1" });
            yield* Railway.MySQL("My", { project, name: "my-1" });
            yield* Railway.Mongo("Mg", { project, name: "mg-1" });
            yield* Railway.Redis("Rd", { project, name: "rd-1" });
          }),
        );
        for (const id of ["Pg", "My", "Mg", "Rd"] as const) {
          expect(omittedPlan.resources[id]?.action).toBe("noop");
        }

        // 4. Invalid schedule windows fail at plan time with ServiceImageUpdatesInvalid across all 4 DBs.
        const badPolicy: Railway.ImageUpdates = {
          type: "patch",
          schedule: [{ day: 6, startHour: 6, endHour: 2 }],
        };
        for (const make of [
          (project: Railway.Project) =>
            Railway.Postgres("Pg", { project, name: "pg-1", imageUpdates: badPolicy }),
          (project: Railway.Project) =>
            Railway.MySQL("My", { project, name: "my-1", imageUpdates: badPolicy }),
          (project: Railway.Project) =>
            Railway.Mongo("Mg", { project, name: "mg-1", imageUpdates: badPolicy }),
          (project: Railway.Project) =>
            Railway.Redis("Rd", { project, name: "rd-1", imageUpdates: badPolicy }),
        ]) {
          const failure = yield* runPlan(
            TEST_STACK,
            Effect.gen(function* () {
              const project = yield* Railway.Project("Project", { description: "initial" });
              yield* make(project);
            }),
          ).pipe(Effect.flip);
          expect(failure).toBeInstanceOf(Railway.ServiceImageUpdatesInvalid);
        }
      }),
    );

    test(
      "removing migrations from Postgres or MySQL plans an in-place update instead of noop",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        yield* seedStack(TEST_STACK, {
          Pg: createdRow(
            "Pg",
            "Railway.Postgres",
            {
              project: ref,
              public: true,
              migrations: "./migrations",
            },
            {
              serviceId: "pg-1",
              name: "pg-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "ghcr.io/railwayapp-templates/postgres-ssl:16",
              imageUpdates: undefined,
              region: "us-west2",
              volumeId: "vol-pg",
              volumeInstanceId: "voli-pg",
              volumeSizeMB: 500,
              backups: [],
              highAvailability: undefined,
              pooler: undefined,
              frontServiceId: "pg-1",
              tcpProxyId: "tcp-pg",
              tcpProxyDomain: "pg.proxy.rlwy.net",
              tcpProxyPort: 15432,
              user: "postgres",
              database: "railway",
              connectionUri: Redacted.make("postgresql://u:p@pg-1.railway.internal:5432/railway"),
              directConnectionUri: Redacted.make(
                "postgresql://u:p@pg-1.railway.internal:5432/railway",
              ),
              publicConnectionUri: Redacted.make(
                "postgresql://u:p@pg.proxy.rlwy.net:15432/railway",
              ),
              publicDirectConnectionUri: Redacted.make(
                "postgresql://u:p@pg.proxy.rlwy.net:15432/railway",
              ),
              pointInTimeRecovery: false,
              pointInTimeRecoveryBucketId: undefined,
              migrationsDir: "./migrations",
              migrationsTable: "__alchemy_migrations",
              migrationsHashes: { "0001.sql": "abc" },
              importHashes: {},
            },
          ),
          My: createdRow(
            "My",
            "Railway.MySQL",
            {
              project: ref,
              public: true,
              migrations: "./migrations",
            },
            {
              serviceId: "my-1",
              name: "my-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "mysql:8",
              imageUpdates: undefined,
              region: "us-west2",
              volumeId: "vol-my",
              volumeInstanceId: "voli-my",
              volumeSizeMB: 500,
              backups: [],
              pointInTimeRecovery: false,
              pointInTimeRecoveryBucketId: undefined,
              highAvailability: undefined,
              frontServiceId: "my-1",
              tcpProxyId: "tcp-my",
              tcpProxyDomain: "my.proxy.rlwy.net",
              tcpProxyPort: 13306,
              user: "root",
              database: "railway",
              connectionUri: Redacted.make("mysql://u:p@my-1.railway.internal:3306/railway"),
              publicConnectionUri: Redacted.make("mysql://u:p@my.proxy.rlwy.net:13306/railway"),
              migrationsDir: "./migrations",
              migrationsTable: "__alchemy_migrations",
              migrationsHashes: { "0001.sql": "abc" },
              importHashes: {},
            },
          ),
        });

        const clearedPlan = yield* runPlan(
          TEST_STACK,
          Effect.gen(function* () {
            yield* Railway.Postgres("Pg", { project: ref, public: true });
            yield* Railway.MySQL("My", { project: ref, public: true });
          }),
        );
        expect(clearedPlan.resources.Pg?.action).toBe("update");
        expect(clearedPlan.resources.My?.action).toBe("update");
      }),
    );

    test(
      "fails at plan time with DrizzleV0LayoutError even when toggling public or pooling alongside migrations",
      Effect.gen(function* () {
        const ref = { projectId: "proj-1", environmentId: "env-1", workspaceId: "ws-1" };
        const drizzleV0Dir = new URL("../SQL/Migrations/fixtures/drizzle-v0", import.meta.url)
          .pathname;
        yield* seedStack(TEST_STACK, {
          Pg: createdRow(
            "Pg",
            "Railway.Postgres",
            {
              project: ref,
              public: false,
            },
            {
              serviceId: "pg-1",
              name: "pg-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "ghcr.io/railwayapp-templates/postgres-ssl:16",
              imageUpdates: undefined,
              region: "us-west2",
              volumeId: "vol-pg",
              volumeInstanceId: "voli-pg",
              volumeSizeMB: 500,
              backups: [],
              highAvailability: undefined,
              pooler: undefined,
              frontServiceId: "pg-1",
              tcpProxyId: undefined,
              tcpProxyDomain: undefined,
              tcpProxyPort: undefined,
              user: "postgres",
              database: "railway",
              connectionUri: Redacted.make("postgresql://u:p@pg-1.railway.internal:5432/railway"),
              directConnectionUri: Redacted.make(
                "postgresql://u:p@pg-1.railway.internal:5432/railway",
              ),
              publicConnectionUri: Redacted.make(""),
              publicDirectConnectionUri: Redacted.make(""),
              pointInTimeRecovery: false,
              pointInTimeRecoveryBucketId: undefined,
            },
          ),
          My: createdRow(
            "My",
            "Railway.MySQL",
            {
              project: ref,
              public: false,
            },
            {
              serviceId: "my-1",
              name: "my-1",
              projectId: "proj-1",
              environmentId: "env-1",
              image: "mysql:8",
              imageUpdates: undefined,
              region: "us-west2",
              volumeId: "vol-my",
              volumeInstanceId: "voli-my",
              volumeSizeMB: 500,
              backups: [],
              pointInTimeRecovery: false,
              pointInTimeRecoveryBucketId: undefined,
              highAvailability: undefined,
              frontServiceId: "my-1",
              tcpProxyId: undefined,
              tcpProxyDomain: undefined,
              tcpProxyPort: undefined,
              user: "root",
              database: "railway",
              connectionUri: Redacted.make("mysql://u:p@my-1.railway.internal:3306/railway"),
              publicConnectionUri: Redacted.make(""),
            },
          ),
        });

        const pgError = yield* runPlan(
          TEST_STACK,
          Railway.Postgres("Pg", {
            project: ref,
            public: true,
            migrations: drizzleV0Dir,
          }),
        ).pipe(Effect.flip);
        expect(pgError).toMatchObject({ _tag: "DrizzleV0LayoutError" });

        const pgPoolError = yield* runPlan(
          TEST_STACK,
          Railway.Postgres("Pg", {
            project: ref,
            public: false,
            pooling: true,
            migrations: drizzleV0Dir,
          }),
        ).pipe(Effect.flip);
        expect(pgPoolError).toMatchObject({ _tag: "DrizzleV0LayoutError" });

        const myError = yield* runPlan(
          TEST_STACK,
          Railway.MySQL("My", {
            project: ref,
            public: true,
            migrations: drizzleV0Dir,
          }),
        ).pipe(Effect.flip);
        expect(myError).toMatchObject({ _tag: "DrizzleV0LayoutError" });
      }),
    );

    test(
      "isTransientConnectError matches pg timeout expired and transient socket codes only",
      Effect.sync(() => {
        expect(isTransientConnectError(new Error("timeout expired"))).toBe(true);
        for (const code of [
          "ETIMEDOUT",
          "ECONNREFUSED",
          "ENOTFOUND",
          "EAI_AGAIN",
          "ECONNRESET",
          "PROTOCOL_CONNECTION_LOST",
        ]) {
          expect(
            isTransientConnectError(Object.assign(new Error("connect failed"), { code })),
          ).toBe(true);
        }

        expect(
          isTransientConnectError(new Error('password authentication failed for user "postgres"')),
        ).toBe(false);
        expect(
          isTransientConnectError(
            Object.assign(new Error("password authentication failed"), { code: "28P01" }),
          ),
        ).toBe(false);
        expect(isTransientConnectError(null)).toBe(false);
        expect(isTransientConnectError(undefined)).toBe(false);
        expect(isTransientConnectError("timeout expired")).toBe(false);
        expect(isTransientConnectError({ code: "ETIMEDOUT" })).toBe(false);
        expect(isTransientConnectError({ message: "timeout expired" })).toBe(false);
      }),
    );
  },
);

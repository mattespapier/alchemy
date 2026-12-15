import * as Railway from "@alchemy.run/railway";
import { matchesAlchemyPhysicalName } from "@alchemy.run/railway/Metadata";
import { createProject } from "@alchemy.run/railway/Project";
import { assert, describe, expect } from "@alchemy.run/test";
import * as Test from "@alchemy.run/test/Alchemy";
import * as TestCore from "@alchemy.run/test/Core";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import { adopt } from "alchemy/AdoptPolicy";
import { DestroyError } from "alchemy/Apply";
import * as Nuke from "alchemy/Nuke";
import * as Provider from "alchemy/Provider";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import { MinimumLogLevel } from "effect/References";
import { stageSuffix, testName } from "../../names.ts";
import { commitBucketPatch, createBucket, removeHandMade } from "../bucketQueries.ts";
import { deleteAgent, waitUntilAgentGone } from "../cloudAgentQueries.ts";
import { Api, ApiLive } from "../fixtures/rpc-api.ts";
import RpcQuery from "../fixtures/rpc-query.ts";
import { railwayApi } from "../limit.ts";
import { nukeContext } from "../nukeQueries.ts";
import { deleteProject, waitUntilGone as waitUntilProjectGone } from "../projectQueries.ts";
import { makeRailwayPartitionTest } from "../railwayTest.ts";
import {
  checkpointPrograms,
  createSandboxCheckpoint,
  deleteSandboxCheckpoint,
  listLive as listLiveCheckpoints,
} from "../sandboxCheckpointQueries.ts";
import { waitUntilGone as waitUntilSandboxGone } from "../sandboxQueries.ts";
import { readService, waitUntilGone as waitUntilServiceGone } from "../serviceQueries.ts";
import { providersWith, railwayWith } from "../tokenProviders.ts";
import { deleteVariable, VALUE_A, VALUE_B, waitUntilVariableGone } from "../variableQueries.ts";
import { readVolumeInstance } from "../volumeQueries.ts";

const {
  test,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest({ providers: Railway.providers() }, "OwnershipClaims", {
  ownProject: true,
});

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const readIacPartials = Query.fn((id: string) => ({
  iacPartials: RailwayApi.environment({ id }).iacPartials,
}));

const claimedIn = (environmentId: string) =>
  readIacPartials(environmentId).pipe(Effect.map((env) => Object.keys(env.iacPartials ?? {})));

describe("Sandbox", () => {
  // The stage's claim marks the sandbox as Alchemy's, so nuke is handed it to delete.
  inPartition(
    "a sandbox is claimed while deployed and released once destroyed",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();
        const { box, environment } = yield* stack.deploy(
          Effect.gen(function* () {
            const { environment } = yield* sharedPartition;
            const box = yield* Railway.Sandbox("Claimed", { environment, idleTimeoutMinutes: 5 });
            return { box, environment };
          }),
        );
        const address = `sandbox.${box.sandboxId}`;
        expect(yield* claimedIn(box.environmentId)).toContain(address);
        // The claim makes the environment holding only this sandbox Alchemy's too.
        const environments = yield* Provider.findProvider(Railway.Environment);
        const listedEnvironments = environments
          .list()
          .pipe(Effect.map((rows) => rows.map((row) => row.environmentId)));
        expect(yield* listedEnvironments).toContain(environment.environmentId);

        yield* stack.destroy();
        expect(yield* waitUntilSandboxGone(box.environmentId, box.sandboxId)).toEqual("gone");
        expect(yield* claimedIn(box.environmentId)).not.toContain(address);
        expect(yield* listedEnvironments).toContain(environment.environmentId);
      }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:projectenvironment",
        "provider:railway:sandbox",
        "live",
      ],
      timeout: 120_000,
    },
  );
});

describe("Bucket", () => {
  // Nuke deletes what Bucket.list returns, so a hand-made bucket with no Alchemy claim must stay out of it.
  test.provider(
    "list leaves out an unclaimed look-alike bucket",
    (stack) => {
      let handMade: { environmentId: string; projectId: string; id: string } | undefined;
      return Effect.gen(function* () {
        yield* stack.destroy();
        const name = `${testName("hand")}-bkt-abcdefghijklmnop`;
        const { project, bucket } = yield* stack.deploy(
          Effect.gen(function* () {
            const project = yield* Railway.Project("BucketClaims");
            const bucket = yield* Railway.Bucket("Listed", { project });
            return { project, bucket };
          }),
        );
        const { id } = yield* createBucket(project.projectId, name);
        handMade = { environmentId: project.environmentId, projectId: project.projectId, id };
        yield* commitBucketPatch(project.environmentId, id, {
          region: bucket.region ?? "sjc",
          isCreated: true,
        });

        const provider = yield* Provider.findProvider(Railway.Bucket);
        const listed = (yield* provider.list()).map((row) => row.bucketId);
        expect({
          stackBucket: listed.includes(bucket.bucketId),
          handMade: listed.includes(id),
        }).toEqual({ stackBucket: true, handMade: false });

        yield* removeHandMade(handMade);
        handMade = undefined;
        yield* stack.destroy();
      }).pipe(
        Effect.ensuring(
          Effect.suspend(() =>
            handMade === undefined ? Effect.void : removeHandMade(handMade),
          ).pipe(Effect.ignore),
        ),
        Effect.ensuring(stack.destroy().pipe(Effect.ignore)),
        logLevel,
      );
    },
    {
      tags: ["provider:railway", "provider:railway:bucket", "provider:railway:project", "live"],
      timeout: 240_000,
    },
  );

  // A bucket's claim lives in each environment, so an instance in an environment where no
  // Alchemy stage claims the bucket stays out of the list nuke deletes from.
  test.provider(
    "list leaves out a claimed bucket's instance in an environment that holds no claim",
    (stack) => {
      let handMade: { environmentId: string; projectId: string; id: string } | undefined;
      return Effect.gen(function* () {
        yield* stack.destroy();
        const { project, second, bucket } = yield* stack.deploy(
          Effect.gen(function* () {
            const project = yield* Railway.Project("BucketClaimsEnv");
            const second = yield* Railway.Environment("Second", { project });
            const bucket = yield* Railway.Bucket("Claimed", { project });
            return { project, second, bucket };
          }),
        );
        handMade = {
          environmentId: second.environmentId,
          projectId: project.projectId,
          id: bucket.bucketId,
        };
        yield* commitBucketPatch(second.environmentId, bucket.bucketId, {
          region: bucket.region ?? "sjc",
          isCreated: true,
        });

        const provider = yield* Provider.findProvider(Railway.Bucket);
        const listed = (yield* provider.list())
          .filter((row) => row.bucketId === bucket.bucketId)
          .map((row) => row.environmentId);
        expect(listed).toEqual([project.environmentId]);

        yield* removeHandMade(handMade);
        handMade = undefined;
        yield* stack.destroy();
      }).pipe(
        Effect.ensuring(
          Effect.suspend(() =>
            handMade === undefined ? Effect.void : removeHandMade(handMade),
          ).pipe(Effect.ignore),
        ),
        Effect.ensuring(stack.destroy().pipe(Effect.ignore)),
        logLevel,
      );
    },
    {
      tags: [
        "provider:railway",
        "provider:railway:bucket",
        "provider:railway:project",
        "provider:railway:projectenvironment",
        "live",
      ],
      timeout: 240_000,
    },
  );
});

describe("Variable", () => {
  const upsertVariable = Query.fn(
    (input: { projectId: string; environmentId: string; name: string; value: string }) =>
      RailwayApi.variableUpsert({
        input: { ...input, value: Redacted.make(input.value), skipDeploys: true },
      }),
  );

  // Nuke deletes what Variable.list returns, so a hand-set shared variable with no Alchemy claim
  // must stay out of it even when its name has Alchemy's generated shape.
  inPartition(
    "list leaves out an unclaimed look-alike shared variable until it is adopted",
    (stack) => {
      let handMade: { projectId: string; environmentId: string; name: string } | undefined;
      return Effect.gen(function* () {
        yield* stack.destroy();
        const name = `${testName("hand")}-var-abcdefghijklmnop`;
        const userName = `CUSTOM_${testName("shared")
          .replace(/[^a-z0-9]/gi, "_")
          .toUpperCase()}`;
        expect(matchesAlchemyPhysicalName(userName)).toBe(false);
        const program = (adopted: boolean) =>
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const variable = yield* Railway.Variable("Listed", {
              project,
              environment,
              value: VALUE_A,
            });
            const userNamed = yield* Railway.Variable("UserNamed", {
              project,
              environment,
              name: userName,
              value: VALUE_A,
            });
            const taken = adopted
              ? yield* Railway.Variable("Adopted", {
                  project,
                  environment,
                  name,
                  value: VALUE_B,
                }).pipe(adopt(true))
              : undefined;
            return { project, environment, variable, userNamed, taken };
          });
        const created = yield* stack.deploy(program(false));
        const { projectId, environmentId } = created.variable;
        handMade = { projectId, environmentId, name };
        yield* upsertVariable({ projectId, environmentId, name, value: Redacted.value(VALUE_A) });

        const provider = yield* Provider.findProvider(Railway.Variable);
        const listedNames = provider
          .list()
          .pipe(
            Effect.map((rows) =>
              rows.filter((row) => row.environmentId === environmentId).map((row) => row.name),
            ),
          );
        const before = yield* listedNames;
        const address = `sharedVariable.${created.variable.name}`;
        const userAddress = `sharedVariable.${userName}`;
        const claimsBefore = yield* claimedIn(environmentId);
        expect({
          claim: claimsBefore.includes(address),
          userClaim: claimsBefore.includes(userAddress),
          stackVariable: before.includes(created.variable.name),
          userNamed: before.includes(userName),
          handMade: before.includes(name),
        }).toEqual({
          claim: true,
          userClaim: true,
          stackVariable: true,
          userNamed: true,
          handMade: false,
        });

        const adopted = yield* stack.deploy(program(true));
        expect(adopted.taken?.name).toEqual(name);
        expect((yield* listedNames).includes(name)).toBe(true);

        yield* stack.destroy();
        handMade = undefined;
        expect(yield* waitUntilVariableGone(projectId, environmentId, name)).toEqual("gone");
        expect(yield* waitUntilVariableGone(projectId, environmentId, userName)).toEqual("gone");
        const claims = yield* claimedIn(environmentId);
        expect({
          stackVariable: claims.includes(address),
          userNamed: claims.includes(userAddress),
          adopted: claims.includes(`sharedVariable.${name}`),
        }).toEqual({ stackVariable: false, userNamed: false, adopted: false });
      }).pipe(
        Effect.ensuring(
          Effect.suspend(() =>
            handMade === undefined ? Effect.void : deleteVariable(handMade),
          ).pipe(Effect.ignore),
        ),
        Effect.ensuring(stack.destroy().pipe(Effect.ignore)),
        logLevel,
      );
    },
    {
      tags: [
        "provider:railway",
        "provider:railway:projectenvironment",
        "provider:railway:variable",
        "live",
      ],
      timeout: 240_000,
    },
  );
});

describe("SandboxCheckpoint", () => {
  const { Base, Snapshot } = checkpointPrograms(sharedPartition);

  // Nuke deletes what SandboxCheckpoint.list returns, so a hand-made checkpoint with no Alchemy
  // claim must stay out of it even when its key has Alchemy's generated shape.
  inPartition(
    "list leaves out an unclaimed look-alike checkpoint",
    (stack) => {
      let handMade: { environmentId: string; id: string } | undefined;
      return Effect.gen(function* () {
        yield* stack.destroy();
        const created = yield* stack.deploy(Snapshot());
        const { environmentId } = created.box;
        const lookAlike = yield* createSandboxCheckpoint({
          environmentId,
          sandboxId: created.box.sandboxId,
          name: `${testName("hand")}-ckp-abcdefghijklmnop`,
        });
        handMade = { environmentId, id: lookAlike.id };

        const provider = yield* Provider.findProvider(Railway.SandboxCheckpoint);
        const listed = (yield* provider.list()).map((item) => item.sandboxCheckpointId);
        const address = `sandboxCheckpoint.${created.checkpoint.sandboxCheckpointId}`;
        expect({
          claim: (yield* claimedIn(environmentId)).includes(address),
          stackCheckpoint: listed.includes(created.checkpoint.sandboxCheckpointId),
          handMade: listed.includes(lookAlike.id),
        }).toEqual({ claim: true, stackCheckpoint: true, handMade: false });

        yield* deleteSandboxCheckpoint({ environmentId, id: lookAlike.id });
        handMade = undefined;
        yield* stack.deploy(Base);
        expect(yield* listLiveCheckpoints(environmentId)).toEqual([]);
        expect((yield* claimedIn(environmentId)).includes(address)).toBe(false);
        yield* stack.destroy();
      }).pipe(
        Effect.ensuring(
          Effect.suspend(() =>
            handMade === undefined ? Effect.void : deleteSandboxCheckpoint(handMade),
          ).pipe(Effect.ignore),
        ),
        Effect.ensuring(stack.destroy().pipe(Effect.ignore)),
      );
    },
    {
      tags: [
        "provider:railway",
        "provider:railway:projectenvironment",
        "provider:railway:sandbox",
        "provider:railway:sandboxcheckpoint",
        "live",
      ],
      timeout: 120_000,
    },
  );
});

describe("PrivateNetwork", () => {
  inPartition(
    "a private network claims the environment's network while declared and releases it once removed",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();
        const { environment } = yield* stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const network = yield* Railway.PrivateNetwork("Mesh", { environment });
            return { project, environment, network };
          }),
        );
        expect(yield* claimedIn(environment.environmentId)).toContain("privateNetwork.railway");

        // The environment stays, so only the network's claim goes.
        yield* stack.deploy(sharedPartition);
        expect(yield* claimedIn(environment.environmentId)).not.toContain("privateNetwork.railway");
        yield* stack.destroy();
      }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:privatenetwork",
        "provider:railway:project",
        "provider:railway:projectenvironment",
        "live",
      ],
      timeout: 120_000,
    },
  );
});

describe("Function", () => {
  // A claim with no resource makes every other stage that declares the name fail as foreign-owned.
  inPartition(
    "a create that fails before it reaches Railway leaves no IaC claim",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();
        const name = testName("iac-toolarge");
        const { environment } = yield* sharedPartition;
        const failed = yield* stack
          .deploy(
            Effect.gen(function* () {
              const { project, environment } = yield* sharedPartition;
              const job = yield* Railway.Function("TooLarge", {
                project,
                environment,
                name,
                source: `// ${"x".repeat(Railway.FUNCTION_MAX_BYTES)}\nconsole.log("tick");`,
                cronSchedule: "0 * * * *",
              });
              return { job };
            }),
          )
          .pipe(Effect.flip);
        expect(failed).toBeInstanceOf(Railway.FunctionTooLarge);
        const { iacPartials } = yield* readIacPartials(environment.environmentId);
        const claimed = Object.keys(iacPartials ?? {});
        expect(claimed.filter((address) => address.endsWith(`.${name}`))).toEqual([]);
        yield* stack.destroy();
      }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore))),
    {
      tags: [
        "provider:railway",
        "provider:railway:function",
        "provider:railway:projectenvironment",
        "live",
      ],
      timeout: 120_000,
    },
  );
});

describe("Service", () => {
  // A claim with no resource makes every other stage that declares the name fail as foreign-owned.
  inPartition(
    "a create that fails before it reaches Railway leaves no IaC claim",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();
        const name = testName("iac-badsource");
        const { environment } = yield* sharedPartition;
        const failed = yield* stack
          .deploy(
            Effect.gen(function* () {
              const { project, environment } = yield* sharedPartition;
              const api = yield* Railway.Service("BadSource", {
                project,
                environment,
                name,
                image: "hashicorp/http-echo",
                repo: "railwayapp-templates/django",
              });
              return { api };
            }),
          )
          .pipe(Effect.flip);
        expect(failed).toBeInstanceOf(Railway.ServiceSourceInvalid);
        const { iacPartials } = yield* readIacPartials(environment.environmentId);
        const claimed = Object.keys(iacPartials ?? {});
        expect(claimed.filter((address) => address.endsWith(`.${name}`))).toEqual([]);
        yield* stack.destroy();
      }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore))),
    {
      tags: [
        "provider:railway",
        "provider:railway:projectenvironment",
        "provider:railway:service",
        "live",
      ],
      timeout: 120_000,
    },
  );
});

// Needs `RAILWAY_TEST_MEMBER_TOKEN`, an account token of a MEMBER (not ADMIN) of a project kept for
// this test, and `RAILWAY_TEST_MEMBER_ENVIRONMENT`, that project's `<projectId>/<environmentId>`.
const memberToken = process.env.RAILWAY_TEST_MEMBER_TOKEN;
const [memberProjectId = "", memberEnvironmentId = ""] = (
  process.env.RAILWAY_TEST_MEMBER_ENVIRONMENT ?? ""
).split("/");
const memberRailway = railwayWith(memberToken ?? "", "account");
const member = Test.make({
  limit: railwayApi,
  providers: providersWith(memberRailway),
});

// Railway lets only a project Admin delete a service, so the admin token finishes the member's destroy.
const MEMBER_CASE = "a service a member's destroy can't delete keeps its claim";
member.test.provider.skipIf(!memberToken || memberEnvironmentId.length === 0)(
  MEMBER_CASE,
  (stack) => {
    const admin = TestCore.scratchStack(
      { providers: Railway.providers(), stage: stack.stage },
      MEMBER_CASE,
      "test/Railway/Ownership/Claims.test.ts",
    );
    return Effect.gen(function* () {
      expect(admin.name).toEqual(stack.name);
      yield* admin.destroy();
      const project = { projectId: memberProjectId, environmentId: memberEnvironmentId };

      const { api } = yield* stack.deploy(
        Effect.gen(function* () {
          const api = yield* Railway.Service("Api", {
            project,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
          });
          return { api };
        }),
      );
      const claimed = yield* readIacPartials(memberEnvironmentId).pipe(
        Effect.provide(memberRailway),
      );
      const refused = yield* stack.destroy().pipe(Effect.flip);
      const kept = yield* readService(api.serviceId).pipe(Effect.provide(memberRailway));
      const left = yield* readIacPartials(memberEnvironmentId).pipe(Effect.provide(memberRailway));

      expect(Object.keys(claimed.iacPartials ?? {})).toContain(`service.${api.name}`);
      assert(refused instanceof DestroyError);
      expect(kept.deletedAt ?? null).toBeNull();
      expect(Object.keys(left.iacPartials ?? {})).toContain(`service.${api.name}`);

      yield* admin.destroy();
      const gone = yield* waitUntilServiceGone(api.serviceId).pipe(Effect.provide(memberRailway));
      expect(gone).toEqual("gone");
    }).pipe(Effect.ensuring(admin.destroy().pipe(Effect.ignore)));
  },
  {
    tags: ["provider:railway", "provider:railway:service", "live"],
    timeout: 120_000,
  },
);

describe("CloudAgent", () => {
  const entitled = !!process.env.RAILWAY_TEST_CLOUD_AGENT;

  const createAgent = Query.fn((environmentId: string, name: string) => ({
    id: RailwayApi.cloudAgentCreate({ input: { environmentId, name } }).id,
  }));

  // Nuke deletes what CloudAgent.list returns, so a hand-made agent with no Alchemy claim must
  // stay out of it even when its name has Alchemy's generated shape.
  inPartition.skipIf(!entitled)(
    "list leaves out an unclaimed look-alike cloud agent",
    (stack) => {
      let handMade: { environmentId: string; id: string } | undefined;
      return Effect.gen(function* () {
        yield* stack.destroy();
        const created = yield* stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const agent = yield* Railway.CloudAgent("Listed", { environment });
            return { project, environment, agent };
          }),
        );
        const environmentId = created.environment.environmentId;
        const { id } = yield* createAgent(
          environmentId,
          `${testName("hand")}-agt-abcdefghijklmnop`,
        );
        handMade = { environmentId, id };

        const provider = yield* Provider.findProvider(Railway.CloudAgent);
        const listed = (yield* provider.list()).map((row) => row.cloudAgentId);
        expect({
          claim: (yield* claimedIn(environmentId)).includes(
            `cloudAgent.${created.agent.cloudAgentId}`,
          ),
          stackAgent: listed.includes(created.agent.cloudAgentId),
          handMade: listed.includes(id),
        }).toEqual({ claim: true, stackAgent: true, handMade: false });

        yield* deleteAgent(id);
        expect(yield* waitUntilAgentGone(environmentId, id)).toEqual("gone");
        handMade = undefined;
        // Destroy deletes the environment too, so the claim is checked before it goes.
        yield* stack.deploy(sharedPartition);
        expect(yield* waitUntilAgentGone(environmentId, created.agent.cloudAgentId)).toEqual(
          "gone",
        );
        expect(
          (yield* claimedIn(environmentId)).includes(`cloudAgent.${created.agent.cloudAgentId}`),
        ).toBe(false);
        yield* stack.destroy();
      }).pipe(
        Effect.ensuring(
          Effect.suspend(() =>
            handMade === undefined ? Effect.void : deleteAgent(handMade.id),
          ).pipe(Effect.ignore),
        ),
        Effect.ensuring(stack.destroy().pipe(Effect.ignore)),
        logLevel,
      );
    },
    {
      tags: [
        "provider:railway",
        "provider:railway:cloudagent",
        "provider:railway:projectenvironment",
        "live",
      ],
      timeout: 120_000,
    },
  );
});

describe("Redis", () => {
  // Railway lists a database's volume as its own address, so Redis claims both its service and volume addresses.
  inPartition(
    "Redis claims its service and volume addresses while deployed and releases them once destroyed",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();
        const { cache, environment } = yield* stack.deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            const cache = yield* Railway.Redis("Claimed", { project, environment });
            return { cache, environment };
          }),
        );
        const { environmentId } = environment;
        const volume = yield* readVolumeInstance(cache.volumeInstanceId);
        const addresses = [
          `service.${cache.name}`,
          `database.${cache.name}`,
          `serviceId.${cache.serviceId}`,
          `volume.${volume.volume.name}`,
          `volumeId.${cache.volumeId}`,
        ];
        const partials = (yield* readIacPartials(environmentId)).iacPartials ?? {};
        const ours = partials[`service.${cache.name}`];
        assert(ours !== undefined);
        expect(ours).toMatch(/^alchemy-[a-zA-Z0-9._-]+-[0-9a-f]{8}$/);
        expect(
          Object.fromEntries(addresses.map((address) => [address, partials[address]])),
        ).toEqual(Object.fromEntries(addresses.map((address) => [address, ours])));

        yield* stack.destroy();
        expect(yield* waitUntilServiceGone(cache.serviceId)).toEqual("gone");
        const remaining = yield* claimedIn(environmentId);
        expect(addresses.filter((address) => remaining.includes(address))).toEqual([]);
      }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:projectenvironment",
        "provider:railway:redis",
        "live",
      ],
      timeout: 240_000,
    },
  );
});

describe("Postgres PITR", () => {
  // Postgres PITR creates an archive bucket alongside the database service and volume, so its stage
  // claims all three and force-destroy / nuke deletes the bucket and releases every claim cleanly.
  test.provider(
    "Postgres with pointInTimeRecovery claims its archive bucket for nuke and force-deletes it without ResourceNotClaimed",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();
        const { db, project } = yield* stack.deploy(
          Effect.gen(function* () {
            const project = yield* Railway.Project("ClaimedPitrHost");
            const db = yield* Railway.Postgres("ClaimedPitr", {
              project,
              pointInTimeRecovery: true,
            });
            return { db, project };
          }),
        );
        const { environmentId } = project;
        assert(
          db.pointInTimeRecoveryBucketId !== undefined && db.pointInTimeRecoveryBucketId.length > 0,
        );

        const context = yield* nukeContext;
        const listed = yield* Nuke.list({
          context,
          mode: "live",
          include: ["Railway.Bucket", "Railway.Postgres"],
        });
        const pitrTarget = listed.resources.find(
          (target) =>
            target.providerId === "Railway.Bucket" &&
            target.attributes.bucketId === db.pointInTimeRecoveryBucketId &&
            target.attributes.environmentId === environmentId,
        );
        const postgresTarget = listed.resources.find(
          (target) =>
            target.providerId === "Railway.Postgres" &&
            target.attributes.serviceId === db.serviceId &&
            target.attributes.environmentId === environmentId,
        );
        assert(pitrTarget !== undefined);
        assert(postgresTarget !== undefined);
        const pitrBucketName = String(pitrTarget.attributes.name ?? "");
        expect(pitrBucketName.length).toBeGreaterThan(0);

        const volume = yield* readVolumeInstance(db.volumeInstanceId);
        const addresses = [
          `service.${db.name}`,
          `database.${db.name}`,
          `serviceId.${db.serviceId}`,
          `volume.${volume.volume.name}`,
          `volumeId.${db.volumeId}`,
          `bucket.${pitrBucketName}`,
          `bucketId.${db.pointInTimeRecoveryBucketId}`,
        ];
        const partials = (yield* readIacPartials(environmentId)).iacPartials ?? {};
        const ours = partials[`service.${db.name}`];
        assert(ours !== undefined);
        expect(ours).toMatch(/^alchemy-[a-zA-Z0-9._-]+-[0-9a-f]{8}$/);
        expect(
          Object.fromEntries(addresses.map((address) => [address, partials[address]])),
        ).toEqual(Object.fromEntries(addresses.map((address) => [address, ours])));

        const destroyed = yield* Nuke.destroy({
          targets: [postgresTarget, pitrTarget],
          context,
          strategy: { type: "coordinated" },
        });
        expect(destroyed.failed.map(({ failure }) => failure.message)).toEqual([]);
        expect(destroyed.deleted).toHaveLength(2);

        expect(yield* waitUntilServiceGone(db.serviceId)).toEqual("gone");
        const bucketProvider = yield* Provider.findProvider(Railway.Bucket);
        const remainingBuckets = (yield* bucketProvider.list()).map((row) => row.bucketId);
        expect(remainingBuckets).not.toContain(db.pointInTimeRecoveryBucketId);
        const remainingClaims = yield* claimedIn(environmentId);
        expect(addresses.filter((address) => remainingClaims.includes(address))).toEqual([]);

        yield* stack.destroy();
      }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:bucket",
        "provider:railway:postgres",
        "provider:railway:project",
        "live",
      ],
      timeout: 360_000,
    },
  );
});

describe("Project", () => {
  const createService = Query.fn((projectId: string, name: string) => ({
    id: RailwayApi.serviceCreate({ input: { projectId, name } }).id,
  }));

  // Names a person might choose that have the shape Alchemy generates (three hyphens and a
  // 16-letter base32 tail), so the name alone cannot tell them from Alchemy's.
  const HAND_MADE_PROJECT = `hand-${stageSuffix()}-api-abcdefghijklmnop`;
  const HAND_MADE_SERVICE = "hand-made-db-abcdefghijklmnop";

  test.provider(
    "list leaves out a project and services named by hand like Alchemy's",
    (stack) =>
      Effect.gen(function* () {
        expect(
          [HAND_MADE_PROJECT, HAND_MADE_SERVICE].map((name) => matchesAlchemyPhysicalName(name)),
        ).toEqual([true, true]);
        yield* stack.destroy();

        const owned = yield* stack.deploy(
          Effect.gen(function* () {
            const project = yield* Railway.Project("Owned");
            const service = yield* Railway.Service("Api", {
              project,
              image: "hashicorp/http-echo",
              publicDomain: false,
            });
            return { project, service };
          }),
        );
        const projectProvider = yield* Provider.findProvider(Railway.Project);
        const serviceProvider = yield* Provider.findProvider(Railway.Service);
        const listedAlone = (yield* projectProvider.list()).map((project) => project.projectId);
        expect(listedAlone).toContain(owned.project.projectId);

        yield* Effect.gen(function* () {
          const handMade = yield* createProject({
            name: HAND_MADE_PROJECT,
            workspaceId: owned.project.workspaceId,
          });
          yield* Effect.gen(function* () {
            const inHandMade = yield* createService(handMade.id, HAND_MADE_SERVICE);
            const inOwned = yield* createService(owned.project.projectId, HAND_MADE_SERVICE);

            const [projects, services] = yield* Effect.all(
              [projectProvider.list(), serviceProvider.list()],
              { concurrency: 2 },
            );
            const projectIds = projects.map((project) => project.projectId);
            const serviceIds = services.map((service) => service.serviceId);
            expect({
              ownedProject: projectIds.includes(owned.project.projectId),
              ownedService: serviceIds.includes(owned.service.serviceId),
              handMadeProject: projectIds.includes(handMade.id),
              handMadeServiceInHandMadeProject: serviceIds.includes(inHandMade.id),
              handMadeServiceInOwnedProject: serviceIds.includes(inOwned.id),
            }).toEqual({
              // Nuke deletes a listed project whole, and this one now holds a person's service.
              ownedProject: false,
              ownedService: true,
              handMadeProject: false,
              handMadeServiceInHandMadeProject: false,
              handMadeServiceInOwnedProject: false,
            });
          }).pipe(Effect.ensuring(deleteProject(handMade.id).pipe(Effect.orDie)));
          const handMadeGone = yield* waitUntilProjectGone(handMade.id);
          expect(handMadeGone).toEqual("gone");
        });
        yield* stack.destroy();

        const ownedGone = yield* waitUntilProjectGone(owned.project.projectId);
        expect(ownedGone).toEqual("gone");
      }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
    {
      tags: ["provider:railway", "provider:railway:project", "provider:railway:service", "live"],
      timeout: 210_000,
    },
  );
});

describe("Rpc", () => {
  const owners = (environmentId: string) =>
    readIacPartials(environmentId).pipe(Effect.map((environment) => environment.iacPartials ?? {}));

  // The Service and the Function bind each other, so each is claimed through its precreate stub.
  test.provider.skipIf(!!process.env.FAST)(
    "a tagged Service and Function that bind each other are each claimed by the stage",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();
        const created = yield* stack.deploy(
          Effect.gen(function* () {
            const query = yield* RpcQuery;
            const api = yield* Api;
            return { query, api };
          }).pipe(Effect.provide(ApiLive)),
        );

        const ours = expect.stringMatching(/^alchemy-[a-zA-Z0-9._-]+$/);
        const claims = yield* owners(created.query.environmentId);
        expect({
          query: claims[`service.${created.query.name}`],
          api: claims[`service.${created.api.name}`],
        }).toEqual({ query: ours, api: ours });

        yield* stack.destroy();
        const queryGone = yield* waitUntilServiceGone(created.query.serviceId);
        const apiGone = yield* waitUntilServiceGone(created.api.serviceId);
        expect({ queryGone, apiGone }).toEqual({ queryGone: "gone", apiGone: "gone" });
      }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
    {
      tags: [
        "provider:railway",
        "provider:railway:bind",
        "provider:railway:function",
        "provider:railway:service",
        "live",
      ],
      timeout: 240_000,
    },
  );
});

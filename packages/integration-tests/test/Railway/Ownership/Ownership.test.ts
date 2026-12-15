import * as Railway from "@alchemy.run/railway";
import { projectServices } from "@alchemy.run/railway/GraphQL";
import { matchesAlchemyPhysicalName } from "@alchemy.run/railway/Metadata";
import { assert, expect } from "@alchemy.run/test";
import * as TestCore from "@alchemy.run/test/Core";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import { adopt, OwnedBySomeoneElse } from "alchemy/AdoptPolicy";
import { DestroyError } from "alchemy/Apply";
import * as Nuke from "alchemy/Nuke";
import * as Provider from "alchemy/Provider";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import { stageSuffix, testName } from "../../names.ts";
import { nukeContext } from "../nukeQueries.ts";
import { makeRailwayTest } from "../railwayTest.ts";
import { deleteService } from "../serviceQueries.ts";
import { suitePartition, suiteProject } from "../suiteProject.ts";

const { test } = makeRailwayTest({ providers: Railway.providers() });

// Each gated case deploys several times against live Railway, often with a native config change in between.
const fast = !!process.env.FAST;

const readOwnership = Query.fn((id: string) => {
  const environment = RailwayApi.environment({ id });
  return { configEtag: environment.configEtag, iacPartials: environment.iacPartials };
});

const owners = (environmentId: string) =>
  readOwnership(environmentId).pipe(Effect.map((env) => env.iacPartials ?? {}));

const ALCHEMY_PARTIAL = /^alchemy-[a-zA-Z0-9._-]+-[0-9a-f]{8}$/;

const readInstanceDeletedAt = Query.fn((environmentId: string, serviceId: string) => ({
  deletedAt: RailwayApi.serviceInstance({ environmentId, serviceId }).deletedAt,
}));

const findService = (projectId: string, environmentId: string, name: string) =>
  projectServices(projectId, (service) => ({
    id: service.id,
    name: service.name,
    deletedAt: service.deletedAt,
  })).pipe(
    Effect.map((services) =>
      services.find((service) => service.name === name && service.deletedAt == null),
    ),
    Effect.flatMap((service) =>
      service === undefined
        ? Effect.undefined
        : readInstanceDeletedAt(environmentId, service.id).pipe(
            Effect.map((instance) => ({ id: service.id, instance: instance.deletedAt == null })),
            Effect.catchTag("RailwayNotFound", () =>
              Effect.succeed({ id: service.id, instance: false }),
            ),
          ),
    ),
  );

const addInstanceOutOfBand = Query.fn((environmentId: string, serviceId: string, image: string) =>
  RailwayApi.environmentPatchCommit({
    environmentId,
    commitMessage: "Alchemy test: unclaimed instance of a claimed service",
    skipDeploys: true,
    patch: { services: { [serviceId]: { source: { image } } } },
  }),
);

// `alchemy nuke` deletes what list() returns, and a claim covers only one environment.
// A name claim outlives a release that failed, and the next object of that name inherits it, so
// list() hands nuke only an object whose own id a stage claims. list() walks only projects with a
// generated name, so the case deploys its own.
test.provider.skipIf(fast)(
  "list() returns a claimed service only where and while it is claimed, and nuke deletes what another stage claims",
  (stack) => {
    let handmade: { serviceId: string; environmentId: string } | undefined;
    return Effect.gen(function* () {
      yield* stack.destroy();
      const name = testName("iac-bound");
      const program = (revision: string) =>
        Effect.gen(function* () {
          const project = yield* Railway.Project("Listed");
          const other = yield* Railway.Environment("Unclaimed", { project });
          const claimed = yield* Railway.Service("Claimed", {
            project,
            image: "nginx:alpine",
            publicDomain: false,
          });
          const nuked = yield* Railway.Bucket("Nuked", { project });
          const api = yield* Railway.Service("Api", {
            project,
            name,
            image: "nginx:alpine",
            publicDomain: false,
            env: { REVISION: revision },
          });
          const bucket = yield* Railway.Bucket("Store", { project, name });
          const group = yield* Railway.Group("Grouped", {
            project,
            name,
            resources: [],
            color: revision === "first" ? "#4f46e5" : "#16a34a",
          });
          return { other, claimed, nuked, api, bucket, group };
        });
      const { other, claimed, nuked, api, bucket, group } = yield* stack.deploy(program("first"));
      expect((yield* owners(claimed.environmentId))[`service.${claimed.name}`]).toMatch(
        ALCHEMY_PARTIAL,
      );

      yield* addInstanceOutOfBand(other.environmentId, claimed.serviceId, "nginx:alpine");
      handmade = { serviceId: claimed.serviceId, environmentId: other.environmentId };
      const instance = yield* readInstanceDeletedAt(other.environmentId, claimed.serviceId).pipe(
        Effect.retry({ schedule: Schedule.spaced("2 seconds"), times: 10 }),
      );
      expect(instance.deletedAt).toBeNull();
      expect((yield* owners(other.environmentId))[`service.${claimed.name}`]).toBeUndefined();

      const services = yield* Provider.findProvider(Railway.Service);
      const placed = (yield* services.list()).filter((row) => row.serviceId === claimed.serviceId);
      expect(placed.map((row) => row.environmentId)).toEqual([claimed.environmentId]);

      yield* deleteService(claimed.serviceId, other.environmentId);
      handmade = undefined;

      const { environmentId } = api;
      const ids = {
        service: `serviceId.${api.serviceId}`,
        bucket: `bucketId.${bucket.bucketId}`,
        group: `groupId.${group.groupId}`,
      };
      const claims = yield* owners(environmentId);
      const partial = claims[`service.${name}`];
      assert(partial !== undefined);
      expect(partial).toMatch(ALCHEMY_PARTIAL);
      expect(claims).toMatchObject({
        [`bucket.${name}`]: partial,
        [`group.${name}`]: partial,
        [ids.service]: partial,
        [ids.bucket]: partial,
        [ids.group]: partial,
      });

      const buckets = yield* Provider.findProvider(Railway.Bucket);
      const groups = yield* Provider.findProvider(Railway.Group);
      const listed = Effect.all(
        {
          service: services
            .list()
            .pipe(Effect.map((rows) => rows.some((row) => row.serviceId === api.serviceId))),
          bucket: buckets
            .list()
            .pipe(Effect.map((rows) => rows.some((row) => row.bucketId === bucket.bucketId))),
          group: groups
            .list()
            .pipe(Effect.map((rows) => rows.some((row) => row.groupId === group.groupId))),
        },
        { concurrency: "unbounded" },
      );
      expect(yield* listed).toEqual({ service: true, bucket: true, group: true });

      yield* releaseFrom(environmentId, partial, Object.values(ids));
      const stale = yield* owners(environmentId);
      const nameClaims = [`service.${name}`, `bucket.${name}`, `group.${name}`];
      expect({
        names: nameClaims.map((address) => stale[address]),
        ids: Object.values(ids).map((address) => stale[address]),
      }).toEqual({ names: [partial, partial, partial], ids: [undefined, undefined, undefined] });
      expect(yield* listed).toEqual({ service: false, bucket: false, group: false });

      // An update claims the id again, as it does for an object deployed before id claims.
      yield* stack.deploy(program("second"));
      expect(yield* owners(environmentId)).toMatchObject({
        [ids.service]: partial,
        [ids.group]: partial,
      });
      expect(yield* listed).toMatchObject({ service: true, group: true });

      const nukeClaims = yield* owners(claimed.environmentId);
      expect(nukeClaims[`service.${claimed.name}`]).toMatch(ALCHEMY_PARTIAL);
      expect(nukeClaims[`bucket.${nuked.name}`]).toMatch(ALCHEMY_PARTIAL);

      const context = yield* nukeContext;
      const ours = (target: Nuke.Target) =>
        target.attributes.serviceId === claimed.serviceId ||
        target.attributes.bucketId === nuked.bucketId;
      const scan = Nuke.list({
        context,
        mode: "live",
        include: ["Railway.Service", "Railway.Bucket"],
      });
      const found = yield* scan;
      expect(found.failures).toEqual([]);
      const targets = found.resources.filter(ours);
      expect(targets.map((target) => target.providerId).sort()).toEqual([
        "Railway.Bucket",
        "Railway.Service",
      ]);

      const result = yield* Nuke.destroy({
        targets,
        context,
        strategy: { type: "independent", retries: 0 },
      });
      expect(result.failed.map(({ failure }) => failure.message)).toEqual([]);
      expect(result.deleted).toHaveLength(2);
      expect(
        yield* findService(claimed.projectId, claimed.environmentId, claimed.name),
      ).toBeUndefined();
      expect((yield* scan).resources.filter(ours)).toEqual([]);

      yield* stack.destroy();
    }).pipe(
      Effect.ensuring(
        Effect.suspend(() =>
          handmade === undefined
            ? Effect.void
            : deleteService(handmade.serviceId, handmade.environmentId),
        ).pipe(Effect.ignore),
      ),
      Effect.ensuring(stack.destroy().pipe(Effect.ignore)),
    );
  },
  {
    tags: [
      "provider:railway",
      "provider:railway:bucket",
      "provider:railway:group",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 360_000,
  },
);

test.provider(
  "two stacks creating a service with one name at once leave one service and one claim",
  (stack) => {
    const rival = TestCore.scratchStack(
      { providers: Railway.providers(), stage: stack.stage },
      "RailwayServiceNameRace",
      "test/Railway/Ownership/Ownership.test.ts",
    );
    const NAME = testName("iac-race");
    const spec = {
      name: NAME,
      image: "hashicorp/http-echo",
      port: 5678,
      publicDomain: false,
    };
    return Effect.gen(function* () {
      yield* stack.destroy();
      yield* rival.destroy();
      const { project, environment } = yield* stack.deploy(suitePartition);

      const results = yield* Effect.all(
        [
          stack
            .deploy(
              Effect.gen(function* () {
                const { project, environment } = yield* suitePartition;
                return yield* Railway.Service("Racer", { project, environment, ...spec });
              }),
            )
            .pipe(Effect.result),
          rival
            .deploy(
              Effect.gen(function* () {
                return yield* Railway.Service("Racer", { project: suiteProject, ...spec });
              }),
            )
            .pipe(Effect.result),
        ],
        { concurrency: 2 },
      );
      const [ours, theirs] = results;
      expect({
        succeeded: results.filter(Result.isSuccess).length,
        refused: results.filter(
          (result) => Result.isFailure(result) && result.failure instanceof OwnedBySomeoneElse,
        ).length,
      }).toEqual({ succeeded: 1, refused: 1 });
      const winner = Result.isSuccess(ours)
        ? ours.success
        : Result.isSuccess(theirs)
          ? theirs.success
          : undefined;
      assert(winner !== undefined);
      const loserEnvironmentId = Result.isSuccess(ours)
        ? project.environmentId
        : environment.environmentId;
      const services = yield* projectServices(project.projectId, (row) => ({
        id: row.id,
        name: row.name,
        deletedAt: row.deletedAt,
      }));
      expect(
        services.filter((row) => row.name === NAME && row.deletedAt == null).map((row) => row.id),
      ).toEqual([winner.serviceId]);
      expect({
        winner: (yield* owners(winner.environmentId))[`service.${NAME}`],
        loser: (yield* owners(loserEnvironmentId))[`service.${NAME}`],
      }).toEqual({ winner: expect.stringMatching(ALCHEMY_PARTIAL), loser: undefined });

      yield* rival.destroy();
      yield* stack.destroy();
      expect(yield* findService(project.projectId, winner.environmentId, NAME)).toBeUndefined();
    }).pipe(
      Effect.ensuring(rival.destroy().pipe(Effect.ignore)),
      Effect.ensuring(stack.destroy().pipe(Effect.ignore)),
    );
  },
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 240_000,
  },
);

const NAMED_PARTIAL = "web";

const deleteRefusals = (error: DestroyError) =>
  error.failures.flatMap((failure) => {
    const found = Cause.findError(failure.cause);
    return Result.isSuccess(found) ? [found.success] : [];
  });

const readEnvironmentDeletedAt = Query.fn((id: string) => ({
  deletedAt: RailwayApi.environment({ id }).deletedAt,
}));

const environmentGone = (id: string) =>
  readEnvironmentDeletedAt(id).pipe(
    Effect.map((environment) => environment.deletedAt != null),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed(true)),
  );

// The same zero-change ChangeSet Alchemy and `railway config apply` send to record ownership.
const applyClaim = Query.fn(
  (environmentId: string, partial: string, declared: string[], baseConfigEtag: string) => ({
    status: RailwayApi.environmentApplyChangeSet({
      environmentId,
      baseConfigEtag,
      commitMessage: `Alchemy test: claim ${declared.join(", ")} for named partial ${partial}`,
      waitForCompletion: true,
      input: { version: 1, changes: [], diagnostics: [], partial, declared },
    }).status,
  }),
);

const applyRelease = Query.fn(
  (environmentId: string, partial: string, resources: string[], baseConfigEtag: string) => ({
    affectedResources: RailwayApi.environmentIacPartialRelease({
      environmentId,
      partial,
      resources,
      baseConfigEtag,
    }).affectedResources,
  }),
);

const claimFor = (environmentId: string, partial: string, addresses: string[]) =>
  readOwnership(environmentId).pipe(
    Effect.flatMap(({ configEtag }) => applyClaim(environmentId, partial, addresses, configEtag)),
  );

const releaseFrom = (environmentId: string, partial: string, addresses: string[]) =>
  readOwnership(environmentId).pipe(
    Effect.flatMap(({ configEtag }) => applyRelease(environmentId, partial, addresses, configEtag)),
  );

const upsertSharedVariable = Query.fn(
  (input: { projectId: string; environmentId: string; name: string; value: string }) =>
    RailwayApi.variableUpsert({
      input: { ...input, value: Redacted.make(input.value), skipDeploys: true },
    }),
);

const deleteSharedVariable = Query.fn(
  (input: { projectId: string; environmentId: string; name: string }) =>
    RailwayApi.variableDelete({ input }),
);

const CLAIMED_VARIABLE = "IAC_CLAIMED_VARIABLE";

const createSandbox = Query.fn((environmentId: string) => ({
  id: RailwayApi.sandboxCreate({ input: { environmentId, idleTimeoutMinutes: 5 } }).id,
}));

const destroySandbox = Query.fn((environmentId: string, id: string) =>
  RailwayApi.sandboxDestroy({ environmentId, id }).pipe(
    Query.map((sandbox) => ({ status: sandbox.status })),
  ),
);

// Environment.list hands nuke an environment only when all it holds is Alchemy's. A shared
// variable is Alchemy's by its claim, whatever its name, and a sandbox has no name, so its claim
// is all that makes it Alchemy's. Railway keeps a claim after its object is gone, so only a claim
// on a live object holds the environment. A cloud agent claim always holds: another user's agents
// are not listed, so it cannot be proven gone. The claims are written through the API, as the CLI
// would.
test.provider.skipIf(fast)(
  "Environment.list judges shared variables and sandboxes by their claims, and only a named partial's live claims hold an environment",
  (stack) => {
    let handMadeVariable: { projectId: string; environmentId: string; name: string } | undefined;
    let handMadeSandbox: { environmentId: string; id: string } | undefined;
    let claimed: { environmentId: string; addresses: string[] } | undefined;
    return Effect.gen(function* () {
      yield* stack.destroy();
      const { environment, variable, box } = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const variable = yield* Railway.Variable("Named", {
            project,
            environment,
            name: CLAIMED_VARIABLE,
            value: "claimed",
          });
          const box = yield* Railway.Sandbox("Claimed", { environment, idleTimeoutMinutes: 5 });
          return { environment, variable, box };
        }),
      );
      const { projectId, environmentId } = environment;
      expect((yield* owners(environmentId))[`sharedVariable.${variable.name}`]).toMatch(
        ALCHEMY_PARTIAL,
      );
      const provider = yield* Provider.findProvider(Railway.Environment);
      const listed = provider
        .list()
        .pipe(Effect.map((rows) => rows.some((row) => row.environmentId === environmentId)));
      expect(yield* listed).toBe(true);

      const handName = `${testName("hand")}-var-abcdefghijklmnop`;
      yield* upsertSharedVariable({ projectId, environmentId, name: handName, value: "unclaimed" });
      handMadeVariable = { projectId, environmentId, name: handName };
      expect(yield* listed).toBe(false);

      yield* deleteSharedVariable(handMadeVariable);
      handMadeVariable = undefined;
      expect(yield* listed).toBe(true);

      expect((yield* owners(environmentId))[`sandbox.${box.sandboxId}`]).toMatch(ALCHEMY_PARTIAL);
      const { id } = yield* createSandbox(environmentId);
      handMadeSandbox = { environmentId, id };
      expect(yield* listed).toBe(false);

      yield* destroySandbox(environmentId, id);
      handMadeSandbox = undefined;

      const gone = testName("iac-gone");
      const agent = `cloudAgent.${gone}`;
      const stale = [
        `sharedVariable.${gone}`,
        agent,
        `sandboxCheckpoint.${gone}`,
        `sandbox.${gone}`,
        `privateNetwork.${gone}`,
        `serviceId.${gone}`,
        `volumeId.${gone}`,
        `bucketId.${gone}`,
        `groupId.${gone}`,
      ];
      const name = testName("iac-held-var");
      const live = `sharedVariable.${name}`;
      yield* upsertSharedVariable({ projectId, environmentId, name, value: "held" });
      handMadeVariable = { projectId, environmentId, name };
      claimed = { environmentId, addresses: [...stale, live] };
      expect(yield* claimFor(environmentId, NAMED_PARTIAL, [...stale, live])).toEqual({
        status: "applied",
      });
      expect(yield* owners(environmentId)).toMatchObject(
        Object.fromEntries([...stale, live].map((address) => [address, NAMED_PARTIAL])),
      );

      const blocked = yield* stack.destroy().pipe(Effect.flip);
      assert(blocked instanceof DestroyError);
      const [refusal, ...others] = deleteRefusals(blocked);
      expect(others).toEqual([]);
      assert(refusal instanceof Railway.EnvironmentInUse);
      expect(refusal.environmentId).toBe(environmentId);
      expect([...refusal.held].sort((a, b) => a.address.localeCompare(b.address))).toEqual(
        [agent, live].sort().map((address) => ({ address, ownerPartial: NAMED_PARTIAL })),
      );

      yield* releaseFrom(environmentId, NAMED_PARTIAL, [agent, live]);
      yield* stack.destroy();
      expect(yield* environmentGone(environmentId)).toBe(true);
      claimed = undefined;
      handMadeVariable = undefined;
    }).pipe(
      Effect.ensuring(
        Effect.suspend(() =>
          claimed === undefined
            ? Effect.void
            : releaseFrom(claimed.environmentId, NAMED_PARTIAL, claimed.addresses),
        ).pipe(Effect.ignore),
      ),
      Effect.ensuring(
        Effect.suspend(() =>
          handMadeVariable === undefined ? Effect.void : deleteSharedVariable(handMadeVariable),
        ).pipe(Effect.ignore),
      ),
      Effect.ensuring(
        Effect.suspend(() =>
          handMadeSandbox === undefined
            ? Effect.void
            : destroySandbox(handMadeSandbox.environmentId, handMadeSandbox.id).pipe(Effect.asVoid),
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
      "provider:railway:variable",
      "live",
    ],
    timeout: 300_000,
  },
);

test.provider(
  "ServiceDomain and Website.Cdn refuse to write onto a service owned by another partial without --adopt",
  (stack) => {
    const rival = TestCore.scratchStack(
      { providers: Railway.providers(), stage: stack.stage },
      "RailwayForeignServiceAttach",
      "test/Railway/Ownership/Ownership.test.ts",
    );
    return Effect.gen(function* () {
      yield* stack.destroy();
      yield* rival.destroy();
      const { project, environment, api } = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const api = yield* Railway.Service("ForeignTarget", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
          });
          return { project, environment, api };
        }),
      );

      const domainFailure = yield* rival
        .deploy(
          Railway.ServiceDomain("ForeignDomain", {
            service: {
              serviceId: api.serviceId,
              projectId: project.projectId,
              environmentId: environment.environmentId,
            },
            targetPort: 5678,
            subdomain: testName("foreign-domain"),
          }),
        )
        .pipe(Effect.flip);
      assert(domainFailure instanceof OwnedBySomeoneElse);
      expect(domainFailure.resourceType).toEqual("Railway.ServiceDomain");
      expect(domainFailure.physicalName).toEqual(api.name);

      const cdnFailure = yield* rival
        .deploy(
          Railway.Website.Cdn("ForeignCdn", {
            service: { serviceId: api.serviceId },
            environment: { environmentId: environment.environmentId },
            htmlCaching: "AUTO",
          }),
        )
        .pipe(Effect.flip);
      assert(cdnFailure instanceof OwnedBySomeoneElse);
      expect(cdnFailure.resourceType).toEqual("Railway.Website.Cdn");
      expect(cdnFailure.physicalName).toEqual(api.name);

      yield* rival.destroy();
      yield* stack.destroy();
    }).pipe(
      Effect.ensuring(rival.destroy().pipe(Effect.ignore)),
      Effect.ensuring(stack.destroy().pipe(Effect.ignore)),
    );
  },
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:servicedomain",
      "provider:railway:cdn",
      "live",
    ],
    timeout: 240_000,
  },
);

test.provider(
  "bound id claims block destroy, attached writes, and read adoption after a rename",
  (stack) => {
    const rival = TestCore.scratchStack(
      { providers: Railway.providers(), stage: stack.stage },
      "RailwayRenamedServiceOwner",
      "test/Railway/Ownership/Ownership.test.ts",
    );
    const intruder = TestCore.scratchStack(
      { providers: Railway.providers(), stage: stack.stage },
      "RailwayRenamedServiceIntruder",
      "test/Railway/Ownership/Ownership.test.ts",
    );
    const oldName = testName("iac-rename-old");
    const newName = `ren-${stageSuffix()}-s-abcdefghijklmnop`;
    const baseSpec = {
      image: "hashicorp/http-echo",
      port: 5678,
      publicDomain: false,
    } as const;
    return Effect.gen(function* () {
      expect(matchesAlchemyPhysicalName(newName)).toBe(true);
      yield* intruder.destroy();
      yield* rival.destroy();
      yield* stack.destroy();

      const { project, environment, api } = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const api = yield* Railway.Service("RenamedTarget", {
            project,
            environment,
            name: oldName,
            ...baseSpec,
          });
          return { project, environment, api };
        }),
      );
      const projectRef = { projectId: project.projectId, environmentId: project.environmentId };
      const environmentRef = { environmentId: environment.environmentId };
      const idKey = `serviceId.${api.serviceId}`;

      // Rival adopts the service and renames it in place, releasing the old name claims
      // while keeping `serviceId.<id>` under rival's partial.
      yield* rival.deploy(
        Railway.Service("RenamedTarget", {
          project: projectRef,
          environment: environmentRef,
          name: oldName,
          ...baseSpec,
        }).pipe(adopt(true)),
      );
      yield* rival.deploy(
        Railway.Service("RenamedTarget", {
          project: projectRef,
          environment: environmentRef,
          name: newName,
          ...baseSpec,
        }),
      );

      const afterRename = yield* owners(environment.environmentId);
      const rivalPartial = afterRename[idKey];
      assert(rivalPartial !== undefined);
      expect(rivalPartial).toMatch(ALCHEMY_PARTIAL);
      expect(afterRename[`service.${oldName}`]).toBeUndefined();
      expect(afterRename[`database.${oldName}`]).toBeUndefined();
      expect(afterRename[`service.${newName}`]).toBe(rivalPartial);

      // `beforeDelete`: stack still records `oldName`, which is unclaimed, but `serviceId.<id>`
      // belongs to rival; destroy must refuse with `Railway.OwnershipConflict` and leave the
      // live service intact.
      const destroyFailure = yield* stack.destroy().pipe(Effect.flip);
      assert(destroyFailure instanceof DestroyError);
      const [refusal, ...extraRefusals] = deleteRefusals(destroyFailure);
      expect(extraRefusals).toEqual([]);
      assert(refusal instanceof Railway.OwnershipConflict);
      expect(refusal.address).toBe(idKey);
      expect(refusal.ownerPartial).toBe(rivalPartial);
      expect(yield* findService(project.projectId, environment.environmentId, newName)).toEqual({
        id: api.serviceId,
        instance: true,
      });

      // Release rival's new name claims so only `serviceId.<id>` remains claimed (as after an
      // out-of-band rename in Railway).
      yield* releaseFrom(environment.environmentId, rivalPartial, [
        `service.${newName}`,
        `database.${newName}`,
      ]);
      const idOnly = yield* owners(environment.environmentId);
      expect(idOnly[`service.${newName}`]).toBeUndefined();
      expect(idOnly[`database.${newName}`]).toBeUndefined();
      expect(idOnly[idKey]).toBe(rivalPartial);

      // `beforeWriteToService`: an attached resource targeting `serviceId` must still
      // refuse with `OwnedBySomeoneElse` when only `serviceId.<id>` is foreign-owned.
      const attachFailure = yield* intruder
        .deploy(
          Railway.ServiceDomain("RenamedAttach", {
            service: {
              serviceId: api.serviceId,
              projectId: project.projectId,
              environmentId: environment.environmentId,
            },
            targetPort: 5678,
            subdomain: testName("id-only-domain"),
          }),
        )
        .pipe(Effect.flip);
      assert(attachFailure instanceof OwnedBySomeoneElse);
      expect(attachFailure.resourceType).toBe("Railway.ServiceDomain");
      expect(attachFailure.physicalName).toBe(newName);

      // `judgeFound`: even with an Alchemy-shaped name and no name claim, reading the service
      // by name must treat it as `Unowned` because `serviceId.<id>` is foreign-owned.
      const hijackFailure = yield* intruder
        .deploy(
          Railway.Service("HijackByName", {
            project: projectRef,
            environment: environmentRef,
            name: newName,
            ...baseSpec,
          }),
        )
        .pipe(Effect.flip);
      assert(hijackFailure instanceof OwnedBySomeoneElse);
      expect(hijackFailure.resourceType).toBe("Railway.Service");
      expect(hijackFailure.logicalId).toBe("HijackByName");

      yield* rival.destroy();
      yield* intruder.destroy();
      yield* stack.destroy();
      expect(
        yield* findService(project.projectId, environment.environmentId, newName),
      ).toBeUndefined();
    }).pipe(
      Effect.ensuring(intruder.destroy().pipe(Effect.ignore)),
      Effect.ensuring(rival.destroy().pipe(Effect.ignore)),
      Effect.ensuring(stack.destroy().pipe(Effect.ignore)),
    );
  },
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "provider:railway:servicedomain",
      "live",
    ],
    timeout: 240_000,
  },
);

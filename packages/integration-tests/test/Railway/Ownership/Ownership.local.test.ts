import * as Railway from "@alchemy.run/railway";
import { RailwayClientState } from "@alchemy.run/railway/internal/clientState";
import {
  buildAlchemyClaims,
  checkAlchemyClaimed,
  foreignOwner,
  pendingCreateAddress,
  pendingGroupAddress,
  selectReleasableAddresses,
} from "@alchemy.run/railway/internal/ownership";
import {
  afterDelete,
  beforeDelete,
  clusterAddresses,
  ignoreUnclaimedWhenGone,
  isStagedGroupOwned,
  keyedByIdAfterCreateAddresses,
  observedFqnAddress,
  recordObservedForeignPartial,
  releasedAddresses,
  releasePreviousNames,
  renamedPreviousAddresses,
  resolveAdoptFrom,
  selectDeletableClusterGroups,
  templateReleaseTargets,
} from "@alchemy.run/railway/internal/ownershipClaims";
import { classifyEnvironmentExtras } from "@alchemy.run/railway/internal/ownershipHoldings";
import {
  EnvironmentInUse,
  OwnershipConflict,
  ResourceNotClaimed,
  stagePartialName,
} from "@alchemy.run/railway/Ownership";
import { describe, expect, it } from "@alchemy.run/test";
import * as Test from "@alchemy.run/test/Alchemy";
import { AdoptPolicy } from "alchemy/AdoptPolicy";
import { AlchemyContext } from "alchemy/AlchemyContext";
import * as Provider from "alchemy/Provider";
import { Stack } from "alchemy/Stack";
import { InMemoryService, State } from "alchemy/State";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";

const unitTags = ["unit", "provider:railway", "local"];
const ALCHEMY_STAGE_A = stagePartialName("app", "dev");
const ALCHEMY_NUKE = stagePartialName("nuke", "__placeholder__");

describe("Railway ownership multi-environment group classification", { tags: unitTags }, () => {
  const emptyBuckets = new Map<string, string>();
  const groupNames = new Map<string, string>([
    ["grp-1", "Postgres HA"],
    ["grp-2", "Unclaimed Group"],
  ]);

  it("classifies a sibling environment with a replicated Alchemy-claimed group cleanly", () => {
    const claims = buildAlchemyClaims([
      {
        id: "env-a",
        name: "app-dev-env-abcdefghijklmnop",
        iacPartials: {
          "groupId.grp-1": ALCHEMY_STAGE_A,
          "group.Postgres HA": ALCHEMY_STAGE_A,
        },
      },
      {
        id: "env-b",
        name: "app-preview-env-qrstuvwxyzabcdef",
        iacPartials: {},
      },
    ]);

    expect(
      classifyEnvironmentExtras("env-b", emptyBuckets, groupNames, claims, {
        config: { groups: { "grp-1": { name: "Postgres HA" } } },
        variables: [],
        checkpoints: [],
      }),
    ).toBe(true);

    // Fallback to project-level groupNames when config.groups omits the row name.
    expect(
      classifyEnvironmentExtras("env-b", emptyBuckets, groupNames, claims, {
        config: { groups: { "grp-1": {} } },
        variables: [],
        checkpoints: [],
      }),
    ).toBe(true);

    // Empty environment extras classify cleanly as true.
    expect(
      classifyEnvironmentExtras("env-b", emptyBuckets, groupNames, claims, {
        config: {},
        variables: [],
        checkpoints: [],
      }),
    ).toBe(true);
  });

  it("marks an environment mixed when a replicated group is unclaimed, foreign-claimed, or name-only", () => {
    const unclaimed = buildAlchemyClaims([
      {
        id: "env-a",
        name: "app-dev-env-abcdefghijklmnop",
        iacPartials: { "groupId.grp-1": ALCHEMY_STAGE_A },
      },
      {
        id: "env-b",
        name: "app-preview-env-qrstuvwxyzabcdef",
        iacPartials: {},
      },
    ]);
    expect(
      classifyEnvironmentExtras("env-b", emptyBuckets, groupNames, unclaimed, {
        config: { groups: { "grp-2": { name: "Unclaimed Group" } } },
        variables: [],
        checkpoints: [],
      }),
    ).toBe(false);

    const foreignInTargetEnv = buildAlchemyClaims([
      {
        id: "env-a",
        name: "app-dev-env-abcdefghijklmnop",
        iacPartials: { "groupId.grp-1": ALCHEMY_STAGE_A },
      },
      {
        id: "env-b",
        name: "app-preview-env-qrstuvwxyzabcdef",
        iacPartials: { "group.Postgres HA": "team-a" },
      },
    ]);
    expect(
      classifyEnvironmentExtras("env-b", emptyBuckets, groupNames, foreignInTargetEnv, {
        config: { groups: { "grp-1": { name: "Postgres HA" } } },
        variables: [],
        checkpoints: [],
      }),
    ).toBe(false);

    const foreignWholeProject = buildAlchemyClaims([
      {
        id: "env-a",
        name: "app-dev-env-abcdefghijklmnop",
        iacPartials: { "groupId.grp-1": ALCHEMY_STAGE_A },
      },
      {
        id: "env-b",
        name: "app-preview-env-qrstuvwxyzabcdef",
        iacPartials: {},
      },
      {
        id: "env-c",
        name: "app-other-env-0123456789abcdef",
        iacPartials: { "groupId.grp-1": "*" },
      },
    ]);
    expect(
      classifyEnvironmentExtras("env-b", emptyBuckets, groupNames, foreignWholeProject, {
        config: { groups: { "grp-1": { name: "Postgres HA" } } },
        variables: [],
        checkpoints: [],
      }),
    ).toBe(false);

    const staleNameOnly = buildAlchemyClaims([
      {
        id: "env-a",
        name: "app-dev-env-abcdefghijklmnop",
        iacPartials: { "group.Postgres HA": ALCHEMY_STAGE_A },
      },
      {
        id: "env-b",
        name: "app-preview-env-qrstuvwxyzabcdef",
        iacPartials: {},
      },
    ]);
    expect(
      classifyEnvironmentExtras("env-b", emptyBuckets, groupNames, staleNameOnly, {
        config: { groups: { "grp-1": { name: "Postgres HA" } } },
        variables: [],
        checkpoints: [],
      }),
    ).toBe(false);
  });
});

describe("Railway ownership afterCreate stale id release", { tags: unitTags }, () => {
  it("releases the previous id address when a sandbox, cloudAgent, or checkpoint gets a new id", () => {
    expect(
      keyedByIdAfterCreateAddresses(
        { kind: "sandbox", environmentId: "env-1", name: "", id: "sb-old" },
        "sb-new",
      ),
    ).toEqual({
      claim: ["sandbox.sb-new"],
      release: ["sandbox.sb-old"],
    });

    expect(
      keyedByIdAfterCreateAddresses(
        { kind: "cloudAgent", environmentId: "env-1", name: "agent", id: "agent-old" },
        "agent-new",
      ),
    ).toEqual({
      claim: ["cloudAgent.agent-new"],
      release: ["cloudAgent.agent-old"],
    });

    expect(
      keyedByIdAfterCreateAddresses(
        { kind: "sandboxCheckpoint", environmentId: "env-1", name: "snap", id: "cp-old" },
        "cp-new",
      ),
    ).toEqual({
      claim: ["sandboxCheckpoint.cp-new"],
      release: ["sandboxCheckpoint.cp-old"],
    });
  });

  it("releases nothing on first create, unchanged id, empty objectId, or non-id-keyed kinds", () => {
    expect(
      keyedByIdAfterCreateAddresses({ kind: "sandbox", environmentId: "env-1", name: "" }, "sb-1"),
    ).toEqual({
      claim: ["sandbox.sb-1"],
      release: [],
    });

    expect(
      keyedByIdAfterCreateAddresses(
        { kind: "cloudAgent", environmentId: "env-1", name: "agent", id: "agent-1" },
        "agent-1",
      ),
    ).toEqual({
      claim: [],
      release: [],
    });

    expect(
      keyedByIdAfterCreateAddresses(
        { kind: "sandbox", environmentId: "env-1", name: "", id: "sb-old" },
        "",
      ),
    ).toEqual({
      claim: [],
      release: [],
    });

    expect(
      keyedByIdAfterCreateAddresses(
        { kind: "service", environmentId: "env-1", name: "api", id: "svc-old" },
        "svc-new",
      ),
    ).toEqual({
      claim: [],
      release: [],
    });
  });
});

describe("Railway ownership force release of pending marks", { tags: unitTags }, () => {
  it("formats service and cluster-group pending marks with safe Railway characters and distinct prefixes", () => {
    const serviceMark = pendingCreateAddress("Api", "my-api");
    const groupMark = pendingGroupAddress("Db", "my-api");
    expect(serviceMark).toMatch(/^service\.alchemy-pending-[0-9a-f]{8}-[0-9a-f]{8}$/);
    expect(groupMark).toMatch(/^service\.alchemy-pending-group-[0-9a-f]{8}-[0-9a-f]{8}$/);
    expect(serviceMark).not.toBe(groupMark);
  });

  it("releases the original stage's pending service mark under force: true with a synthetic nuke FQN", () => {
    const originalPending = pendingCreateAddress("Stack/Api", "my-api");
    const unrelatedPending = pendingCreateAddress("Stack/Worker", "worker");
    const foreignMatchingPending = pendingCreateAddress("Foreign/Api", "my-api");
    const sameNameGroupMark = pendingGroupAddress("Stack/Db", "my-api");
    const owners = {
      "service.my-api": ALCHEMY_STAGE_A,
      "database.my-api": ALCHEMY_STAGE_A,
      "serviceId.svc-1": ALCHEMY_STAGE_A,
      [originalPending]: ALCHEMY_STAGE_A,
      [unrelatedPending]: ALCHEMY_STAGE_A,
      [sameNameGroupMark]: ALCHEMY_STAGE_A,
      [foreignMatchingPending]: "team-a",
    };

    const nukeAddresses = releasedAddresses({
      kind: "service",
      environmentId: "env-1",
      name: "my-api",
      id: "svc-1",
      creator: { fqn: "nuke-Railway.Service-svc-1" },
    });

    const released = selectReleasableAddresses(owners, nukeAddresses, {
      ours: ALCHEMY_NUKE,
      force: true,
    });
    expect(new Set(released)).toEqual(
      new Set(["service.my-api", "database.my-api", "serviceId.svc-1", originalPending]),
    );
  });

  it("releases the original stage's cluster-group mark under force: true with a synthetic nuke FQN", () => {
    const originalGroupMark = pendingGroupAddress("Stack/Db", "grp-1");
    const unrelatedGroupMark = pendingGroupAddress("Stack/OtherDb", "grp-2");
    const sameIdServicePending = pendingCreateAddress("Stack/Api", "grp-1");
    const foreignGroupMark = pendingGroupAddress("Foreign/Db", "grp-1");
    const owners = {
      "groupId.grp-1": ALCHEMY_STAGE_A,
      [originalGroupMark]: ALCHEMY_STAGE_A,
      [unrelatedGroupMark]: ALCHEMY_STAGE_A,
      [sameIdServicePending]: ALCHEMY_STAGE_A,
      [foreignGroupMark]: "team-a",
    };

    const nukeAddresses = clusterAddresses("nuke-Railway.Postgres-db-1", [], ["grp-1"]);
    const released = selectReleasableAddresses(owners, nukeAddresses, {
      ours: ALCHEMY_NUKE,
      force: true,
    });
    expect(new Set(released)).toEqual(new Set(["groupId.grp-1", originalGroupMark]));
  });

  it("keeps non-force release strictly scoped to the caller's own exact FQN pending mark", () => {
    const ownerPending = pendingCreateAddress("Stack/ApiA", "my-api");
    const callerPending = pendingCreateAddress("Stack/ApiB", "my-api");
    const ownerGroupMark = pendingGroupAddress("Stack/DbA", "grp-1");
    const owners = {
      "service.my-api": ALCHEMY_STAGE_A,
      [ownerPending]: ALCHEMY_STAGE_A,
      [callerPending]: ALCHEMY_STAGE_A,
      [ownerGroupMark]: ALCHEMY_STAGE_A,
    };

    const nonForceService = selectReleasableAddresses(
      owners,
      releasedAddresses({
        kind: "service",
        environmentId: "env-1",
        name: "my-api",
        id: "svc-1",
        creator: { fqn: "Stack/ApiB" },
      }),
      { ours: ALCHEMY_STAGE_A, force: undefined },
    );
    expect(new Set(nonForceService)).toEqual(new Set(["service.my-api", callerPending]));

    const nonForceGroup = selectReleasableAddresses(
      owners,
      clusterAddresses("Stack/DbB", [], ["grp-1"]),
      { ours: ALCHEMY_STAGE_A, force: undefined },
    );
    expect(nonForceGroup).toEqual([]);
  });

  it("releases orphaned pending-group marks on Group.delete({ force: true }) via releasedAddresses", () => {
    const orphanedGroupMark = pendingGroupAddress("Stack/Mongo", "grp-1");
    const unrelatedGroupMark = pendingGroupAddress("Stack/Other", "grp-2");
    const foreignGroupMark = pendingGroupAddress("Foreign/Mongo", "grp-1");
    const owners = {
      "groupId.grp-1": ALCHEMY_STAGE_A,
      "group.Mongo HA": ALCHEMY_STAGE_A,
      [orphanedGroupMark]: ALCHEMY_STAGE_A,
      [unrelatedGroupMark]: ALCHEMY_STAGE_A,
      [foreignGroupMark]: "team-a",
    };

    const groupDeleteAddresses = releasedAddresses({
      kind: "group",
      environmentId: "env-1",
      name: "Mongo HA",
      id: "grp-1",
    });
    expect(groupDeleteAddresses).toContain(pendingGroupAddress("", "grp-1"));

    const releasedForce = selectReleasableAddresses(owners, groupDeleteAddresses, {
      ours: ALCHEMY_NUKE,
      force: true,
    });
    expect(new Set(releasedForce)).toEqual(
      new Set(["groupId.grp-1", "group.Mongo HA", orphanedGroupMark]),
    );

    const releasedNonForce = selectReleasableAddresses(owners, groupDeleteAddresses, {
      ours: ALCHEMY_STAGE_A,
      force: undefined,
    });
    expect(new Set(releasedNonForce)).toEqual(new Set(["groupId.grp-1", "group.Mongo HA"]));
  });

  it("requires an Alchemy pending-group mark in isStagedGroupOwned under force: true", () => {
    const stageMark = pendingGroupAddress("Stack/Mongo", "grp-marked");
    const foreignMark = pendingGroupAddress("Foreign/Mongo", "grp-foreign-mark");
    const owners = {
      // Claimed by groupId only, without a pending-group mark (e.g., an ordinary Railway.Group).
      "groupId.grp-plain": ALCHEMY_STAGE_A,
      // Staged cluster group with an Alchemy pending-group mark.
      [stageMark]: ALCHEMY_STAGE_A,
      // Staged cluster group whose groupId is claimed by a foreign partial.
      [pendingGroupAddress("Stack/Mongo", "grp-foreign-id")]: ALCHEMY_STAGE_A,
      "groupId.grp-foreign-id": "team-a",
      // Pending-group mark owned by a foreign partial.
      [foreignMark]: "team-a",
    };

    expect(isStagedGroupOwned(owners, "Stack/Other", "grp-marked", { force: true })).toBe(true);
    expect(isStagedGroupOwned(owners, "Stack/Other", "grp-plain", { force: true })).toBe(false);
    expect(isStagedGroupOwned(owners, "Stack/Other", "grp-unclaimed", { force: true })).toBe(false);
    expect(isStagedGroupOwned(owners, "Stack/Other", "grp-foreign-id", { force: true })).toBe(
      false,
    );
    expect(isStagedGroupOwned(owners, "Stack/Other", "grp-foreign-mark", { force: true })).toBe(
      false,
    );

    expect(isStagedGroupOwned(owners, "Stack/Mongo", "grp-marked", { ours: ALCHEMY_STAGE_A })).toBe(
      true,
    );
    expect(isStagedGroupOwned(owners, "Stack/Other", "grp-marked", { ours: ALCHEMY_STAGE_A })).toBe(
      false,
    );
    expect(isStagedGroupOwned(undefined, "Stack/Mongo", "grp-marked", { force: true })).toBe(false);
  });
});

describe("Railway ownership rename guard and previous-name release", { tags: unitTags }, () => {
  it("allows unclaimed and own addresses, rejects foreign owners, and honors adoptFrom except whole-project *", () => {
    const owners = {
      "service.old-name": "team-a",
      "serviceId.svc-1": ALCHEMY_STAGE_A,
      "service.whole": "*",
    };

    expect(foreignOwner(owners, ["service.unclaimed", "serviceId.svc-1"], ALCHEMY_STAGE_A)).toBe(
      undefined,
    );
    expect(foreignOwner(owners, ["service.old-name", "serviceId.svc-1"], ALCHEMY_STAGE_A)).toEqual({
      address: "service.old-name",
      addresses: ["service.old-name"],
      ownerPartial: "team-a",
    });
    expect(
      foreignOwner(owners, ["service.old-name", "serviceId.svc-1"], ALCHEMY_STAGE_A, "team-a"),
    ).toBe(undefined);
    expect(
      foreignOwner(owners, ["service.old-name", "service.whole"], ALCHEMY_STAGE_A, "*"),
    ).toEqual({
      address: "service.old-name",
      addresses: ["service.old-name"],
      ownerPartial: "team-a",
    });
    expect(foreignOwner(owners, ["service.whole"], ALCHEMY_STAGE_A, "*")).toEqual({
      address: "service.whole",
      addresses: ["service.whole"],
      ownerPartial: "*",
    });
    expect(
      foreignOwner(
        {
          "service.api": "team-a",
          "database.api": "team-a",
          "serviceId.svc-1": "team-a",
          "volume.data": "team-b",
        },
        ["service.api", "database.api", "serviceId.svc-1", "volume.data"],
        ALCHEMY_STAGE_A,
      ),
    ).toEqual({
      address: "service.api",
      addresses: ["service.api", "database.api", "serviceId.svc-1"],
      ownerPartial: "team-a",
    });
  });

  it("computes previous-name release addresses without bound id or current name", () => {
    const target = {
      kind: "service",
      environmentId: "env-1",
      name: "api-v2",
      id: "svc-1",
      creator: { fqn: "Stack/Api" },
    } as const;

    expect(new Set(renamedPreviousAddresses(target, ["api-v1", "api-v1"]))).toEqual(
      new Set(["service.api-v1", "database.api-v1", pendingCreateAddress("Stack/Api", "api-v1")]),
    );

    expect(new Set(renamedPreviousAddresses(target, ["api-oob", "api-v1"]))).toEqual(
      new Set([
        "service.api-oob",
        "database.api-oob",
        pendingCreateAddress("Stack/Api", "api-oob"),
        "service.api-v1",
        "database.api-v1",
        pendingCreateAddress("Stack/Api", "api-v1"),
      ]),
    );

    // Out-of-band rename back to original name releases only the out-of-band name.
    expect(
      new Set(
        renamedPreviousAddresses(
          { kind: "bucket", environmentId: "env-1", name: "assets-v1", id: "bkt-1" },
          ["assets-oob", "assets-v1"],
        ),
      ),
    ).toEqual(new Set(["bucket.assets-oob"]));

    expect(
      renamedPreviousAddresses(
        { kind: "volume", environmentId: "env-1", name: "data-v1", id: "vol-1" },
        ["data-v1", "", undefined],
      ),
    ).toEqual([]);

    expect(
      renamedPreviousAddresses(
        { kind: "group", environmentId: "env-1", name: "grp-v2", id: "grp-1" },
        ["grp-v1"],
      ),
    ).toEqual(["group.grp-v1"]);
  });
});

describe("Railway ownership cluster group deletion filter", { tags: unitTags }, () => {
  it("returns empty when owners cannot be observed", () => {
    expect(selectDeletableClusterGroups(undefined, "Stack/Db", ["grp-1"])).toEqual([]);
    expect(selectDeletableClusterGroups(undefined, "Stack/Db", ["grp-1"], { force: true })).toEqual(
      [],
    );
  });

  it("under force: true, allows only alchemy-claimed groups and rejects unclaimed or foreign-claimed ones", () => {
    const stageMark = pendingGroupAddress("Stack/Db", "grp-mark");
    const foreignMark = pendingGroupAddress("Foreign/Db", "grp-foreign-mark");
    const owners = {
      "groupId.grp-id": ALCHEMY_STAGE_A,
      [stageMark]: ALCHEMY_STAGE_A,
      "groupId.grp-foreign-name": ALCHEMY_STAGE_A,
      "group.Mongo HA": "team-a",
      "groupId.grp-foreign-mark": ALCHEMY_STAGE_A,
      [foreignMark]: "team-a",
      "group.Stale Name": ALCHEMY_STAGE_A,
    };

    expect(
      selectDeletableClusterGroups(
        owners,
        "nuke-Railway.Mongo-db-1",
        ["grp-id", "grp-mark", "grp-unclaimed", "grp-foreign-mark", "grp-stale-name"],
        { force: true },
      ),
    ).toEqual(["grp-id", "grp-mark"]);

    // A non-Alchemy group name claim blocks deletion even when groupId is Alchemy-claimed.
    expect(
      selectDeletableClusterGroups(owners, "nuke-Railway.Mongo-db-1", ["grp-foreign-name"], {
        force: true,
        groupName: "Mongo HA",
      }),
    ).toEqual([]);

    // A stale group.<name> claim without groupId or pending mark does not authorize force deletion.
    expect(
      selectDeletableClusterGroups(owners, "nuke-Railway.Mongo-db-1", ["grp-stale-name"], {
        force: true,
        groupName: "Stale Name",
      }),
    ).toEqual([]);
  });

  it("under non-force mode, rejects groups with another resource's pending mark or any foreign owner", () => {
    const ownMark = pendingGroupAddress("Stack/DbA", "grp-own");
    const siblingMark = pendingGroupAddress("Stack/DbB", "grp-sibling");
    const foreignMark = pendingGroupAddress("Other/Db", "grp-foreign-mark");
    const owners = {
      "groupId.grp-own": ALCHEMY_STAGE_A,
      [ownMark]: ALCHEMY_STAGE_A,
      "groupId.grp-sibling": ALCHEMY_STAGE_A,
      [siblingMark]: ALCHEMY_STAGE_A,
      "groupId.grp-foreign-mark": ALCHEMY_STAGE_A,
      [foreignMark]: "team-a",
      "groupId.grp-foreign-id": "team-a",
    };

    expect(
      selectDeletableClusterGroups(
        owners,
        "Stack/DbA",
        ["grp-own", "grp-unmarked", "grp-sibling", "grp-foreign-mark", "grp-foreign-id"],
        { ours: ALCHEMY_STAGE_A },
      ),
    ).toEqual(["grp-own", "grp-unmarked"]);
  });
});

describe("Railway ownership forced deletion claim checks", { tags: unitTags }, () => {
  it("requires an alchemy-* claim on requiredAddresses and rejects foreign owners across all addresses", () => {
    // Stale name claim or claimed alongside volume cannot mask an unclaimed target id.
    expect(
      checkAlchemyClaimed(
        {
          "service.api": ALCHEMY_STAGE_A,
          "volumeId.vol-1": ALCHEMY_STAGE_A,
        },
        ["service.api", "database.api", "serviceId.svc-1", "volume.data", "volumeId.vol-1"],
        true,
        ["serviceId.svc-1"],
      ),
    ).toEqual({
      address: "serviceId.svc-1",
      ownerPartial: undefined,
    });

    // Claimed target passes when all addresses are free of non-Alchemy owners.
    expect(
      checkAlchemyClaimed(
        {
          "serviceId.svc-1": ALCHEMY_STAGE_A,
          "volumeId.vol-1": ALCHEMY_STAGE_A,
        },
        ["service.api", "database.api", "serviceId.svc-1", "volume.data", "volumeId.vol-1"],
        true,
        ["serviceId.svc-1"],
      ),
    ).toBe(undefined);

    // Foreign owner on an alongside item still blocks forced deletion.
    expect(
      checkAlchemyClaimed(
        {
          "serviceId.svc-1": ALCHEMY_STAGE_A,
          "volumeId.vol-1": "team-a",
        },
        ["service.api", "database.api", "serviceId.svc-1", "volume.data", "volumeId.vol-1"],
        true,
        ["serviceId.svc-1"],
      ),
    ).toEqual({
      address: "volumeId.vol-1",
      ownerPartial: "team-a",
    });

    // Formats bound-id addresses cleanly in ResourceNotClaimed.message.
    const err = new ResourceNotClaimed({
      environmentId: "env-1",
      address: "serviceId.svc-1",
      ownerPartial: undefined,
      resourceType: "Railway.TcpProxy",
    });
    expect(err.message).toContain("the Railway.TcpProxy on Railway service serviceId.svc-1");

    // Formats multi-address, bound-id displayKind, and shell-quoted spaces in OwnershipConflict and EnvironmentInUse.
    const conflict = new OwnershipConflict({
      environmentId: "env-1",
      address: "serviceId.svc-1",
      addresses: ["serviceId.svc-1", "service.api", "group.MySQL PITR"],
      ownerPartial: "team-a",
      currentPartial: ALCHEMY_STAGE_A,
      resourceType: "Railway.Variable",
    });
    expect(conflict.message).toContain(
      'Railway service "svc-1" is owned by named partial "team-a"',
    );
    expect(conflict.message).toContain("To keep the service in that partial");
    expect(conflict.message).toContain("To hand the service to this stage");
    expect(conflict.message).toContain(
      `railway config partials transfer team-a ${ALCHEMY_STAGE_A} --resource serviceId.svc-1 --resource service.api --resource database.api --resource 'group.MySQL PITR'`,
    );

    const envInUse = new EnvironmentInUse({
      environmentId: "env-1",
      held: [{ address: "group.MySQL PITR", ownerPartial: "team-a" }],
      currentPartial: ALCHEMY_STAGE_A,
    });
    expect(envInUse.message).toContain("--resource 'group.MySQL PITR'");
  });
});

describe("Railway Template out-of-band delete claim release", { tags: unitTags }, () => {
  it("releases service.<name>, database.<name>, and serviceId.<id> when a service was deleted out of band", () => {
    const targets = templateReleaseTargets({
      kind: "service",
      environmentId: "env-1",
      id: "svc-1",
      observedName: undefined,
      recordedName: "railway-udsocj56knghnyetbq2y2ezg",
    });
    const addresses = [...new Set(targets.flatMap(releasedAddresses))];
    expect(addresses).toEqual([
      "service.railway-udsocj56knghnyetbq2y2ezg",
      "database.railway-udsocj56knghnyetbq2y2ezg",
      "serviceId.svc-1",
    ]);

    const owners = {
      "service.railway-udsocj56knghnyetbq2y2ezg": ALCHEMY_STAGE_A,
      "database.railway-udsocj56knghnyetbq2y2ezg": ALCHEMY_STAGE_A,
      "serviceId.svc-1": ALCHEMY_STAGE_A,
    };
    expect(
      [...selectReleasableAddresses(owners, addresses, { ours: ALCHEMY_STAGE_A })].sort(),
    ).toEqual([
      "database.railway-udsocj56knghnyetbq2y2ezg",
      "service.railway-udsocj56knghnyetbq2y2ezg",
      "serviceId.svc-1",
    ]);
  });

  it("recovers tombstoned service names on pre-upgrade state, releases out-of-band volumes, and handles renames without touching foreign partials", () => {
    const preUpgradeService = templateReleaseTargets({
      kind: "service",
      environmentId: "env-1",
      id: "svc-2",
      observedName: "railway-tombstoned",
      recordedName: undefined,
    });
    expect(preUpgradeService.flatMap(releasedAddresses)).toEqual([
      "service.railway-tombstoned",
      "database.railway-tombstoned",
      "serviceId.svc-2",
    ]);

    const deletedVolume = templateReleaseTargets({
      kind: "volume",
      environmentId: "env-1",
      id: "vol-1",
      observedName: undefined,
      recordedName: "postgres-volume-1",
    });
    expect(deletedVolume.flatMap(releasedAddresses)).toEqual([
      "volume.postgres-volume-1",
      "volumeId.vol-1",
    ]);

    const renamed = templateReleaseTargets({
      kind: "service",
      environmentId: "env-1",
      id: "svc-3",
      observedName: "renamed-db",
      recordedName: "original-db",
    });
    const renamedAddresses = [...new Set(renamed.flatMap(releasedAddresses))];
    expect(renamedAddresses).toEqual([
      "service.renamed-db",
      "database.renamed-db",
      "serviceId.svc-3",
      "service.original-db",
      "database.original-db",
    ]);
    const mixedOwners = {
      "service.original-db": ALCHEMY_STAGE_A,
      "database.original-db": ALCHEMY_STAGE_A,
      "serviceId.svc-3": ALCHEMY_STAGE_A,
      "service.renamed-db": "team-a",
      "database.renamed-db": "team-a",
    };
    expect(
      [
        ...selectReleasableAddresses(mixedOwners, renamedAddresses, { ours: ALCHEMY_STAGE_A }),
      ].sort(),
    ).toEqual(["database.original-db", "service.original-db", "serviceId.svc-3"]);

    const idOnly = templateReleaseTargets({
      kind: "service",
      environmentId: "env-1",
      id: "svc-4",
      observedName: undefined,
      recordedName: undefined,
    });
    expect(idOnly.flatMap(releasedAddresses)).toEqual(["serviceId.svc-4"]);

    const sameName = templateReleaseTargets({
      kind: "service",
      environmentId: "env-1",
      id: "svc-5",
      observedName: "same-db",
      recordedName: "same-db",
    });
    expect(sameName).toHaveLength(1);
    expect(sameName.flatMap(releasedAddresses)).toEqual([
      "service.same-db",
      "database.same-db",
      "serviceId.svc-5",
    ]);
  });
});

const { test: providerTest } = Test.make({
  providers: Railway.providers(),
  state: Layer.effect(
    State,
    Effect.sync(() => InMemoryService({})),
  ),
});

describe(
  "Railway nuke wave ordering and forced-delete absence recovery",
  { tags: unitTags },
  () => {
    providerTest.provider(
      "every environment-scoped Railway provider depends on Railway.Environment and child resources depend on their parents",
      () =>
        Effect.gen(function* () {
          const providers = yield* Effect.all({
            "Railway.Service": Provider.findProvider(Railway.Service),
            "Railway.Function": Provider.findProvider(Railway.Function),
            "Railway.Postgres": Provider.findProvider(Railway.Postgres),
            "Railway.MySQL": Provider.findProvider(Railway.MySQL),
            "Railway.Mongo": Provider.findProvider(Railway.Mongo),
            "Railway.Redis": Provider.findProvider(Railway.Redis),
            "Railway.Volume": Provider.findProvider(Railway.Volume),
            "Railway.Bucket": Provider.findProvider(Railway.Bucket),
            "Railway.Group": Provider.findProvider(Railway.Group),
            "Railway.Template": Provider.findProvider(Railway.Template),
            "Railway.Sandbox": Provider.findProvider(Railway.Sandbox),
            "Railway.CloudAgent": Provider.findProvider(Railway.CloudAgent),
            "Railway.Variable": Provider.findProvider(Railway.Variable),
            "Railway.CustomDomain": Provider.findProvider(Railway.CustomDomain),
            "Railway.TcpProxy": Provider.findProvider(Railway.TcpProxy),
            "Railway.VolumeBackup": Provider.findProvider(Railway.VolumeBackup),
            "Railway.SandboxCheckpoint": Provider.findProvider(Railway.SandboxCheckpoint),
          });

          const depsByType = new Map<string, ReadonlyArray<string>>(
            Object.entries(providers).map(([type, provider]) => [
              type,
              provider.nuke?.dependsOn ?? [],
            ]),
          );
          for (const [, dependsOn] of depsByType) {
            expect(dependsOn).toContain("Railway.Environment");
            expect(dependsOn).toContain("Railway.Project");
          }

          expect(depsByType.get("Railway.VolumeBackup")).toEqual(
            expect.arrayContaining([
              "Railway.Volume",
              "Railway.Postgres",
              "Railway.MySQL",
              "Railway.Mongo",
              "Railway.Redis",
              "Railway.Template",
              "Railway.Environment",
              "Railway.Project",
            ]),
          );

          for (const child of ["Railway.CustomDomain", "Railway.TcpProxy", "Railway.Variable"]) {
            expect(depsByType.get(child)).toEqual(
              expect.arrayContaining([
                "Railway.Template",
                "Railway.Environment",
                "Railway.Project",
              ]),
            );
          }

          for (const member of [
            "Railway.Service",
            "Railway.Function",
            "Railway.Postgres",
            "Railway.MySQL",
            "Railway.Redis",
            "Railway.Mongo",
            "Railway.Template",
            "Railway.Volume",
            "Railway.Bucket",
          ]) {
            expect(depsByType.get(member)).toContain("Railway.Group");
          }
          expect(depsByType.get("Railway.Group")).not.toContain("Railway.Group");
        }),
      { tags: unitTags },
    );

    it.effect(
      "ignoreUnclaimedWhenGone suppresses ResourceNotClaimed on force only when unowned and already gone",
      () =>
        Effect.gen(function* () {
          const unclaimed = new ResourceNotClaimed({
            environmentId: "env-1",
            address: "serviceId.svc-1",
            ownerPartial: undefined,
          });
          const foreign = new ResourceNotClaimed({
            environmentId: "env-1",
            address: "serviceId.svc-1",
            ownerPartial: "team-a",
          });
          const conflict = new OwnershipConflict({
            environmentId: "env-1",
            address: "serviceId.svc-1",
            ownerPartial: "team-a",
            currentPartial: ALCHEMY_STAGE_A,
          });

          let probes = 0;
          const probe = (gone: boolean) =>
            Effect.sync(() => {
              probes += 1;
              return gone;
            });

          const goneExit = yield* Effect.exit(
            ignoreUnclaimedWhenGone(Effect.fail(unclaimed), { force: true, isGone: probe(true) }),
          );
          expect(Exit.isSuccess(goneExit)).toBe(true);
          expect(probes).toBe(1);

          const liveExit = yield* Effect.exit(
            ignoreUnclaimedWhenGone(Effect.fail(unclaimed), { force: true, isGone: probe(false) }),
          );
          expect(Exit.isFailure(liveExit)).toBe(true);
          expect(probes).toBe(2);

          const foreignExit = yield* Effect.exit(
            ignoreUnclaimedWhenGone(Effect.fail(foreign), { force: true, isGone: probe(true) }),
          );
          expect(Exit.isFailure(foreignExit)).toBe(true);
          expect(probes).toBe(2);

          const nonForceExit = yield* Effect.exit(
            ignoreUnclaimedWhenGone(Effect.fail(unclaimed), { force: false, isGone: probe(true) }),
          );
          expect(Exit.isFailure(nonForceExit)).toBe(true);
          expect(probes).toBe(2);

          const conflictExit = yield* Effect.exit(
            ignoreUnclaimedWhenGone(Effect.fail(conflict), { force: true, isGone: probe(true) }),
          );
          expect(Exit.isFailure(conflictExit)).toBe(true);
          expect(probes).toBe(2);

          const probeFailureExit = yield* Effect.exit(
            ignoreUnclaimedWhenGone(Effect.fail(unclaimed), {
              force: true,
              isGone: Effect.fail("probe-failed" as const),
            }),
          );
          expect(Exit.isFailure(probeFailureExit)).toBe(true);
        }),
    );

    providerTest.provider(
      "resolveAdoptFrom resolves observed foreign partials during deleteFirst replacement adoption (olds: undefined, output: undefined)",
      () =>
        Effect.gen(function* () {
          const envId = "env-adopt-replace";
          const fqn = "Stack/Db";
          yield* recordObservedForeignPartial(
            envId,
            ["service.app-db", "database.app-db", observedFqnAddress(fqn)],
            "team-a",
          );

          const replaceAdoptReconcile = { olds: undefined, output: undefined };

          // Primary service claim resolves the foreign owner under AdoptPolicy(true).
          expect(
            yield* resolveAdoptFrom(
              envId,
              ["service.app-db", "database.app-db"],
              replaceAdoptReconcile,
              fqn,
            ).pipe(Effect.provideService(AdoptPolicy, true)),
          ).toBe("team-a");

          // Secondary DB claim (volume/bucket/cluster) resolves via fqn even when output is undefined.
          expect(
            yield* resolveAdoptFrom(
              envId,
              ["volume.pg-data", "volumeId.vol-1"],
              replaceAdoptReconcile,
              fqn,
            ).pipe(Effect.provideService(AdoptPolicy, true)),
          ).toBe("team-a");

          // Adoption fails closed when Stack is absent and adopt policy is unset.
          expect(
            yield* resolveAdoptFrom(
              envId,
              ["service.app-db", "database.app-db"],
              replaceAdoptReconcile,
              fqn,
            ),
          ).toBe(undefined);

          // Adoption remains disabled when AdoptPolicy is false.
          expect(
            yield* resolveAdoptFrom(
              envId,
              ["service.app-db", "database.app-db"],
              replaceAdoptReconcile,
              fqn,
            ).pipe(Effect.provideService(AdoptPolicy, false)),
          ).toBe(undefined);

          // Explicit AdoptPolicy(false) overrides --adopt even when Stack is present and fqn is omitted.
          const emptyStack = {
            name: "app",
            stage: "dev",
            resources: {},
            bindings: {},
            actions: {},
          };
          const adoptContext = { dotAlchemy: ".alchemy", dev: false, adopt: true };
          expect(
            yield* resolveAdoptFrom(
              envId,
              ["service.app-db", "database.app-db"],
              replaceAdoptReconcile,
            ).pipe(
              Effect.provideService(Stack, emptyStack),
              Effect.provideService(AlchemyContext, adoptContext),
              Effect.provideService(AdoptPolicy, false),
            ),
          ).toBe(undefined);
          expect(
            yield* resolveAdoptFrom(
              envId,
              ["service.app-db", "database.app-db"],
              replaceAdoptReconcile,
            ).pipe(
              Effect.provideService(Stack, emptyStack),
              Effect.provideService(AlchemyContext, adoptContext),
              Effect.updateContext(Context.omit(AdoptPolicy)),
            ),
          ).toBe("team-a");

          // Interleaved beforeDelete/afterDelete of the replaced target in the same environment
          // clears the deleted target's own addresses while preserving observedFqnAddress(fqn)
          // for secondary DB claims. Empty environmentId keeps assertNotForeignOwned and
          // releaseIacOwnership offline via their early returns.
          const localEnvId = "";
          yield* recordObservedForeignPartial(
            localEnvId,
            [observedFqnAddress(fqn), "service.old-db", "database.old-db", "serviceId.svc-old"],
            "team-a",
          );
          const replacedTarget = {
            kind: "service" as const,
            environmentId: localEnvId,
            name: "old-db",
            id: "svc-old",
            creator: { fqn },
          };
          yield* beforeDelete(replacedTarget, { force: undefined });
          expect(
            yield* resolveAdoptFrom(
              localEnvId,
              ["service.old-db", "database.old-db"],
              replaceAdoptReconcile,
            ).pipe(Effect.provideService(AdoptPolicy, true)),
          ).toBe(undefined);
          expect(
            yield* resolveAdoptFrom(
              localEnvId,
              ["volume.pg-data", "volumeId.vol-1"],
              replaceAdoptReconcile,
              fqn,
            ).pipe(Effect.provideService(AdoptPolicy, true)),
          ).toBe("team-a");

          yield* recordObservedForeignPartial(
            localEnvId,
            ["service.old-db", "database.old-db", "serviceId.svc-old"],
            "team-a",
          );
          yield* afterDelete(replacedTarget);
          expect(
            yield* resolveAdoptFrom(
              localEnvId,
              ["service.old-db", "database.old-db"],
              replaceAdoptReconcile,
            ).pipe(Effect.provideService(AdoptPolicy, true)),
          ).toBe(undefined);
          expect(
            yield* resolveAdoptFrom(
              localEnvId,
              ["volume.pg-data", "volumeId.vol-1"],
              replaceAdoptReconcile,
              fqn,
            ).pipe(Effect.provideService(AdoptPolicy, true)),
          ).toBe("team-a");

          // Normal updates (olds !== undefined) never adopt a foreign partial.
          expect(
            yield* resolveAdoptFrom(
              envId,
              ["service.app-db", "database.app-db"],
              { olds: { name: "app-db" }, output: undefined },
              fqn,
            ).pipe(Effect.provideService(AdoptPolicy, true)),
          ).toBe(undefined);
        }),
      { tags: unitTags },
    );

    providerTest.provider(
      "releasePreviousNames clears observedFqnAddress from observedForeignPartials without calling Railway when no rename occurred",
      () =>
        Effect.gen(function* () {
          const envId = "env-release-no-rename";
          const fqn = "Stack/Db";
          const target = {
            kind: "service" as const,
            environmentId: envId,
            name: "app-db",
            creator: { fqn },
          };
          yield* recordObservedForeignPartial(envId, [observedFqnAddress(fqn)], "team-a");

          const clientState = yield* RailwayClientState;
          const fqnKey = `${envId}\0${observedFqnAddress(fqn)}`;
          expect((yield* Ref.get(clientState.observedForeignPartials))[fqnKey]).toBe("team-a");
          expect(
            yield* resolveAdoptFrom(
              envId,
              ["volume.pg-data"],
              { olds: undefined, output: undefined },
              fqn,
            ).pipe(Effect.provideService(AdoptPolicy, true)),
          ).toBe("team-a");

          yield* releasePreviousNames(target, [target.name]);

          expect(Object.hasOwn(yield* Ref.get(clientState.observedForeignPartials), fqnKey)).toBe(
            false,
          );
          expect(
            yield* resolveAdoptFrom(
              envId,
              ["volume.pg-data"],
              { olds: undefined, output: undefined },
              fqn,
            ).pipe(Effect.provideService(AdoptPolicy, true)),
          ).toBe(undefined);
        }),
      { tags: unitTags },
    );
  },
);

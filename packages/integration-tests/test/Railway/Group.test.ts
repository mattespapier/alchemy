import * as Railway from "@alchemy.run/railway";
import { assert, expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Drift from "alchemy/Drift";
import * as Provider from "alchemy/Provider";
import * as Effect from "effect/Effect";
import { MinimumLogLevel } from "effect/References";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import { testName } from "../names.ts";
import { readEnvironmentConfig } from "./bucketQueries.ts";
import { expectSettled } from "./expectSettled.ts";
import {
  deleteSiblingGroup,
  readConfigGroups,
  readGroupIds,
  readProjectGroups,
} from "./groupQueries.ts";
import { environmentCreate, makeRailwayPartitionTest } from "./railwayTest.ts";
import { readServiceDeletedAt } from "./serviceQueries.ts";
import { waitUntilVolumeGone } from "./waitUntilVolumeGone.ts";

const { partition: sharedPartition, inPartition } = makeRailwayPartitionTest(
  { providers: Railway.providers() },
  "Group",
  { ownProject: true },
);

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const readServiceGroup = Query.fn((id: string) => {
  const service = RailwayApi.service({ id });
  return { id: service.id, groupId: service.groupId };
});

const readService = (serviceId: string) =>
  readServiceGroup(serviceId).pipe(
    Effect.catchTag("RailwayNotFound", () => Effect.succeed(undefined)),
  );

const waitUntilGroupGone = (
  projectId: string,
  environmentId: string,
  groupId: string,
  name: string,
) =>
  Effect.gen(function* () {
    const config = yield* readConfigGroups(environmentId, projectId);
    const listed = yield* readProjectGroups(projectId);
    const inConfig =
      Object.hasOwn(config, groupId) || Object.values(config).some((row) => row.name === name);
    const inProject = listed.some(
      (group) => group.id === groupId || group.groupId === groupId || group.name === name,
    );
    return inConfig || inProject ? ("found" as const) : ("gone" as const);
  }).pipe(
    Effect.repeat({
      schedule: Schedule.spaced("1 second"),
      until: (status) => status === "gone",
      times: 10,
    }),
  );

inPartition(
  "create, noop, and delete a canvas group",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const created = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
          });
          const backend = yield* Railway.Group("Backend", {
            project,
            environment,
            resources: [api],
          });
          return { project, environment, api, backend };
        }),
      );

      expect(created.backend.groupId).toEqual(expect.any(String));
      expect(created.backend.groupId.length).toBeGreaterThan(0);
      expect(created.backend.projectId).toEqual(created.project.projectId);
      expect(created.backend.environmentId).toEqual(created.environment.environmentId);
      expect(created.backend.name).toEqual(expect.any(String));
      expect(created.backend.name.length).toBeGreaterThan(0);
      expect(created.backend.serviceIds).toEqual([created.api.serviceId]);

      const listed = yield* readProjectGroups(created.project.projectId);
      const fromProject = listed.find(
        (group) =>
          group.id === created.backend.groupId || group.groupId === created.backend.groupId,
      );
      expect(fromProject?.name).toEqual(created.backend.name);
      expect((yield* readService(created.api.serviceId))?.groupId).toEqual(created.backend.groupId);

      const provider = yield* Provider.findProvider(Railway.Group);
      const fromProvider = (yield* provider.list()).find(
        (group) =>
          group.groupId === created.backend.groupId &&
          group.environmentId === created.environment.environmentId,
      );
      expect(fromProvider).toMatchObject({
        groupId: created.backend.groupId,
        environmentId: created.environment.environmentId,
        name: created.backend.name,
        serviceIds: [created.api.serviceId],
      });

      const updated = yield* stack.deploy(
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const api = yield* Railway.Service("Api", {
            project,
            environment,
            image: "hashicorp/http-echo",
            port: 5678,
            publicDomain: false,
          });
          const backend = yield* Railway.Group("Backend", {
            project,
            environment,
            resources: [api],
          });
          return { project, environment, api, backend };
        }),
      );

      expect(updated.backend.groupId).toEqual(created.backend.groupId);
      expect(updated.backend.projectId).toEqual(created.backend.projectId);
      expect(updated.backend.environmentId).toEqual(created.backend.environmentId);
      expect(updated.backend.name).toEqual(created.backend.name);
      expect(updated.backend.serviceIds.sort()).toEqual(created.backend.serviceIds.sort());

      yield* stack.destroy();

      const groupGone = yield* waitUntilGroupGone(
        created.backend.projectId,
        created.backend.environmentId,
        created.backend.groupId,
        created.backend.name,
      );
      expect(groupGone).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:group",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:service",
      "live",
    ],
    timeout: 360_000,
  },
);

const groupName = (suffix: string) => `${testName("group")}-${suffix}`;

const readGroupRow = (environmentId: string, projectId: string, groupId: string) =>
  readEnvironmentConfig(environmentId, projectId).pipe(
    Effect.map((env) => {
      const groups = (env.config as { groups?: Record<string, Record<string, unknown>> } | null)
        ?.groups;
      const row = groups?.[groupId];
      return {
        name: row?.name ?? null,
        color: row?.color ?? null,
        icon: row?.icon ?? null,
        isCollapsed: row?.isCollapsed === true,
      };
    }),
  );

const updatedGroupProgram = (phase: "first" | "updated") =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const api = yield* Railway.Service("Api", {
      project,
      environment,
      image: "hashicorp/http-echo",
      port: 5678,
      publicDomain: false,
    });
    const web = yield* Railway.Service("Web", {
      project,
      environment,
      image: "hashicorp/http-echo",
      port: 5678,
      publicDomain: false,
    });
    const backend = yield* Railway.Group(
      "Backend",
      phase === "first"
        ? { project, environment, name: groupName("before"), resources: [api] }
        : {
            project,
            environment,
            name: groupName("after"),
            color: "#4f46e5",
            icon: "server",
            collapsed: true,
            resources: [web],
          },
    );
    return { project, environment, api, web, backend };
  });

inPartition(
  "update a Group's name, look and members in place",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const first = yield* stack.deploy(updatedGroupProgram("first"));
      const projectId = first.project.projectId;
      const environmentId = first.environment.environmentId;
      const groupId = first.backend.groupId;
      expect(first.backend.serviceIds).toEqual([first.api.serviceId]);

      const updated = yield* stack.deploy(updatedGroupProgram("updated"));
      expect({
        groupId: updated.backend.groupId,
        serviceIds: updated.backend.serviceIds,
        row: yield* readGroupRow(environmentId, projectId, groupId),
        apiGroup: (yield* readService(first.api.serviceId))?.groupId ?? null,
        webGroup: (yield* readService(first.web.serviceId))?.groupId ?? null,
      }).toEqual({
        groupId,
        serviceIds: [first.web.serviceId],
        row: { name: groupName("after"), color: "#4f46e5", icon: "server", isCollapsed: true },
        apiGroup: null,
        webGroup: groupId,
      });

      yield* stack.destroy();
      expect(
        yield* waitUntilGroupGone(projectId, environmentId, groupId, groupName("after")),
      ).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:group", "provider:railway:service", "live"],
    timeout: 360_000,
  },
);

// Taking over the old Group by name would let the old generation's delete remove the stack's Group.
const replacedGroupProgram = (target: "partition" | "other") =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const other = yield* Railway.Environment("Other", { project });
    const backend = yield* Railway.Group("Backend", {
      project,
      environment: target === "partition" ? environment : other,
      name: groupName("replaced"),
      resources: [],
    });
    return { project, environment, other, backend };
  });

// Creates an extra environment behind Railway's 30 s create gate.
inPartition.skipIf(!!process.env.FAST)(
  "a named Group moved to another environment keeps its replacement",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const first = yield* stack.deploy(replacedGroupProgram("partition"));
      expect(first.backend.environmentId).toEqual(first.environment.environmentId);

      const plan = yield* stack.plan(replacedGroupProgram("other"));
      expect(plan.resources.Backend?.action).toEqual("replace");

      const moved = yield* stack.deploy(replacedGroupProgram("other"));
      expect(moved.backend.environmentId).toEqual(moved.other.environmentId);
      expect(moved.backend.name).toEqual(first.backend.name);
      yield* expectSettled(stack, replacedGroupProgram("other"));

      const ids = yield* readGroupIds(moved.project.projectId);
      expect(ids).toContain(moved.backend.groupId);

      yield* stack.destroy();
      const after = yield* readGroupIds(moved.project.projectId);
      expect(after).not.toContain(moved.backend.groupId);
      expect(after).not.toContain(first.backend.groupId);
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:group",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 360_000,
    exclusive: environmentCreate,
  },
);

const environmentFallbackProgram = (environment: "omitted" | "partition" | "primary") =>
  Effect.gen(function* () {
    const { project, environment: partition } = yield* sharedPartition;
    const backend = yield* Railway.Group("Backend", {
      project,
      ...(environment === "partition"
        ? { environment: partition }
        : environment === "primary"
          ? { environment: project }
          : {}),
      resources: [],
    });
    return { project, partition, backend };
  });

inPartition(
  "a Group with no environment plans by its project's primary environment",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const staged = yield* stack.deploy(environmentFallbackProgram("partition"));
      expect(staged.backend.environmentId).toEqual(staged.partition.environmentId);

      const explicit = yield* stack.plan(environmentFallbackProgram("primary"));
      const fallback = yield* stack.plan(environmentFallbackProgram("omitted"));
      expect({
        explicit: explicit.resources.Backend?.action,
        fallback: fallback.resources.Backend?.action,
      }).toEqual({ explicit: "replace", fallback: "replace" });

      yield* stack.destroy();
      expect(yield* readGroupIds(staged.project.projectId)).not.toContain(staged.backend.groupId);
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:group",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 360_000,
  },
);

const missingServiceId = "00000000-0000-4000-8000-000000000000";

inPartition(
  "a Group change Railway refuses fails the deploy",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const { project } = yield* sharedPartition;
      const before = yield* readGroupIds(project.projectId);

      const result = yield* stack
        .deploy(
          Effect.gen(function* () {
            const { project, environment } = yield* sharedPartition;
            return yield* Railway.Group("Backend", {
              project,
              environment,
              resources: [{ serviceId: missingServiceId }],
            });
          }),
        )
        .pipe(Effect.result);
      expect(Result.isSuccess(result) ? { deployed: result.success.serviceIds } : "failed").toEqual(
        "failed",
      );
      assert(Result.isFailure(result));
      expect(result.failure).toMatchObject({ _tag: "RailwayNotFound" });
      expect(result.failure.message).toContain(missingServiceId);
      const after = yield* readGroupIds(project.projectId);
      expect(after.filter((id) => !before.includes(id))).toEqual([]);
      yield* stack.destroy();
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: ["provider:railway", "provider:railway:group", "live"],
    timeout: 360_000,
  },
);

const readCanvasGroupRefs = Query.fn((id: string, projectId: string) => ({
  canvasGroupRefs: RailwayApi.environment({ id, projectId }).canvasGroupRefs,
}));

const canvasGroupOf = (environmentId: string, projectId: string, resourceId: string) =>
  readCanvasGroupRefs(environmentId, projectId).pipe(
    Effect.map(({ canvasGroupRefs }) => {
      const refs = (canvasGroupRefs ?? {}) as Record<string, unknown>;
      const ref = refs[resourceId];
      return typeof ref === "string" && ref.length > 0 ? ref : undefined;
    }),
  );

const volumeGroupProgram = (phase: "grouped" | "removed" | "host") =>
  Effect.gen(function* () {
    const { project, environment } = yield* sharedPartition;
    const api = yield* Railway.Service("Api", {
      project,
      environment,
      image: "hashicorp/http-echo",
      port: 5678,
      publicDomain: false,
    });
    const data = yield* Railway.Volume("Data", {
      project,
      environment,
      service: api,
      mountPath: "/data",
    });
    const backend =
      phase === "removed"
        ? undefined
        : yield* Railway.Group("Backend", {
            project,
            environment,
            resources: phase === "grouped" ? [data] : [api],
          });
    return { project, environment, api, data, backend };
  });

const serviceGone = (serviceId: string) =>
  readServiceDeletedAt(serviceId).pipe(
    Effect.map((service) => (service.deletedAt == null ? ("found" as const) : ("gone" as const))),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed("gone" as const)),
  );

// A Volume carries its host Service's id; grouping it must set canvasGroupRefs, not move the Service.
inPartition(
  "groups a Volume, not its host Service, and ungroups it",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const grouped = yield* stack.deploy(volumeGroupProgram("grouped"));
      const projectId = grouped.project.projectId;
      const environmentId = grouped.environment.environmentId;
      const volumeId = grouped.data.volumeId;
      const first = grouped.backend!;
      expect({
        serviceIds: first.serviceIds,
        volumeIds: first.volumeIds,
        serviceGroup: (yield* readService(grouped.api.serviceId))?.groupId ?? null,
        volumeGroup: yield* canvasGroupOf(environmentId, projectId, volumeId),
      }).toEqual({
        serviceIds: [],
        volumeIds: [volumeId],
        serviceGroup: null,
        volumeGroup: first.groupId,
      });

      const removed = yield* stack.deploy(volumeGroupProgram("removed"));
      expect({
        volumeId: removed.data.volumeId,
        volumeGroup: yield* canvasGroupOf(environmentId, projectId, volumeId),
        group: yield* waitUntilGroupGone(projectId, environmentId, first.groupId, first.name),
      }).toEqual({ volumeId, volumeGroup: undefined, group: "gone" });

      const regrouped = (yield* stack.deploy(volumeGroupProgram("grouped"))).backend!;
      expect(yield* canvasGroupOf(environmentId, projectId, volumeId)).toEqual(regrouped.groupId);

      const host = yield* stack.deploy(volumeGroupProgram("host"));
      expect({
        volumeIds: host.backend!.volumeIds,
        volumeGroup: yield* canvasGroupOf(environmentId, projectId, volumeId),
        serviceGroup: (yield* readService(host.api.serviceId))?.groupId ?? null,
        volumeService: host.data.serviceId,
      }).toEqual({
        volumeIds: [],
        volumeGroup: undefined,
        serviceGroup: regrouped.groupId,
        volumeService: host.api.serviceId,
      });

      yield* stack.destroy();
      expect({
        volume: yield* waitUntilVolumeGone(host.data.volumeInstanceId),
        service: yield* serviceGone(host.api.serviceId),
        group: yield* waitUntilGroupGone(
          projectId,
          environmentId,
          regrouped.groupId,
          regrouped.name,
        ),
      }).toEqual({ volume: "gone", service: "gone", group: "gone" });
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:group",
      "provider:railway:service",
      "provider:railway:volume",
      "live",
    ],
    timeout: 360_000,
  },
);

inPartition(
  "a Group deleted outside alchemy reads missing and a forced redeploy makes a new one",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = Effect.gen(function* () {
        const { project, environment } = yield* sharedPartition;
        const backend = yield* Railway.Group("Backend", { project, environment, resources: [] });
        return { backend };
      });
      const created = yield* stack.deploy(program);
      const { projectId, groupId } = created.backend;

      yield* deleteSiblingGroup(projectId, groupId);
      const detected = yield* Drift.detect(stack).pipe(Effect.provide(stack.state));
      expect(detected.resources.Backend?.action).toEqual("missing");

      const redeployed = yield* stack.deploy(program, { force: true });
      expect(redeployed.backend.groupId).not.toEqual(groupId);
      expect(yield* readGroupIds(projectId)).toContain(redeployed.backend.groupId);

      yield* stack.destroy();
      expect(
        yield* waitUntilGroupGone(
          projectId,
          redeployed.backend.environmentId,
          redeployed.backend.groupId,
          redeployed.backend.name,
        ),
      ).toEqual("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:group",
      "provider:railway:projectenvironment",
      "live",
    ],
    timeout: 360_000,
  },
);

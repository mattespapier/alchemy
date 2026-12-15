import { randomBytes } from "node:crypto";
import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import { adopt } from "alchemy/AdoptPolicy";
import * as Provider from "alchemy/Provider";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import { testName } from "../names.ts";
import { readBackupKinds, readTemplateId } from "./databaseQueries.ts";
import { expectSettled } from "./expectSettled.ts";
import { expectFound } from "./lookup.ts";
import { partitionLeftovers, readPartitionContents } from "./partitionLeftovers.ts";
import { environmentCreate, makeRailwayPartitionTest } from "./railwayTest.ts";
import { expectSealedRow, forgetRow, writeLegacyRow } from "./redactedState.ts";
import { placedRegions } from "./regionPlacement.ts";
import {
  deleteService,
  readPrivateDomain,
  readService,
  readServiceInstance,
  waitUntilGone,
} from "./serviceQueries.ts";
import { suitePartition } from "./suiteProject.ts";
import { readVolumeInstance } from "./volumeQueries.ts";
import { waitUntilVolumeGone } from "./waitUntilVolumeGone.ts";

const {
  test,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest({ providers: Railway.providers() }, "Redis", { ownProject: true });

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const REDIS_VALUE = "alchemy-railway-redis";

const redisCommand = (
  uri: Redacted.Redacted<string> | string,
  command: string,
  args: string[] = [],
) =>
  Railway.runRedisCommand(typeof uri === "string" ? uri : Redacted.value(uri), command, args).pipe(
    Effect.timeout("5 seconds"),
  );

// A fresh proxy takes a few seconds to route.
const redisCommandSoon = (
  uri: Redacted.Redacted<string> | string,
  command: string,
  args: string[] = [],
) =>
  redisCommand(uri, command, args).pipe(
    Effect.retry({ schedule: Schedule.spaced("5 seconds"), times: 12 }),
  );

const readServiceTemplate = Query.fn((id: string) => {
  const service = RailwayApi.service({ id });
  return { templateId: service.templateId };
});

interface ConfigService {
  readonly isDeleted?: boolean | null;
  readonly parentServiceId?: string | null;
  readonly clusterRole?: string | null;
  readonly volumeMounts?: Record<string, unknown> | null;
}

/** The services Railway parents to `rootId`, with their role and the volumes they mount. */
const clusterMembers = (environmentId: string, projectId: string, rootId: string) =>
  readPartitionContents(environmentId, projectId).pipe(
    Effect.map(({ config }) =>
      Object.entries(
        (config as { services?: Record<string, ConfigService | null> } | null)?.services ?? {},
      )
        .filter(([, service]) => service?.isDeleted !== true && service?.parentServiceId === rootId)
        .map(([id, service]) => ({
          id,
          role: service?.clusterRole ?? undefined,
          volumeIds: Object.keys(service?.volumeMounts ?? {}),
        })),
    ),
  );

/** What the Partition still lists among `ids`, as `kind id` rows. */
const leftoversOf = (environmentId: string, projectId: string, ids: ReadonlyArray<string>) =>
  readPartitionContents(environmentId, projectId).pipe(
    Effect.map((contents) =>
      partitionLeftovers(contents).filter((row) => ids.some((id) => row.endsWith(` ${id}`))),
    ),
  );

inPartition(
  "deploys Railway's Redis template, logs in publicly, rotates password, renames, lists and deletes",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (props?: { name?: string; passwordRotation?: number }) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const cache = yield* Railway.Redis("Cache", {
            project,
            environment,
            name: props?.name,
            passwordRotation: props?.passwordRotation,
            public: true,
          });
          return { project, environment, cache };
        });
      const created = yield* stack.deploy(program());
      yield* expectSettled(stack, program());
      yield* expectFound(
        Railway.Redis.lookup({
          projectId: created.cache.projectId,
          environmentId: created.cache.environmentId,
          serviceId: created.cache.serviceId,
        }),
        created.cache,
      );

      const template = yield* readTemplateId("redis");
      expect((yield* readServiceTemplate(created.cache.serviceId)).templateId).toEqual(template.id);

      expect(String(yield* redisCommandSoon(created.cache.publicConnectionUri, "PING"))).toContain(
        "PONG",
      );
      yield* redisCommand(created.cache.publicConnectionUri, "SET", ["marker", REDIS_VALUE]);
      expect(yield* redisCommand(created.cache.publicConnectionUri, "GET", ["marker"])).toEqual(
        REDIS_VALUE,
      );

      // The private URI is unreachable from here; its host is the service's private domain,
      // and its password is the one that just logged in.
      const privateUri = new URL(Redacted.value(created.cache.connectionUri));
      const publicUri = new URL(Redacted.value(created.cache.publicConnectionUri));
      expect({ host: privateUri.hostname, password: privateUri.password }).toEqual({
        host: yield* readPrivateDomain(
          created.cache.projectId,
          created.cache.environmentId,
          created.cache.serviceId,
        ),
        password: publicUri.password,
      });

      const provider = yield* Provider.findProvider(Railway.Redis);
      const listed = (yield* provider.list()).find(
        (row) => row.serviceId === created.cache.serviceId,
      );
      expect(listed?.name).toEqual(created.cache.name);

      const initialPassword = decodeURIComponent(publicUri.password);
      expect(initialPassword.length).toBeGreaterThan(0);
      yield* expectSealedRow(stack, "Cache", initialPassword);
      yield* writeLegacyRow(stack, "Cache", initialPassword, [
        "connectionUri",
        "publicConnectionUri",
      ]);
      expect((yield* stack.plan(program())).resources.Cache?.action).toEqual("update");

      const rotated = yield* stack.deploy(program({ passwordRotation: 1 }));
      const rotatedPassword = decodeURIComponent(
        new URL(Redacted.value(rotated.cache.publicConnectionUri)).password,
      );
      expect(rotatedPassword.length).toBeGreaterThan(0);
      yield* expectSealedRow(stack, "Cache", rotatedPassword);
      expect(String(yield* redisCommandSoon(rotated.cache.publicConnectionUri, "PING"))).toContain(
        "PONG",
      );
      expect(yield* redisCommandSoon(rotated.cache.publicConnectionUri, "GET", ["marker"])).toEqual(
        REDIS_VALUE,
      );
      // Railway's redeploy after the rotation can leave the proxy unanswering for a few seconds.
      const refused = yield* Effect.flip(
        redisCommand(created.cache.publicConnectionUri, "PING").pipe(
          Effect.retry({
            while: (error) => error._tag === "TimeoutError",
            schedule: Schedule.spaced("3 seconds"),
            times: 8,
          }),
        ),
      );
      expect(refused).toMatchObject({ _tag: "Redis.CommandError" });

      const nextName =
        created.cache.name.slice(0, -1) + (created.cache.name.endsWith("z") ? "y" : "z");
      const renamedProgram = program({ name: nextName, passwordRotation: 1 });
      const renamed = yield* stack.deploy(renamedProgram);
      expect(renamed.cache.serviceId).toEqual(created.cache.serviceId);
      expect((yield* readService(renamed.cache.serviceId)).name).toEqual(nextName);
      expect(yield* redisCommandSoon(renamed.cache.publicConnectionUri, "GET", ["marker"])).toEqual(
        REDIS_VALUE,
      );
      yield* expectSealedRow(stack, "Cache", rotatedPassword);

      yield* forgetRow(stack, "Cache");
      const adopted = yield* stack.deploy(renamedProgram);
      expect(adopted.cache.serviceId).toEqual(created.cache.serviceId);
      expect(adopted.cache.volumeId).toEqual(created.cache.volumeId);
      yield* expectSealedRow(stack, "Cache", rotatedPassword);
      expect((yield* stack.plan(renamedProgram)).resources.Cache?.action).toEqual("noop");

      const ids = [created.cache.serviceId, created.cache.volumeId];
      yield* stack.destroy();
      expect(yield* waitUntilGone(created.cache.serviceId)).toEqual("gone");
      expect(yield* leftoversOf(created.cache.environmentId, created.cache.projectId, ids)).toEqual(
        [],
      );
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:redis",
      "provider:railway:tcpproxy",
      "live",
    ],
    timeout: 420_000,
  },
);

inPartition.skipIf(!!process.env.FAST)(
  "backups set Railway's schedules and volumeSizeMB grows the volume but never shrinks it",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (props: Pick<Railway.RedisProps, "backups" | "volumeSizeMB">) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const cache = yield* Railway.Redis("Extras", { project, environment, ...props });
          return { cache };
        });
      const created = yield* stack.deploy(program({ backups: ["daily", "weekly"] }));
      expect([...(yield* readBackupKinds(created.cache.volumeInstanceId))].sort()).toEqual([
        "DAILY",
        "WEEKLY",
      ]);

      const cleared = yield* stack.deploy(program({ backups: [] }));
      expect(yield* readBackupKinds(cleared.cache.volumeInstanceId)).toEqual([]);

      const before = (yield* readVolumeInstance(created.cache.volumeInstanceId)).sizeMB;
      const grown = yield* stack.deploy(program({ backups: [], volumeSizeMB: before + 1024 }));
      expect((yield* readVolumeInstance(grown.cache.volumeInstanceId)).sizeMB).toEqual(
        before + 1024,
      );

      const shrink = yield* Effect.flip(
        stack.deploy(program({ backups: [], volumeSizeMB: before })),
      );
      expect(shrink).toMatchObject({ _tag: "Railway.RedisVolumeSizeCannotShrink" });
      expect((yield* readVolumeInstance(grown.cache.volumeInstanceId)).sizeMB).toEqual(
        before + 1024,
      );

      yield* stack.destroy();
      expect(yield* waitUntilGone(created.cache.serviceId)).toEqual("gone");
      expect(
        yield* leftoversOf(created.cache.environmentId, created.cache.projectId, [
          created.cache.serviceId,
          created.cache.volumeId,
        ]),
      ).toEqual([]);
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: ["provider:railway", "provider:railway:redis", "live"],
    timeout: 420_000,
  },
);

// Slow: a convert and a revert each redeploy the cluster.
inPartition.skipIf(!!process.env.FAST)(
  "highAvailability converts with the data, and removing it reverts and deletes the members",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (highAvailability: Railway.RedisProps["highAvailability"]) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const cache = yield* Railway.Redis("Ha", {
            project,
            environment,
            public: true,
            highAvailability,
          });
          return { cache };
        });
      const standalone = yield* stack.deploy(program(undefined));
      yield* redisCommandSoon(standalone.cache.publicConnectionUri, "SET", ["marker", REDIS_VALUE]);

      const converted = yield* stack.deploy(program({ replicas: 2, proxies: 1 }));
      expect(converted.cache.serviceId).toEqual(standalone.cache.serviceId);
      expect(
        yield* redisCommandSoon(converted.cache.publicConnectionUri, "GET", ["marker"]),
      ).toEqual(REDIS_VALUE);
      const members = yield* clusterMembers(
        converted.cache.environmentId,
        converted.cache.projectId,
        converted.cache.serviceId,
      );
      expect({
        proxies: members.filter((member) => member.role === "edge").length,
        replicas: members.some((member) => member.role === "replica"),
      }).toEqual({ proxies: 1, replicas: true });
      const memberNames = yield* Effect.forEach(members, (member) =>
        readService(member.id).pipe(Effect.map((service) => service.name)),
      );
      expect(new Set(memberNames).size).toEqual(memberNames.length);
      const memberIds = members.map((member) => member.id);
      const volumeIds = members.flatMap((member) => member.volumeIds);

      const replicasChanged = yield* Effect.flip(
        stack.deploy(program({ replicas: 4, proxies: 1 })),
      );
      expect(replicasChanged).toMatchObject({
        _tag: "Railway.RedisHighAvailabilityReplicasImmutable",
      });

      const ha = converted.cache.highAvailability;
      expect(ha).toBeDefined();
      const keepHaPlan = yield* stack.plan(program({ replicas: 2, proxies: 2 }));
      expect(keepHaPlan.resources.Ha?.action).toEqual("update");
      if (keepHaPlan.resources.Ha?.action === "update") {
        expect(keepHaPlan.resources.Ha.deletes).toBeUndefined();
      }
      const offHaPlan = yield* stack.plan(program(undefined));
      expect(offHaPlan.resources.Ha).toMatchObject({
        action: "update",
        deletes: [
          { name: ha!.proxyServiceId, type: "Railway.Service" },
          ...ha!.replicaServiceIds.map((id) => ({ name: id, type: "Railway.Service" })),
          ...ha!.volumeIds.map((id) => ({ name: id, type: "Railway.Volume" })),
        ],
      });

      const reverted = yield* stack.deploy(program(undefined));
      expect(reverted.cache.serviceId).toEqual(standalone.cache.serviceId);
      expect(
        yield* redisCommandSoon(reverted.cache.publicConnectionUri, "GET", ["marker"]),
      ).toEqual(REDIS_VALUE);
      expect(
        yield* clusterMembers(
          reverted.cache.environmentId,
          reverted.cache.projectId,
          reverted.cache.serviceId,
        ),
      ).toEqual([]);
      expect(
        yield* leftoversOf(reverted.cache.environmentId, reverted.cache.projectId, [
          ...memberIds,
          ...volumeIds,
        ]),
      ).toEqual([]);

      yield* stack.destroy();
      expect(yield* waitUntilGone(standalone.cache.serviceId)).toEqual("gone");
      expect(yield* waitUntilVolumeGone(standalone.cache.volumeInstanceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:redis",
      "provider:railway:tcpproxy",
      "live",
    ],
    // Covers HA conversion, replica boot, revert, and cleanup deploys.
    timeout: 1_200_000,
  },
);

const createImageService = Query.fn(
  (input: {
    projectId: string;
    environmentId: string;
    name: string;
    variables: Record<string, string>;
  }) => ({
    id: RailwayApi.serviceCreate({
      input: { ...input, variables: Redacted.make(input.variables), source: { image: "redis:7" } },
    }).id,
  }),
);

inPartition(
  "a Redis an earlier alchemy Railway.Redis created is refused and left as it was",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { project, environment } = yield* sharedPartition;
      const name = testName("redis-earlier");
      const password = randomBytes(16).toString("hex");

      const old = yield* createImageService({
        projectId: project.projectId,
        environmentId: environment.environmentId,
        name,
        variables: { REDISPASSWORD: password },
      });
      yield* Effect.gen(function* () {
        const refused = yield* Effect.flip(
          stack.deploy(
            Effect.gen(function* () {
              const cache = yield* Railway.Redis("Earlier", { project, environment, name }).pipe(
                adopt(true),
              );
              return { cache };
            }),
          ),
        );
        expect(refused).toMatchObject({ _tag: "Railway.RedisTemplateMismatch", serviceId: old.id });
        const service = yield* readService(old.id);
        expect({
          id: service.id,
          deleted: service.deletedAt != null,
          image: (yield* readServiceInstance(environment.environmentId, old.id)).source?.image,
        }).toEqual({ id: old.id, deleted: false, image: "redis:7" });

        yield* stack.destroy();
      }).pipe(Effect.ensuring(deleteService(old.id).pipe(Effect.ignore)));
      expect(yield* waitUntilGone(old.id)).toEqual("gone");
      expect(yield* leftoversOf(environment.environmentId, project.projectId, [old.id])).toEqual(
        [],
      );
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: ["provider:railway", "provider:railway:redis", "live"],
    timeout: 240_000,
  },
);

test.provider(
  "place redis in a region and move it",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (
        region: string,
        placement: "partition" | "primary" | "omitted" = "partition",
      ) =>
        Effect.gen(function* () {
          const { project, environment } = yield* suitePartition;
          const cache = yield* Railway.Redis("Region", {
            project,
            ...(placement === "partition"
              ? { environment }
              : placement === "primary"
                ? { environment: project }
                : {}),
            region,
          });
          return { cache };
        });

      const region = "europe-west4-drams3a";
      const created = yield* stack.deploy(program(region));
      expect(created.cache.region).toEqual(region);
      expect(yield* placedRegions(created.cache)).toEqual([region]);

      const explicit = yield* stack.plan(program(region, "primary"));
      const fallback = yield* stack.plan(program(region, "omitted"));
      expect({
        explicit: explicit.resources.Region?.action,
        fallback: fallback.resources.Region?.action,
      }).toEqual({ explicit: "replace", fallback: "replace" });

      const moved = "us-west2";
      const updated = yield* stack.deploy(program(moved));
      expect(updated.cache.serviceId).toEqual(created.cache.serviceId);
      expect(updated.cache.region).toEqual(moved);
      expect(yield* placedRegions(updated.cache)).toEqual([moved]);
      yield* expectSettled(stack, program(moved));

      yield* stack.destroy();
      expect(yield* waitUntilGone(created.cache.serviceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:redis",
      "live",
    ],
    timeout: 600_000,
  },
);

const moveProgram = (target: "partition" | "created") =>
  Effect.gen(function* () {
    const { project, environment: partition } = yield* sharedPartition;
    const created =
      target === "created" ? yield* Railway.Environment("MovedTo", { project }) : undefined;
    const cache = yield* Railway.Redis("Moved", { project, environment: created ?? partition });
    return { created, cache };
  });

inPartition(
  "a Redis moved to an environment created in the same deploy leaves the old environment",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const staged = yield* stack.deploy(moveProgram("partition"));
      const moved = yield* stack.deploy(moveProgram("created"));
      expect(moved.cache.environmentId).toEqual(moved.created?.environmentId);
      const instance = yield* readServiceInstance(moved.cache.environmentId, moved.cache.serviceId);
      expect(instance.serviceId).toEqual(moved.cache.serviceId);
      expect(yield* waitUntilGone(staged.cache.serviceId)).toEqual("gone");

      yield* stack.destroy();
      expect(yield* waitUntilGone(moved.cache.serviceId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:redis",
      "live",
    ],
    timeout: 300_000,
    exclusive: environmentCreate,
  },
);

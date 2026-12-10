import * as Railway from "@alchemy.run/railway";
import { Query } from "@distilled.cloud/core/query";
import {
  Railway as RailwayApi,
  type SandboxCheckpoint as RailwaySandboxCheckpoint,
} from "@distilled.cloud/railway";
import * as Effect from "effect/Effect";
import type { RailwayPartitionTestApi } from "./railwayTest.ts";

export const checkpointPrograms = (sharedPartition: RailwayPartitionTestApi["partition"]) => {
  const Base = Effect.gen(function* () {
    const { environment } = yield* sharedPartition;
    const box = yield* Railway.Sandbox("Source", { environment, idleTimeoutMinutes: 5 });
    return { environment, box };
  });

  const Snapshot = (name?: string, restore = false) =>
    Effect.gen(function* () {
      const { environment, box } = yield* Base;
      const checkpoint = yield* Railway.SandboxCheckpoint("Snapshot", { sandbox: box, name });
      const restored = restore
        ? yield* Railway.Sandbox("Restored", {
            environment,
            idleTimeoutMinutes: 5,
            template: { name: checkpoint.key },
          })
        : undefined;
      return { environment, box, checkpoint, restored };
    });

  return { Base, Snapshot };
};

export const listLive = Query.fn((environmentId: string) =>
  RailwayApi.sandboxCheckpoints({ environmentId }).pipe(
    Query.map((checkpoint) => ({
      id: checkpoint.id,
      key: checkpoint.key,
      createdAt: checkpoint.createdAt,
      environmentId: checkpoint.environmentId,
    })),
  ),
);

const checkpointFields = <E>(checkpoint: Query<RailwaySandboxCheckpoint, E>) => ({
  id: checkpoint.id,
  key: checkpoint.key,
  createdAt: checkpoint.createdAt,
});

export const renameSandboxCheckpoint = Query.fn(
  (input: { environmentId: string; id: string; name: string }) =>
    checkpointFields(RailwayApi.sandboxCheckpointRename(input)),
);

export const createSandboxCheckpoint = Query.fn(
  (input: { environmentId: string; sandboxId: string; name: string }) =>
    checkpointFields(RailwayApi.sandboxCheckpointCreate(input)),
);

export const deleteSandboxCheckpoint = Query.fn((input: { environmentId: string; id: string }) =>
  RailwayApi.sandboxCheckpointDelete(input),
);

import { OwnedBySomeoneElse, unownedUnlessPrevious } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Output from "alchemy/Output";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Effect from "effect/Effect";
import {
  waitUntilDeleted,
  idPending,
  environmentIdOf,
  idOf,
  sandboxCheckpointCreate,
  sandboxCheckpointDelete,
  sandboxCheckpointRename,
  sandboxCheckpoints,
  type CloudCheckpoint,
} from "./GraphQL.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { createRailwayName } from "./Metadata.ts";
import { listInOwnedProjects } from "./Project.ts";
import type { Providers } from "./Providers.ts";
import type { SandboxIdentity } from "./Sandbox.ts";

export interface SandboxCheckpointProps {
  /**
   * Running sandbox to capture. Accepts a Railway.Sandbox or a
   * `{ sandboxId, environmentId }` identity. Changing either ID replaces
   * the checkpoint; the old checkpoint is deleted first when reusing its name.
   */
  sandbox: SandboxIdentity;
  /**
   * Checkpoint name, unique within the environment. Defaults to an
   * instance-specific physical name. Changing it renames the existing
   * snapshot without capturing the source again. Removing it restores
   * the generated name.
   */
  name?: string;
}

export type SandboxCheckpoint = Resource<
  "Railway.SandboxCheckpoint",
  SandboxCheckpointProps,
  {
    /** Railway checkpoint ID. May change when the checkpoint is renamed. */
    sandboxCheckpointId: string;
    /** Environment that stores the snapshot. */
    environmentId: string;
    /** Source sandbox ID, or undefined for checkpoints discovered by listing. */
    sandboxId: string | undefined;
    /** Checkpoint name, usable as Sandbox's `template.name`. */
    name: string;
    /** Railway checkpoint key, identical to the checkpoint name. */
    key: string;
    /** RFC3339 capture timestamp; also distinguishes recaptures under the same ID. */
    createdAt: string;
  },
  never,
  Providers
>;

/**
 * A managed, named snapshot of a running Railway sandbox's disk. Capture is
 * synchronous: the checkpoint is bootable when deployment completes. Files
 * survive restoration, but running processes and memory do not.
 *
 * The snapshot is captured once, not on every deploy. Changing the source
 * replaces it; changing the name renames it. Existing explicit names require
 * adoption. Persisted ID and capture time protect against deleting or
 * overwriting a different capture that later occupies the same name.
 * Interrupted renames are recovered from the persisted attempted name and
 * original capture time. Recovery never searches arbitrary names by timestamp;
 * losing either piece of evidence requires explicit operator recovery.
 * Railway exposes no conditional mutations, so concurrent external writers
 * must not mutate the same checkpoint while Alchemy is reconciling it.
 *
 * ### Capture a sandbox
 * **Example:** Managed snapshot
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const box = yield* Railway.Sandbox("Box", { environment: site });
 * const checkpoint = yield* Railway.SandboxCheckpoint("Prepared", {
 *   sandbox: box,
 * });
 * ```
 *
 * ### Restore a checkpoint
 * **Example:** Boot an independent sandbox
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const box = yield* Railway.Sandbox("Box", { environment: site });
 * const checkpoint = yield* Railway.SandboxCheckpoint("Prepared", { sandbox: box });
 * const restored = yield* Railway.Sandbox("Restored", {
 *   environment: site,
 *   template: { name: checkpoint.key },
 * });
 * ```
 *
 * ### Adopt an existing checkpoint
 * **Example:** Manage a named snapshot without recapturing it
 * ```typescript
 * import * as Alchemy from "alchemy";
 * const site = yield* Railway.Project("Site");
 * const box = yield* Railway.Sandbox("Box", { environment: site });
 * const checkpoint = yield* Railway.SandboxCheckpoint("Prepared", {
 *   sandbox: box,
 *   name: "after-deps",
 * }).pipe(Alchemy.AdoptPolicy.adopt(true));
 * ```
 *
 * ### Railway Infrastructure as Code ownership <!-- api-prose -->
 * Alchemy claims the checkpoint at `sandboxCheckpoint.<sandboxCheckpointId>`
 * under this stage's named partial, `alchemy-<stack>-<stage>-<hash>`, and moves
 * the claim when a rename changes the id. An existing checkpoint under another
 * partial's claim is taken over only with `--adopt`. Destroy releases the claim.
 *
 * @see https://docs.railway.com/sandboxes#checkpoints
 *
 * @resource
 * @product Sandbox
 */
export const SandboxCheckpoint = Resource<SandboxCheckpoint>("Railway.SandboxCheckpoint");

const toAttrs = (
  checkpoint: CloudCheckpoint,
  sandboxId?: string,
): SandboxCheckpoint["Attributes"] => ({
  sandboxCheckpointId: checkpoint.id,
  environmentId: checkpoint.environmentId,
  sandboxId,
  name: checkpoint.key,
  key: checkpoint.key,
  createdAt: checkpoint.createdAt,
});

const sameCapture = (checkpoint: CloudCheckpoint, output: SandboxCheckpoint["Attributes"]) =>
  checkpoint.id === output.sandboxCheckpointId && checkpoint.createdAt === output.createdAt;

const findRecordedCheckpoint = Effect.fn(function* (
  id: string,
  props: SandboxCheckpointProps | undefined,
  output: SandboxCheckpoint["Attributes"],
  items: readonly CloudCheckpoint[],
) {
  const byId = items.find((item) => item.id === output.sandboxCheckpointId);
  if (byId !== undefined) return byId;
  if (
    props?.sandbox?.environmentId !== output.environmentId ||
    props?.sandbox?.sandboxId !== output.sandboxId
  ) {
    return undefined;
  }
  // Updating rows retain attempted props alongside the pre-rename attributes.
  const attemptedName = props?.name ?? (yield* createRailwayName(id));
  return items.find((item) => item.key === attemptedName);
});

const conflict = (id: string, name: string) =>
  new OwnedBySomeoneElse({
    message: `Sandbox checkpoint ${name} belongs to another capture; adopt it explicitly or choose a different name`,
    resourceType: "Railway.SandboxCheckpoint",
    logicalId: id,
    physicalName: name,
  });

const observeUnrecordedCheckpoint = Effect.fn(function* (input: {
  id: string;
  props: SandboxCheckpointProps | undefined;
  previous?: SandboxCheckpoint["Attributes"];
}) {
  const environmentId = input.props?.sandbox?.environmentId;
  if (environmentId === undefined) return undefined;
  const items = yield* sandboxCheckpoints(environmentId);
  const generatedName = yield* createRailwayName(input.id);
  const name = input.props?.name ?? generatedName;
  const found = items.find((item) => item.key === name);
  if (found === undefined) return undefined;
  const attrs = toAttrs(found, input.props?.sandbox?.sandboxId);
  const judged = yield* ownership.judgeFound(
    { kind: "sandboxCheckpoint", environmentId, name: found.key, id: found.id },
    attrs,
  );
  if (judged !== undefined) return judged;
  if (found.key === generatedName) return attrs;
  // A delete-first replacement that keeps its name finds the generation it replaces.
  return unownedUnlessPrevious(
    attrs,
    input.previous !== undefined && input.previous.createdAt === found.createdAt
      ? input.previous
      : undefined,
    "sandboxCheckpointId",
  );
});

export const SandboxCheckpointProvider = () =>
  Provider.succeed(SandboxCheckpoint, {
    stables: ["environmentId", "sandboxId"],
    nuke: { dependsOn: ["Railway.Project", "Railway.Environment"] },

    diff: Effect.fn(function* ({ news, output }) {
      if (news === undefined || output === undefined) return;
      if (Output.isExpr(news) || !("sandbox" in news)) {
        return { action: "replace" as const, deleteFirst: true };
      }
      const sandbox = news.sandbox;
      const name = "name" in news ? news.name : undefined;
      const nextSandboxId = idOf(sandbox, "sandboxId");
      const nextEnvId = environmentIdOf(sandbox);
      const sandboxChanged =
        (nextSandboxId !== undefined && nextSandboxId !== output.sandboxId) ||
        (nextEnvId !== undefined && nextEnvId !== output.environmentId);
      if (
        idPending(sandbox, "sandboxId") ||
        idPending(sandbox, "environmentId") ||
        sandboxChanged
      ) {
        const sameOrPendingEnv =
          idPending(sandbox, "environmentId") || nextEnvId === output.environmentId;
        const sameOrPendingName =
          name !== undefined && (!isResolved(name) || (name.length > 0 && name === output.name));
        return {
          action: "replace" as const,
          deleteFirst: sameOrPendingEnv && sameOrPendingName,
        };
      }
    }),

    read: Effect.fn(function* ({ id, olds, output, previous }) {
      const environmentId = output?.environmentId ?? olds?.sandbox?.environmentId;
      if (environmentId === undefined) return;
      if (output !== undefined) {
        const items = yield* sandboxCheckpoints(environmentId);
        const found = yield* findRecordedCheckpoint(id, olds, output, items);
        if (found === undefined) return;
        if (found.createdAt !== output.createdAt) {
          return yield* conflict(id, found.key);
        }
        return toAttrs(found, output.sandboxId);
      }
      return yield* observeUnrecordedCheckpoint({ id, props: olds, previous });
    }),

    list: () =>
      listInOwnedProjects("sandboxCheckpoint", ({ environmentIds, owns }) =>
        Effect.forEach(environmentIds, (environmentId) =>
          sandboxCheckpoints(environmentId).pipe(
            Effect.map((items) =>
              items
                .filter((item) =>
                  owns("sandboxCheckpoint", { id: item.id, name: item.key }, environmentId),
                )
                .map((item) => toAttrs(item)),
            ),
          ),
        ).pipe(Effect.map((nested) => nested.flat())),
      ),

    reconcile: Effect.fn(function* ({ id, fqn, news, olds, output }) {
      const { sandboxId, environmentId } = news.sandbox;
      const generatedName = yield* createRailwayName(id);
      const name = news.name ?? generatedName;
      const adopt = yield* ownership.resolveAdopt(fqn);
      const items = yield* sandboxCheckpoints(environmentId);
      let found = output
        ? items.find((item) => item.id === output.sandboxCheckpointId)
        : items.find((item) => item.key === name);
      if (
        found !== undefined &&
        (output ? !sameCapture(found, output) : found.key !== generatedName && !adopt)
      ) {
        return yield* conflict(id, found.key);
      }
      const target = items.find((item) => item.key === name);
      if (target !== undefined && target.id !== found?.id) {
        // Rename can succeed before state persistence; capture time survives it.
        if (output !== undefined && found === undefined && target.createdAt === output.createdAt) {
          found = target;
        } else {
          return yield* conflict(id, name);
        }
      }
      const owned = {
        kind: "sandboxCheckpoint",
        environmentId,
        creator: { fqn },
      } as const;
      const reconcile = { output, olds };
      let current: CloudCheckpoint;
      if (found === undefined) {
        current = yield* sandboxCheckpointCreate({ environmentId, sandboxId, name });
      } else if (found.key !== name) {
        yield* ownership.beforeRename({ ...owned, name: found.key, id: found.id }, reconcile);
        current = yield* sandboxCheckpointRename({ environmentId, id: found.id, name });
      } else {
        current = found;
      }
      if (output === undefined || output.sandboxCheckpointId === current.id) {
        yield* ownership.beforeCreate({ ...owned, name: current.key, id: current.id }, reconcile);
      } else {
        yield* ownership.afterCreate(
          { ...owned, name: current.key, id: output.sandboxCheckpointId },
          current.id,
          reconcile,
        );
      }
      return toAttrs(current, sandboxId);
    }),

    delete: Effect.fn(function* ({ id, olds, output, force }) {
      const owned = {
        kind: "sandboxCheckpoint",
        environmentId: output.environmentId,
        name: output.name,
        id: output.sandboxCheckpointId,
      } as const;
      yield* ownership.beforeDelete(owned, { force });
      const items = yield* sandboxCheckpoints(output.environmentId);
      const current = yield* findRecordedCheckpoint(id, olds, output, items);
      if (current === undefined || current.createdAt !== output.createdAt) {
        return yield* ownership.afterDelete(owned, { force });
      }
      if (current.id !== output.sandboxCheckpointId) {
        yield* ownership.beforeDelete({ ...owned, id: current.id }, { force });
      }
      yield* sandboxCheckpointDelete({ environmentId: output.environmentId, id: current.id });
      yield* waitUntilDeleted(
        "SandboxCheckpoint",
        current.id,
        sandboxCheckpoints(output.environmentId).pipe(
          Effect.map(
            (rows) =>
              !rows.some((item) => item.id === current.id && item.createdAt === current.createdAt),
          ),
        ),
        10,
      );
      yield* ownership.afterDelete(owned, {
        alongside: current.id !== output.sandboxCheckpointId ? [{ ...owned, id: current.id }] : [],
        force,
      });
    }),
  });

import * as Railway from "@alchemy.run/railway";
import { assert, expect } from "@alchemy.run/test";
import * as Test from "@alchemy.run/test/Alchemy";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi, type UsageLimitSetInput } from "@distilled.cloud/railway";
import { adopt } from "alchemy/AdoptPolicy";
import * as Nuke from "alchemy/Nuke";
import * as Provider from "alchemy/Provider";
import * as Effect from "effect/Effect";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import { railwayApi } from "./limit.ts";

const { test } = Test.make({ limit: railwayApi, providers: Railway.providers() });

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const SOFT_V1 = 100_000;
const SOFT_V2 = 100_001;

const readUsageLimit = Query.fn((workspaceId: string) => {
  const customer = RailwayApi.workspace({ workspaceId }).customer;
  return {
    customer: {
      id: customer.id,
      usageLimit: customer.usageLimit.pipe(
        Query.map((limit) => ({
          id: limit.id,
          softLimit: limit.softLimit,
          hardLimit: limit.hardLimit,
        })),
      ),
    },
  };
});

const setUsageLimit = Query.fn((input: UsageLimitSetInput) => RailwayApi.usageLimitSet({ input }));

// `usageLimitRemove` is idempotent; it declares no not-found error.
const removeUsageLimit = Query.fn((customerId: string) =>
  RailwayApi.usageLimitRemove({ input: { customerId } }),
);

const waitUntilLimitGone = (workspaceId: string, usageLimitId: string) =>
  readUsageLimit(workspaceId).pipe(
    Effect.map((workspace) => {
      const limit = workspace.customer.usageLimit;
      if (limit == null) return "gone" as const;
      return limit.id === usageLimitId ? ("found" as const) : ("gone" as const);
    }),
    Effect.catchTag("RailwayNotFound", () => Effect.succeed("gone" as const)),
    Effect.repeat({
      schedule: Schedule.spaced("1 second"),
      until: (status) => status === "gone",
      times: 10,
    }),
  );

test.provider(
  "usage() returns rows for the current workspace",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const rows = yield* Railway.usage({ measurements: ["CPU_USAGE", "MEMORY_USAGE_GB"] });
      for (const row of rows) {
        expect(row.measurement).toEqual(expect.any(String));
        expect(row.value).toEqual(expect.any(Number));
      }

      const estimated = yield* Railway.estimatedUsage({ measurements: ["CPU_USAGE"] });
      for (const row of estimated) {
        expect(row.measurement).toEqual(expect.any(String));
        expect(row.estimatedValue).toEqual(expect.any(Number));
      }

      yield* stack.destroy();
    }).pipe(logLevel),
  { tags: ["provider:railway", "provider:railway:usage", "live"], timeout: 120_000 },
);

const spendCap = (workspaceId: string, limit: number) =>
  Effect.gen(function* () {
    return yield* Railway.UsageLimit("SpendCap", { workspace: { workspaceId }, limit });
  });

// Soft caps never stop services. A limit the workspace already has is restored however the run ends.
test.provider(
  "our usage limit is created, updated, listed, and removed",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const workspace = yield* Railway.currentWorkspace();
      const before = yield* readUsageLimit(workspace.id);
      const customerId = before.customer.id;
      expect(customerId.length).toBeGreaterThan(0);
      const found = before.customer.usageLimit ?? undefined;

      const restore = Effect.gen(function* () {
        yield* stack.destroy();
        if (found === undefined) {
          yield* removeUsageLimit(customerId);
          const after = yield* readUsageLimit(workspace.id).pipe(
            Effect.map((row) => row.customer.usageLimit ?? undefined),
            Effect.repeat({
              schedule: Schedule.spaced("1 second"),
              until: (limit) => limit === undefined,
              times: 10,
            }),
          );
          expect(after).toBeUndefined();
        } else {
          yield* setUsageLimit({
            customerId,
            softLimitDollars: found.softLimit,
            hardLimitDollars: found.hardLimit,
          });
          const after = (yield* readUsageLimit(workspace.id)).customer.usageLimit ?? undefined;
          expect(
            after === undefined
              ? undefined
              : { softLimit: after.softLimit, hardLimit: after.hardLimit ?? null },
          ).toEqual({ softLimit: found.softLimit, hardLimit: found.hardLimit ?? null });
        }
      }).pipe(Effect.orDie);

      yield* Effect.gen(function* () {
        if (found !== undefined) {
          yield* removeUsageLimit(customerId);
          expect(yield* waitUntilLimitGone(workspace.id, found.id)).toEqual("gone");
        }

        const created = yield* stack.deploy(spendCap(workspace.id, SOFT_V1));
        expect(created.usageLimitId.length).toBeGreaterThan(0);
        expect(created.customerId).toEqual(customerId);
        expect(created.workspaceId).toEqual(workspace.id);
        expect(created.softLimitDollars).toEqual(SOFT_V1);
        expect(created.hardLimitDollars).toBeUndefined();

        const fetched = yield* readUsageLimit(workspace.id);
        expect(fetched.customer.usageLimit?.id).toEqual(created.usageLimitId);
        expect(fetched.customer.usageLimit?.softLimit).toEqual(SOFT_V1);

        const provider = yield* Provider.findProvider(Railway.UsageLimit);
        const listed = yield* provider.list();
        const row = listed.find((item) => item.usageLimitId === created.usageLimitId);
        assert(row !== undefined);
        expect(row.customerId).toEqual(created.customerId);
        expect(row.softLimitDollars).toEqual(SOFT_V1);

        // The workspace has one limit and nothing marks who set it, so nuke must never delete it.
        const context = yield* Effect.context<never>();
        const scan = yield* Nuke.list({
          context,
          mode: "live",
          include: ["Railway.UsageLimit"],
        });
        expect(scan.failures).toEqual([]);
        expect(scan.resources).toEqual([]);

        const updated = yield* stack.deploy(spendCap(workspace.id, SOFT_V2));
        expect(updated.softLimitDollars).toEqual(SOFT_V2);
        expect((yield* readUsageLimit(workspace.id)).customer.usageLimit?.softLimit).toEqual(
          SOFT_V2,
        );

        yield* stack.destroy();
        expect(yield* waitUntilLimitGone(workspace.id, created.usageLimitId)).toEqual("gone");

        yield* setUsageLimit({ customerId, softLimitDollars: SOFT_V1 });
        const refused = yield* Effect.flip(stack.deploy(spendCap(workspace.id, SOFT_V1)));
        expect(refused._tag).toEqual("OwnedBySomeoneElse");

        const adopted = yield* stack.deploy(spendCap(workspace.id, SOFT_V1).pipe(adopt(true)));
        expect(adopted.customerId).toEqual(customerId);
        expect(adopted.softLimitDollars).toEqual(SOFT_V1);

        yield* stack.destroy();
        expect(yield* waitUntilLimitGone(workspace.id, adopted.usageLimitId)).toEqual("gone");
      }).pipe(Effect.ensuring(restore));
    }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:usage", "live"],
    timeout: 120_000,
    exclusive: "railway:usage-limit",
  },
);

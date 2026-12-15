import { randomUUID } from "node:crypto";
import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Provider from "alchemy/Provider";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import type * as HttpClientResponse from "effect/http/HttpClientResponse";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import { testName } from "../names.ts";
import SandboxExecApi, { Box, EXEC_MARKER, Site } from "./fixtures/sandbox-exec-api.ts";
import { environmentCreate, makeRailwayPartitionTest } from "./railwayTest.ts";
import { waitUntilGone } from "./sandboxQueries.ts";
import { waitUntilGone as waitUntilServiceGone } from "./serviceQueries.ts";

const {
  test,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest({ providers: Railway.providers() }, "Sandbox");

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const readSandbox = Query.fn((environmentId: string, id: string) =>
  RailwayApi.sandbox({ environmentId, id }).pipe(
    Query.map((sandbox) => ({
      id: sandbox.id,
      environmentId: sandbox.environmentId,
      status: sandbox.status,
      idleTimeoutMinutes: sandbox.idleTimeoutMinutes,
    })),
  ),
);

const readSandboxDomains = Query.fn((environmentId: string, id: string) =>
  RailwayApi.sandbox({ environmentId, id }).pipe(
    Query.map((sandbox) => ({
      domains: sandbox.domains.pipe(
        Query.map((domain) => ({
          domain: domain.domain,
          port: domain.port,
          prefix: domain.prefix,
        })),
      ),
      networkIsolation: sandbox.networkIsolation,
    })),
  ),
);

const buildTemplate = Query.fn((environmentId: string, instructions: string[]) => {
  const build = RailwayApi.sandboxTemplateBuildMutation({ environmentId, input: { instructions } });
  return { id: build.id, status: build.status };
});

const createSandbox = Query.fn((input: { environmentId: string; idleTimeoutMinutes: number }) => {
  const sandbox = RailwayApi.sandboxCreate({ input });
  return { environmentId: sandbox.environmentId, id: sandbox.id };
});

const destroySandbox = Query.fn((environmentId: string, id: string) => ({
  id: RailwayApi.sandboxDestroy({ environmentId, id }).id,
}));

class NotServing extends Data.TaggedError("NotServing")<{ status: number }> {}

inPartition(
  "create, exec, and destroy a sandbox",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const program = (props: Partial<Railway.SandboxProps> = {}) =>
        Effect.gen(function* () {
          const { project, environment } = yield* sharedPartition;
          const box = yield* Railway.Sandbox("Box", {
            environment,
            idleTimeoutMinutes: 5,
            ...props,
          });
          return { project, environment, box };
        });
      const created = yield* stack.deploy(program());

      expect(created.box.sandboxId).toEqual(expect.any(String));
      expect(created.box.sandboxId.length).toBeGreaterThan(0);
      expect(created.box.environmentId).toEqual(created.environment.environmentId);
      expect(created.box.projectId).toEqual(created.project.projectId);
      expect(created.box.status).toEqual("RUNNING");
      expect(created.box.region).toEqual(expect.any(String));
      expect(created.box.region.length).toBeGreaterThan(0);
      expect(created.box.createdAt).toEqual(expect.any(String));
      expect(created.box.idleTimeoutMinutes).toEqual(5);
      expect(created.box.domains).toEqual([]);

      const fetched = yield* readSandbox(created.box.environmentId, created.box.sandboxId);
      expect(fetched).toEqual({
        id: created.box.sandboxId,
        environmentId: created.box.environmentId,
        status: "RUNNING",
        idleTimeoutMinutes: 5,
      });

      // Railway has no sandbox update, so every create-time option plans a replacement.
      const changes: Record<string, Partial<Railway.SandboxProps>> = {
        region: { region: "us-east4-eqdc4a" },
        idleTimeoutMinutes: { idleTimeoutMinutes: 6 },
        networkIsolation: { networkIsolation: "PRIVATE" },
        template: { template: { name: testName("alchemy-missing-checkpoint") } },
        variables: { variables: { ALCHEMY_SANDBOX_TEST: "changed" } },
        publicDomains: { networkIsolation: "PRIVATE", publicDomains: [{ port: 8080 }] },
        resources: { resources: { cpu: 1 } },
        sourceSandboxId: { sourceSandboxId: created.box.sandboxId },
      };
      const actions: Record<string, string | undefined> = {};
      for (const [prop, change] of Object.entries(changes)) {
        const plan = yield* stack.plan(program(change));
        actions[prop] = plan.resources.Box?.action;
      }
      expect(actions).toEqual(Object.fromEntries(Object.keys(changes).map((p) => [p, "replace"])));

      const executed = yield* Railway.execSandbox({
        sandboxId: created.box.sandboxId,
        environmentId: created.box.environmentId,
        command: "echo hello",
        timeoutSec: 30,
      });
      expect(executed.exitCode).toEqual(0);
      expect(executed.timedOut).toEqual(false);
      expect(executed.stdout).toContain("hello");

      // The stage's claim marks the sandbox as Alchemy's, so nuke is handed it to delete.
      const provider = yield* Provider.findProvider(Railway.Sandbox);
      const listedSandboxes = provider
        .list()
        .pipe(Effect.map((rows) => rows.map((sandbox) => sandbox.sandboxId)));
      expect(yield* listedSandboxes).toContain(created.box.sandboxId);
      // Nuke deletes what list() returns, and nothing marks a person's sandbox as Alchemy's.
      const person = yield* createSandbox({
        environmentId: created.box.environmentId,
        idleTimeoutMinutes: 5,
      });
      const personListed = yield* listedSandboxes.pipe(
        Effect.map((ids) => ids.includes(person.id)),
        Effect.ensuring(destroySandbox(created.box.environmentId, person.id).pipe(Effect.ignore)),
      );
      expect(personListed).toBe(false);
      expect(yield* waitUntilGone(created.box.environmentId, person.id)).toEqual("gone");

      yield* stack.destroy();

      const gone = yield* waitUntilGone(created.box.environmentId, created.box.sandboxId);
      expect(gone).toEqual("gone");
      expect(yield* listedSandboxes).not.toContain(created.box.sandboxId);
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:sandbox",
      "live",
    ],
    timeout: 120_000,
  },
);

inPartition(
  "publishes a domain with custom resources and replaces removed options",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const program = (configured: boolean, reordered = false) =>
        Effect.gen(function* () {
          const { environment } = yield* sharedPartition;
          const box = yield* Railway.Sandbox("Preview", {
            environment,
            idleTimeoutMinutes: 5,
            ...(configured
              ? {
                  networkIsolation: "PRIVATE" as const,
                  publicDomains: reordered
                    ? [{ port: 8081 }, { port: 8080 }]
                    : [{ port: 8080 }, { port: 8081 }],
                  resources: { cpu: 0.5, memoryGB: 1 },
                  variables: reordered
                    ? { ALCHEMY_SANDBOX_ORDER: "second", ALCHEMY_SANDBOX_TEST: "configured" }
                    : { ALCHEMY_SANDBOX_TEST: "configured", ALCHEMY_SANDBOX_ORDER: "second" },
                }
              : {}),
          });
          return { box };
        });
      const { box } = yield* stack.deploy(program(true));
      expect(box.status).toBe("RUNNING");
      expect(box.networkIsolation).toBe("PRIVATE");
      expect(box.domains.map((domain) => domain.port).sort()).toEqual([8080, 8081]);
      const observed = yield* readSandboxDomains(box.environmentId, box.sandboxId);
      expect(observed?.domains).toEqual(box.domains);
      const served = box.domains.find((domain) => domain.port === 8080)!;
      const started = yield* Railway.execSandbox({
        ...box,
        command: `python3 -c 'import os, pathlib, subprocess; root = pathlib.Path("/tmp/alchemy-http"); root.mkdir(exist_ok=True); (root / "index.html").write_text(os.environ["ALCHEMY_SANDBOX_TEST"]); subprocess.Popen(["python3", "-m", "http.server", "8080", "--bind", "0.0.0.0", "--directory", str(root)], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)'`,
        timeoutSec: 30,
      });
      expect(started.exitCode).toBe(0);
      const client = yield* HttpClient.HttpClient;
      const body = yield* client.get(`https://${served.domain}`).pipe(
        Effect.filterOrFail(
          (response) => response.status === 200,
          (response) => new NotServing({ status: response.status }),
        ),
        Effect.flatMap((response) => response.text),
        Effect.retry({
          while: (e) => e._tag === "NotServing",
          schedule: Schedule.spaced("2 seconds"),
          times: 8,
        }),
      );
      expect(body).toBe("configured");
      const unchanged = yield* stack.deploy(program(true));
      expect(unchanged.box.sandboxId).toBe(box.sandboxId);
      const reordered = yield* stack.deploy(program(true, true));
      expect(reordered.box.sandboxId).toBe(box.sandboxId);
      const cleared = yield* stack.deploy(program(false));
      expect(cleared.box.sandboxId).not.toBe(box.sandboxId);
      expect(cleared.box.domains).toEqual([]);
      expect(cleared.box.networkIsolation).toBe("ISOLATED");
      const env = yield* Railway.execSandbox({
        ...cleared.box,
        command: "printf '%s' \"${ALCHEMY_SANDBOX_TEST-unset}\"",
        timeoutSec: 30,
      });
      expect(env.stdout).toBe("unset");
      expect(yield* waitUntilGone(box.environmentId, box.sandboxId)).toBe("gone");
      yield* stack.destroy();
      expect(yield* waitUntilGone(cleared.box.environmentId, cleared.box.sandboxId)).toBe("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:sandbox",
      "live",
    ],
    timeout: 240_000,
  },
);

inPartition(
  "forks a running sandbox disk without inheriting variables",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const program = (fork: boolean) =>
        Effect.gen(function* () {
          const { environment } = yield* sharedPartition;
          const source = yield* Railway.Sandbox("Source", {
            environment,
            idleTimeoutMinutes: 5,
            variables: { SOURCE_ONLY: "source" },
          });
          const copy = fork
            ? yield* Railway.Sandbox("Fork", {
                environment,
                sourceSandboxId: source.sandboxId,
                idleTimeoutMinutes: 5,
                resources: { cpu: 1 },
                variables: { FORK_ONLY: "fork" },
              })
            : undefined;
          return { source, copy };
        });
      const { source } = yield* stack.deploy(program(false));
      expect(
        (yield* Railway.execSandbox({
          ...source,
          command: "printf disk-content > /tmp/alchemy-fork",
          timeoutSec: 30,
        })).exitCode,
      ).toBe(0);
      const { copy } = yield* stack.deploy(program(true));
      expect(copy).toBeDefined();
      expect(copy!.sandboxId).not.toBe(source.sandboxId);
      const read = yield* Railway.execSandbox({
        ...copy!,
        command: 'cat /tmp/alchemy-fork; printf \'\\n%s:%s\' "${SOURCE_ONLY-unset}" "$FORK_ONLY"',
        timeoutSec: 30,
      });
      expect(read.exitCode).toBe(0);
      expect(read.stdout).toContain("disk-content");
      expect(read.stdout).toContain("unset:fork");
      expect(
        (yield* Railway.execSandbox({
          ...copy!,
          command: "printf fork-content > /tmp/alchemy-fork",
          timeoutSec: 30,
        })).exitCode,
      ).toBe(0);
      expect(
        (yield* Railway.execSandbox({
          ...source,
          command: "cat /tmp/alchemy-fork",
          timeoutSec: 30,
        })).stdout,
      ).toBe("disk-content");
      yield* stack.destroy();
      expect(yield* waitUntilGone(source.environmentId, source.sandboxId)).toBe("gone");
      expect(yield* waitUntilGone(copy!.environmentId, copy!.sandboxId)).toBe("gone");
    }).pipe(logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:sandbox",
      "live",
    ],
    timeout: 120_000,
  },
);

// Railway's HTTP proxy cuts off a long `sandboxExec` request (at ~120 s with HTTP 504, or earlier
// with a 502/503). A command past that cutoff loses its answer and fails with a typed error.
inPartition.skipIf(!!process.env.FAST)(
  "an exec Railway cuts off fails with SandboxExecOutcomeUnknown",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { box } = yield* stack.deploy(
        Effect.gen(function* () {
          const { environment } = yield* sharedPartition;
          const box = yield* Railway.Sandbox("Slow", { environment, idleTimeoutMinutes: 5 });
          return { box };
        }),
      );
      const cut = yield* Railway.execSandbox({
        ...box,
        command: "sleep 135",
        timeoutSec: 180,
      }).pipe(Effect.flip);
      expect(cut._tag).toBe("Railway.SandboxExecOutcomeUnknown");
      expect(cut).toMatchObject({ sandboxId: box.sandboxId, environmentId: box.environmentId });

      yield* stack.destroy();
      expect(yield* waitUntilGone(box.environmentId, box.sandboxId)).toBe("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:sandbox",
      "live",
    ],
    timeout: 240_000,
  },
);

// One exec request ends at Railway's ~120 s HTTP proxy cutoff, so a 125-second command returns
// only through `background: true`'s polling.
inPartition.skipIf(!!process.env.FAST)(
  "a background exec returns a command past one request's budget and stops one that times out",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { box } = yield* stack.deploy(
        Effect.gen(function* () {
          const { environment } = yield* sharedPartition;
          const box = yield* Railway.Sandbox("Background", { environment, idleTimeoutMinutes: 5 });
          return { box };
        }),
      );

      // Its marker would appear during the long command below if the timeout did not stop it.
      const slow = yield* Railway.execSandbox({
        ...box,
        command: "sleep 60 && touch /tmp/alchemy-background-survived",
        timeoutSec: 6,
        background: true,
      });
      expect(slow).toMatchObject({ exitCode: -1, timedOut: true });

      const long = yield* Railway.execSandbox({
        ...box,
        command: 'sleep 125; echo "it\'s done"; echo warned >&2; exit 7',
        timeoutSec: 150,
        background: true,
      });
      expect(long).toEqual({
        exitCode: 7,
        stdout: "it's done\n",
        stderr: "warned\n",
        timedOut: false,
        truncated: false,
      });

      const big = yield* Railway.execSandbox({
        ...box,
        command: "head -c 20000 /dev/zero | tr '\\0' a",
        background: true,
      });
      expect(big.exitCode).toBe(0);
      expect(big.stdout.length).toBe(16_000);
      expect(big.truncated).toBe(true);

      const survived = yield* Railway.execSandbox({
        ...box,
        command: "test -f /tmp/alchemy-background-survived && echo survived || echo stopped",
        timeoutSec: 30,
      });
      expect(survived.stdout.trim()).toBe("stopped");

      const invalid = yield* Railway.execSandbox({
        ...box,
        command: "true",
        timeoutSec: 601,
        background: true,
      }).pipe(Effect.flip);
      expect(invalid._tag).toBe("Railway.SandboxExecTimeoutInvalid");

      yield* stack.destroy();
      expect(yield* waitUntilGone(box.environmentId, box.sandboxId)).toBe("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:sandbox",
      "live",
    ],
    timeout: 300_000,
  },
);

// A cached build would hide whether the provider builds the recipe.
inPartition(
  "a sandbox from build instructions runs them first",
  (stack) => {
    return Effect.gen(function* () {
      yield* stack.destroy();
      const nonce = yield* Effect.sync(() => randomUUID());
      const instructions = [`printf ${nonce} > /alchemy-template`];
      const { box } = yield* stack.deploy(
        Effect.gen(function* () {
          const { environment } = yield* sharedPartition;
          const box = yield* Railway.Sandbox("Built", {
            environment,
            idleTimeoutMinutes: 5,
            template: { instructions },
          });
          return { box };
        }),
      );
      expect(box.status).toBe("RUNNING");
      const read = yield* Railway.execSandbox({
        ...box,
        command: "cat /alchemy-template",
        timeoutSec: 30,
      });
      expect(read.exitCode).toBe(0);
      expect(read.stdout).toBe(nonce);

      // The built recipe is Railway's cache, so removing the Sandbox leaves it built.
      yield* stack.deploy(sharedPartition);
      expect(yield* waitUntilGone(box.environmentId, box.sandboxId)).toBe("gone");
      const build = yield* buildTemplate(box.environmentId, instructions);
      expect(build.status).toBe("READY");
      yield* stack.destroy();
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel);
  },
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:sandbox",
      "live",
    ],
    timeout: 120_000,
  },
);

const movedEnvironment = Effect.gen(function* () {
  const { project } = yield* sharedPartition;
  return yield* Railway.Environment("MovedTo", { project });
});

const moveProgram = (target: "partition" | "created") =>
  Effect.gen(function* () {
    const { environment: partition } = yield* sharedPartition;
    const created = target === "created" ? yield* movedEnvironment : undefined;
    const box = yield* Railway.Sandbox("Moved", {
      environment: created ?? partition,
      idleTimeoutMinutes: 5,
    });
    return { created, box };
  });

inPartition(
  "a sandbox moved to an environment created in the same deploy leaves the old environment",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const staged = yield* stack.deploy(moveProgram("partition"));
      const moved = yield* stack.deploy(moveProgram("created"));
      expect(moved.box.environmentId).toEqual(moved.created?.environmentId);
      const fetched = yield* readSandbox(moved.box.environmentId, moved.box.sandboxId);
      expect(fetched?.status).toEqual("RUNNING");
      expect(yield* waitUntilGone(staged.box.environmentId, staged.box.sandboxId)).toEqual("gone");

      const again = yield* stack.deploy(moveProgram("created"));
      expect(again.box.sandboxId).toEqual(moved.box.sandboxId);

      yield* stack.deploy(movedEnvironment);
      expect(yield* waitUntilGone(moved.box.environmentId, moved.box.sandboxId)).toEqual("gone");
      yield* stack.destroy();
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:sandbox",
      "live",
    ],
    timeout: 240_000,
    exclusive: environmentCreate,
  },
);

class NotReady extends Data.TaggedError("NotReady")<{ status: number; body?: unknown }> {
  override get message() {
    return this.body === undefined
      ? `status ${this.status}`
      : `status ${this.status}: ${JSON.stringify(this.body)}`;
  }
}

const readJson = (res: HttpClientResponse.HttpClientResponse): Effect.Effect<unknown, NotReady> =>
  res.json.pipe(
    Effect.catch(() => Effect.fail(new NotReady({ status: res.status }))),
    Effect.flatMap((body) =>
      res.status === 200
        ? Effect.succeed(body)
        : Effect.fail(new NotReady({ status: res.status, body })),
    ),
  );

const getJson = (url: string, path: string) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    return yield* client.get(`${url}${path}`).pipe(
      Effect.timeoutOrElse({
        duration: "30 seconds",
        orElse: () => Effect.fail(new NotReady({ status: 0 })),
      }),
      Effect.flatMap(readJson),
      Effect.mapError((e) => (e instanceof NotReady ? e : new NotReady({ status: 0, body: e }))),
      Effect.retry({
        while: (e) => e.status === 0 || e.status === 404 || e.status === 502 || e.status === 503,
        schedule: Schedule.exponential("500 millis").pipe(
          Schedule.upTo({ duration: "45 seconds" }),
        ),
        times: 10,
      }),
    );
  });

const execProgram = Effect.gen(function* () {
  yield* Site;
  const box = yield* Box;
  const api = yield* SandboxExecApi;
  return { box, api };
});

// The budget outlasts the Service's 240 s build wait, so a stuck build fails as the provider's typed error.
test.provider.skipIf(!!process.env.FAST)(
  "Exec runs a command in a Sandbox from inside a deployed Service, and keeps working after a redeploy",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const exec = (url: string) => getJson(url, "/exec");
      const created = yield* stack.deploy(execProgram);
      const { box, api } = created;
      expect(api.url).toContain("up.railway.app");
      expect(yield* exec(api.url!)).toEqual({
        exitCode: 0,
        stdout: expect.stringContaining(EXEC_MARKER),
      });

      const redeployed = yield* stack.deploy(execProgram, { force: true });
      expect(redeployed.api.serviceId).toEqual(api.serviceId);
      expect(yield* exec(redeployed.api.url!)).toEqual({
        exitCode: 0,
        stdout: expect.stringContaining(EXEC_MARKER),
      });

      yield* stack.destroy();
      expect(yield* waitUntilServiceGone(api.serviceId)).toEqual("gone");
      expect(yield* waitUntilGone(box.environmentId, box.sandboxId)).toEqual("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:projectenvironment",
      "provider:railway:sandbox",
      "provider:railway:service",
      "live",
    ],
    timeout: 360_000,
  },
);

import { randomUUID } from "node:crypto";
import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import * as Provider from "alchemy/Provider";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as Redacted from "effect/Redacted";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import { testName } from "../names.ts";
import SandboxExecApi, { Box, EXEC_MARKER, Site } from "./fixtures/sandbox-exec-api.ts";
import { getJson, NotServing } from "./notServing.ts";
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
        image: { image: "alpine:3.21" },
        registryCredentials: {
          image: "alpine:3.21",
          registryCredentials: { username: "u", password: Redacted.make("p") },
        },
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
          (response) => new NotServing({ status: response.status, body: "" }),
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

inPartition(
  "custom image, idleTimeoutMinutes 0, failureReason, and validation errors",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const { environment } = yield* stack.deploy(sharedPartition);
      const alpine = yield* stack.deploy(
        Effect.gen(function* () {
          const { environment: env } = yield* sharedPartition;
          const box = yield* Railway.Sandbox("Alpine", {
            environment: env,
            image: "alpine:3.21",
            idleTimeoutMinutes: 0,
          });
          return { box };
        }),
      );
      expect(alpine.box.status).toBe("RUNNING");
      expect(alpine.box.image).toBe("alpine:3.21");
      expect(alpine.box.idleTimeoutMinutes).toBe(0);
      expect(alpine.box.failureReason).toBeUndefined();

      const release = yield* Railway.execSandbox({
        ...alpine.box,
        command: ["cat", "/etc/alpine-release"],
      });
      expect(release.exitCode).toBe(0);
      expect(release.stdout.trim()).toMatch(/^3\.21\./);

      // Preflight validation rejects out-of-range idleTimeoutMinutes before calling Railway.
      for (const badIdle of [-1, 121]) {
        const invalidIdle = yield* stack
          .deploy(
            Effect.gen(function* () {
              const { environment: env } = yield* sharedPartition;
              return yield* Railway.Sandbox("BadIdle", {
                environment: env,
                idleTimeoutMinutes: badIdle,
              });
            }),
          )
          .pipe(Effect.flip);
        expect(invalidIdle._tag).toBe("Railway.SandboxIdleTimeoutInvalid");
      }

      // Mutually exclusive image + template and registryCredentials without image decode as RailwaySandboxValidationError.
      const imageAndTemplate = yield* stack
        .deploy(
          Effect.gen(function* () {
            const { environment: env } = yield* sharedPartition;
            return yield* Railway.Sandbox("BadSource", {
              environment: env,
              image: "alpine:3.21",
              template: { name: "default" },
            });
          }),
        )
        .pipe(Effect.flip);
      expect(imageAndTemplate._tag).toBe("RailwaySandboxValidationError");

      const credsWithoutImage = yield* stack
        .deploy(
          Effect.gen(function* () {
            const { environment: env } = yield* sharedPartition;
            return yield* Railway.Sandbox("BadCreds", {
              environment: env,
              registryCredentials: {
                username: "fake-user",
                password: Redacted.make("fake-password"),
              },
            });
          }),
        )
        .pipe(Effect.flip);
      expect(credsWithoutImage._tag).toBe("RailwaySandboxValidationError");

      // Non-existent GHCR image transitions to FAILED with failureReason IMAGE_UNAUTHORIZED and rolls back cleanly.
      const badImage = yield* stack
        .deploy(
          Effect.gen(function* () {
            const { environment: env } = yield* sharedPartition;
            return yield* Railway.Sandbox("BadImage", {
              environment: env,
              image: "ghcr.io/nonexistent-org-alchemy-test/does-not-exist:v0",
              idleTimeoutMinutes: 5,
            });
          }),
        )
        .pipe(Effect.flip);
      expect(badImage._tag).toBe("Railway.SandboxFailed");
      if (badImage._tag === "Railway.SandboxFailed") {
        expect(badImage.status).toBe("FAILED");
        expect(badImage.failureReason).toBe("IMAGE_UNAUTHORIZED");
        expect(yield* waitUntilGone(environment.environmentId, badImage.sandboxId)).toBe("gone");
        const provider = yield* Provider.findProvider(Railway.Sandbox);
        const listed = yield* provider
          .list()
          .pipe(Effect.map((rows) => rows.map((sandbox) => sandbox.sandboxId)));
        expect(listed).not.toContain(badImage.sandboxId);
      }

      yield* stack.destroy();
      expect(yield* waitUntilGone(environment.environmentId, alpine.box.sandboxId)).toBe("gone");
    }).pipe(Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
  {
    tags: [
      "provider:railway",
      "provider:railway:project",
      "provider:railway:projectenvironment",
      "provider:railway:sandbox",
      "live",
    ],
    timeout: 180_000,
  },
);

inPartition(
  "HTTP exec handles cwd, env, stdin, idempotency, timeouts, and large output without 16 KB truncation",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      const { box } = yield* stack.deploy(
        Effect.gen(function* () {
          const { environment } = yield* sharedPartition;
          const box = yield* Railway.Sandbox("HttpExec", {
            environment,
            idleTimeoutMinutes: 5,
          });
          return { box };
        }),
      );

      // Sync HTTP exec with cwd, env, and stderr.
      const synced = yield* Railway.execSandbox({
        ...box,
        command: "pwd && echo $FOO && echo err-line >&2",
        cwd: "/tmp",
        env: { FOO: "bar-http" },
      });
      expect(synced.exitCode).toBe(0);
      expect(synced.stdout).toBe("/tmp\nbar-http\n");
      expect(synced.stderr).toBe("err-line\n");
      expect(synced.timedOut).toBe(false);
      expect(synced.truncated).toBe(false);

      // Non-zero exit code is returned, not failed, and heartbeat extends the sandbox.
      const nonZero = yield* Railway.execSandbox({
        ...box,
        command: "echo out-nz; echo err-nz >&2; exit 7",
      });
      expect(nonZero.exitCode).toBe(7);
      expect(nonZero.stdout).toBe("out-nz\n");
      expect(nonZero.stderr).toBe("err-nz\n");
      const pulsed = yield* Railway.heartbeatSandbox({
        sandboxId: box.sandboxId,
        environmentId: box.environmentId,
      });
      expect(pulsed?.id).toBe(box.sandboxId);

      // Stdin round-trip through /http/exec + /stdin?close=true.
      const piped = yield* Railway.execSandbox({
        ...box,
        command: "cat",
        stdin: "stdin-line-1\nstdin-line-2\n",
      });
      expect(piped.exitCode).toBe(0);
      expect(piped.stdout).toBe("stdin-line-1\nstdin-line-2\n");

      // Timeout enforcement on HTTP exec kills the command before the sentinel is created.
      const timedOut = yield* Railway.execSandbox({
        ...box,
        command: "sleep 30 && touch /tmp/alchemy-http-timeout-survived",
        timeoutSec: 2,
      });
      expect(timedOut).toMatchObject({ exitCode: -1, timedOut: true });
      const sentinelCheck = yield* Railway.execSandbox({
        ...box,
        command: "test ! -e /tmp/alchemy-http-timeout-survived",
      });
      expect(sentinelCheck.exitCode).toBe(0);

      // Background HTTP exec returns >16 KB output untruncated when maxOutputBytes is omitted,
      // and truncates cleanly when maxOutputBytes is set.
      const big = yield* Railway.execSandbox({
        ...box,
        command: "head -c 20000 /dev/zero | tr '\\0' a",
        background: true,
      });
      expect(big.exitCode).toBe(0);
      expect(big.stdout.length).toBe(20_000);
      expect(big.truncated).toBe(false);

      const capped = yield* Railway.execSandbox({
        ...box,
        command: "printf '0123456789abcdefghij'",
        maxOutputBytes: 10,
      });
      expect(capped.exitCode).toBe(0);
      expect(capped.stdout).toBe("0123456789");
      expect(capped.truncated).toBe(true);

      // Session idempotency mismatch fails with Railway.SandboxSessionConflict.
      const sessionName = testName("idem");
      const first = yield* Railway.execSandbox({
        ...box,
        command: "echo same",
        sessionName,
      });
      expect(first.exitCode).toBe(0);
      const mismatch = yield* Railway.execSandbox({
        ...box,
        command: "echo different",
        sessionName,
      }).pipe(Effect.flip);
      expect(mismatch._tag).toBe("Railway.SandboxSessionConflict");
      if (mismatch._tag === "Railway.SandboxSessionConflict") {
        expect(mismatch.code).toBe("idempotency_mismatch");
      }

      // timeoutSec: 0 disables the timeout and succeeds; negative or >604800 fails preflight.
      const noTimeout = yield* Railway.execSandbox({
        ...box,
        command: "echo no-timeout-ok",
        timeoutSec: 0,
      });
      expect(noTimeout.exitCode).toBe(0);
      expect(noTimeout.stdout).toBe("no-timeout-ok\n");

      for (const badTimeout of [-1, 604_801]) {
        const invalid = yield* Railway.execSandbox({
          ...box,
          command: "true",
          timeoutSec: badTimeout,
        }).pipe(Effect.flip);
        expect(invalid._tag).toBe("Railway.SandboxExecTimeoutInvalid");
      }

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
    timeout: 180_000,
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

      const exec = (url: string) => getJson(url, "/exec", { maxDuration: "45 seconds", times: 10 });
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

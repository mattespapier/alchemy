import * as Railway from "@alchemy.run/railway";
import { expect } from "@alchemy.run/test";
import { Query } from "@distilled.cloud/core/query";
import { Railway as RailwayApi } from "@distilled.cloud/railway";
import { RuntimeContext, sanitizeKey } from "alchemy/RuntimeContext";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as Option from "effect/Option";
import { MinimumLogLevel } from "effect/References";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import { testName } from "../names.ts";
import SandboxGatewayCaller, {
  GATEWAY_MARKER,
  GatewayBox,
  Site,
} from "./fixtures/sandbox-gateway-api.ts";
import { getJson, NotServing } from "./notServing.ts";
import { makeRailwayPartitionTest } from "./railwayTest.ts";
import { deleteSandboxCheckpoint } from "./sandboxCheckpointQueries.ts";
import { waitUntilGone } from "./sandboxQueries.ts";
import { waitUntilGone as waitUntilServiceGone } from "./serviceQueries.ts";
import { railwayWith } from "./tokenProviders.ts";

const {
  test,
  partition: sharedPartition,
  inPartition,
} = makeRailwayPartitionTest({ providers: Railway.providers() }, "SandboxClient");

const logLevel = Effect.provideService(MinimumLogLevel, process.env.DEBUG ? "Debug" : "Info");

const testRuntimeContext = Effect.provideService(RuntimeContext, {
  Type: "Test.Runtime",
  id: "SandboxClientTest",
  env: {},
  set: () => Effect.succeed(""),
  get: <T>() => Effect.succeed(undefined as T),
});

inPartition(
  "CreateSandbox and ConnectSandbox exercise exec, streaming start, stdin, kill, files, getTcpPort, fork, checkpoint, heartbeat, and destroy",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const { environment } = yield* stack.deploy(sharedPartition);
      const sandboxes = yield* Railway.CreateSandbox(environment);

      const created = yield* sandboxes.create({
        idleTimeoutMinutes: 5,
        networkIsolation: "PRIVATE",
        publicDomains: [{ port: 8080 }],
        resources: { cpu: 0.5, memoryGB: 1 },
      });

      const checkpointName = testName("client-ckpt");
      let forkedId: string | undefined;
      let restoredId: string | undefined;
      let createdCheckpointId: string | undefined;

      yield* Effect.gen(function* () {
        // get + list + describe + heartbeat
        const found = yield* sandboxes.get(created.sandboxId);
        expect(found?.sandboxId).toBe(created.sandboxId);
        const listed = yield* sandboxes.list();
        expect(listed.some((row) => row.id === created.sandboxId)).toBe(true);
        const described = yield* created.describe();
        expect(described?.status).toBe("RUNNING");
        const pulsed = yield* created.heartbeat();
        expect(pulsed?.id).toBe(created.sandboxId);

        // Sync exec (shell + argv + cwd + env + non-zero exit code returned, not failed)
        const ok = yield* created.exec(["echo", "hello world"]);
        expect(ok.exitCode).toBe(0);
        expect(ok.stdout).toBe("hello world\n");
        const scopedExec = yield* created.exec("pwd && echo $CLIENT_VAR", {
          cwd: "/tmp",
          env: { CLIENT_VAR: "scoped-ok" },
        });
        expect(scopedExec.exitCode).toBe(0);
        expect(scopedExec.stdout).toBe("/tmp\nscoped-ok\n");
        const nonZero = yield* created.exec("echo out; echo err >&2; exit 7");
        expect(nonZero.exitCode).toBe(7);
        expect(nonZero.stdout).toBe("out\n");
        expect(nonZero.stderr).toBe("err\n");

        // Sync exec >16 KB drains full /logs automatically when maxOutputBytes is omitted.
        const largeSync = yield* created.exec("head -c 20000 /dev/zero | tr '\\0' a");
        expect(largeSync.exitCode).toBe(0);
        expect(largeSync.stdout.length).toBe(20_000);
        expect(largeSync.truncated).toBe(false);

        // Duration.infinity disables timeout cleanly; invalid durations fail preflight with SandboxExecTimeoutInvalid.
        const infiniteTimeout = yield* created.exec("echo inf-ok", {
          timeout: Duration.infinity,
        });
        expect(infiniteTimeout.exitCode).toBe(0);
        expect(infiniteTimeout.stdout).toBe("inf-ok\n");
        for (const badTimeout of [-1, "8 days", Number.NaN] as const) {
          const badExec = yield* created.exec("true", { timeout: badTimeout }).pipe(Effect.flip);
          expect(badExec._tag).toBe("Railway.SandboxExecTimeoutInvalid");
          const badStart = yield* Effect.scoped(
            created.start("true", { timeout: badTimeout }),
          ).pipe(Effect.flip);
          expect(badStart._tag).toBe("Railway.SandboxExecTimeoutInvalid");
        }

        // Fiber interruption on blocking exec kills the remote command before its sentinel file is written.
        const interrupted = yield* created
          .exec("sleep 4 && touch /tmp/alchemy-interrupt-survived")
          .pipe(Effect.timeoutOption("1500 millis"));
        expect(Option.isNone(interrupted)).toBe(true);
        yield* Effect.sleep("3500 millis");
        const interruptSentinel = yield* created.exec("test ! -e /tmp/alchemy-interrupt-survived");
        expect(interruptSentinel.exitCode).toBe(0);

        // Streaming start + NDJSON output + wait
        const streamed = yield* Effect.scoped(
          Effect.gen(function* () {
            const proc = yield* created.start("echo alpha; echo beta >&2; exit 3", {
              stdin: false,
            });
            const chunks = yield* proc.output.pipe(Stream.runCollect);
            const result = yield* proc.wait;
            const decoder = new TextDecoder();
            const stdout = chunks
              .filter((c) => c.fd === "stdout")
              .map((c) => decoder.decode(c.data))
              .join("");
            const stderr = chunks
              .filter((c) => c.fd === "stderr")
              .map((c) => decoder.decode(c.data))
              .join("");
            return { id: proc.id, stdout, stderr, exitCode: result.exitCode };
          }),
        );
        expect(streamed.id.length).toBeGreaterThan(0);
        expect(streamed.stdout).toBe("alpha\n");
        expect(streamed.stderr).toBe("beta\n");
        expect(streamed.exitCode).toBe(3);

        // Attach to an existing sessionName, and verify kill() + closeStdin() on an exited process succeed idempotently.
        const attached = yield* Effect.scoped(
          Effect.gen(function* () {
            const reattached = yield* created.attach(streamed.id);
            yield* reattached.kill("SIGTERM");
            yield* reattached.closeStdin();
            const chunks = yield* reattached.output.pipe(Stream.runCollect);
            const result = yield* reattached.wait;
            const stdout = chunks
              .filter((c) => c.fd === "stdout")
              .map((c) => new TextDecoder().decode(c.data))
              .join("");
            return { stdout, exitCode: result.exitCode };
          }),
        );
        expect(attached.stdout).toBe("alpha\n");
        expect(attached.exitCode).toBe(3);

        // Interactive stdin write + closeStdin
        const interactive = yield* Effect.scoped(
          Effect.gen(function* () {
            const proc = yield* created.start("cat", { stdin: true });
            yield* proc.write("part-one\n");
            yield* proc.write(new TextEncoder().encode("part-two\n"));
            yield* proc.closeStdin();
            const chunks = yield* proc.output.pipe(Stream.runCollect);
            const result = yield* proc.wait;
            const text = chunks.map((c) => new TextDecoder().decode(c.data)).join("");
            return { text, exitCode: result.exitCode };
          }),
        );
        expect(interactive.exitCode).toBe(0);
        expect(interactive.text).toBe("part-one\npart-two\n");

        // Kill long-running process + early stream cancellation detaches cleanly
        const killed = yield* Effect.scoped(
          Effect.gen(function* () {
            const proc = yield* created.start("echo tick; sleep 60", { stdin: false });
            const firstChunk = yield* proc.output.pipe(Stream.take(1), Stream.runCollect);
            expect(firstChunk.length).toBe(1);
            yield* proc.kill("SIGTERM");
            return yield* proc.wait;
          }),
        );
        expect(killed.exitCode).toBe(-1);

        // Files: makeDir, text write/readText, binary write/read, leading-dash write, stat, >16 KB list, remove, missing/dir read error
        yield* created.files.makeDir("/tmp/alchemy-fs/nested");
        yield* created.files.write("/tmp/alchemy-fs/nested/hello.txt", "hello-files\n");
        expect(yield* created.files.readText("/tmp/alchemy-fs/nested/hello.txt")).toBe(
          "hello-files\n",
        );
        yield* created.files.write("-dash-file.txt", "dash-ok");
        expect(yield* created.files.readText("-dash-file.txt")).toBe("dash-ok");
        yield* created.files.remove("-dash-file.txt");
        const binary = new Uint8Array([0x00, 0x01, 0x02, 0x7f, 0x80, 0xfe, 0xff, 0x0a, 0x41, 0x42]);
        yield* created.files.write("/tmp/alchemy-fs/nested/raw.bin", binary);
        expect(Array.from(yield* created.files.read("/tmp/alchemy-fs/nested/raw.bin"))).toEqual(
          Array.from(binary),
        );
        const st = yield* created.files.stat("/tmp/alchemy-fs/nested/raw.bin");
        expect(st).toEqual({
          path: "/tmp/alchemy-fs/nested/raw.bin",
          type: "file",
          size: binary.length,
        });
        // 0-byte file round-trip.
        yield* created.files.write("/tmp/alchemy-fs/nested/empty.bin", new Uint8Array(0));
        expect(Array.from(yield* created.files.read("/tmp/alchemy-fs/nested/empty.bin"))).toEqual(
          [],
        );
        expect(yield* created.files.readText("/tmp/alchemy-fs/nested/empty.bin")).toBe("");
        expect(yield* created.files.stat("/tmp/alchemy-fs/nested/empty.bin")).toEqual({
          path: "/tmp/alchemy-fs/nested/empty.bin",
          type: "file",
          size: 0,
        });
        yield* created.files.remove("/tmp/alchemy-fs/nested/empty.bin");
        const entries = yield* created.files.list("/tmp/alchemy-fs/nested");
        expect(entries.map((e) => e.path).sort()).toEqual([
          "/tmp/alchemy-fs/nested/hello.txt",
          "/tmp/alchemy-fs/nested/raw.bin",
        ]);
        // Directory listing exceeding sync /http/exec's 16 KB stdout cap (>20 KB) must not truncate
        const seedBigDir = yield* created.exec(
          'mkdir -p /tmp/alchemy-biglist && i=1; while [ "$i" -le 300 ]; do : > "/tmp/alchemy-biglist/entry-with-long-name-padding-for-size-$i.txt"; i=$((i + 1)); done',
        );
        expect(seedBigDir.exitCode).toBe(0);
        const bigEntries = yield* created.files.list("/tmp/alchemy-biglist");
        expect(bigEntries.length).toBe(300);
        yield* created.files.remove("/tmp/alchemy-biglist");

        const dirReadErr = yield* created.files.read("/tmp/alchemy-fs/nested").pipe(Effect.flip);
        expect(dirReadErr._tag).toBe("Railway.SandboxFileError");

        yield* created.files.remove("/tmp/alchemy-fs");
        const missing = yield* created.files
          .stat("/tmp/alchemy-fs/nested/raw.bin")
          .pipe(Effect.flip);
        expect(missing._tag).toBe("Railway.SandboxFileError");
        const missingRead = yield* created.files
          .read("/tmp/alchemy-fs/nested/raw.bin")
          .pipe(Effect.flip);
        expect(missingRead._tag).toBe("Railway.SandboxFileError");
        const missingReadText = yield* created.files
          .readText("/tmp/alchemy-fs/nested/hello.txt")
          .pipe(Effect.flip);
        expect(missingReadText._tag).toBe("Railway.SandboxFileError");

        // getTcpPort + port.fetch (stripping caller Host header + undeclared port -> SandboxPortNotExposed)
        const unexposed = yield* created.getTcpPort(9999).pipe(Effect.flip);
        expect(unexposed._tag).toBe("Railway.SandboxPortNotExposed");
        const serverStart = yield* created.exec(
          `python3 -c 'import pathlib, subprocess; root = pathlib.Path("/tmp/alchemy-port"); root.mkdir(exist_ok=True); (root / "index.html").write_text("port-ok"); subprocess.Popen(["python3", "-m", "http.server", "8080", "--bind", "0.0.0.0", "--directory", str(root)], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)'`,
        );
        expect(serverStart.exitCode).toBe(0);
        const port = yield* created.getTcpPort(8080);
        expect(port.port).toBe(8080);
        expect(port.url).toContain("https://");
        const portBody = yield* port
          .fetch(
            HttpClientRequest.get("/").pipe(HttpClientRequest.setHeader("host", "bogus.invalid")),
          )
          .pipe(
            Effect.filterOrFail(
              (res) => res.status === 200,
              (res) => new NotServing({ status: res.status, body: "" }),
            ),
            Effect.flatMap((res) => res.text),
            Effect.retry({
              while: (e) => e._tag === "NotServing",
              schedule: Schedule.spaced("2 seconds"),
              times: 8,
            }),
          );
        expect(portBody).toBe("port-ok");

        // Checkpoint: capture, boot new sandbox from checkpoint, verify file preserved, delete
        yield* created.files.write("/tmp/fork-marker.txt", "fork-source-data");
        const ckpt = yield* created.checkpoint(checkpointName);
        createdCheckpointId = ckpt.id;
        expect(ckpt.key).toBe(checkpointName);

        const restored = yield* sandboxes.create({
          template: { name: ckpt.key },
          idleTimeoutMinutes: 5,
        });
        restoredId = restored.sandboxId;
        expect(restored.sandboxId).not.toBe(created.sandboxId);
        expect(yield* restored.files.readText("/tmp/fork-marker.txt")).toBe("fork-source-data");
        yield* restored.destroy();
        expect(yield* waitUntilGone(environment.environmentId, restored.sandboxId)).toBe("gone");
        restoredId = undefined;

        const forked = yield* created.fork({ idleTimeoutMinutes: 5 });
        forkedId = forked.sandboxId;
        expect(forked.sandboxId).not.toBe(created.sandboxId);
        expect(yield* forked.files.readText("/tmp/fork-marker.txt")).toBe("fork-source-data");
        yield* forked.destroy();
        expect(yield* waitUntilGone(environment.environmentId, forked.sandboxId)).toBe("gone");
        forkedId = undefined;

        yield* deleteSandboxCheckpoint({
          environmentId: environment.environmentId,
          id: ckpt.id,
        });
        createdCheckpointId = undefined;
      }).pipe(
        Effect.ensuring(
          Effect.suspend(() =>
            Effect.all(
              [
                restoredId !== undefined
                  ? sandboxes.destroy(restoredId).pipe(Effect.ignore)
                  : Effect.void,
                forkedId !== undefined
                  ? sandboxes.destroy(forkedId).pipe(Effect.ignore)
                  : Effect.void,
                createdCheckpointId !== undefined
                  ? deleteSandboxCheckpoint({
                      environmentId: environment.environmentId,
                      id: createdCheckpointId,
                    }).pipe(Effect.ignore)
                  : Effect.void,
                created.destroy().pipe(Effect.ignore),
              ],
              { discard: true },
            ),
          ),
        ),
      );

      expect(yield* waitUntilGone(environment.environmentId, created.sandboxId)).toBe("gone");

      // ConnectSandbox against a stack-declared Sandbox
      const declared = yield* stack.deploy(
        Effect.gen(function* () {
          const { environment: env } = yield* sharedPartition;
          const box = yield* Railway.Sandbox("Connected", {
            environment: env,
            image: "alpine:3.21",
            idleTimeoutMinutes: 5,
          });
          return { box };
        }),
      );
      const connected = yield* Railway.ConnectSandbox(declared.box);
      expect(yield* connected.sandboxId).toBe(declared.box.sandboxId);
      expect(yield* connected.environmentId).toBe(declared.box.environmentId);
      yield* connected.files.write("/tmp/connected.txt", "connected-ok");
      expect(yield* connected.files.readText("/tmp/connected.txt")).toBe("connected-ok");
      yield* connected.files.write("-dash-alpine.txt", "alpine-dash-ok");
      expect(yield* connected.files.readText("-dash-alpine.txt")).toBe("alpine-dash-ok");
      yield* connected.files.remove("-dash-alpine.txt");
      const alpineMissingRead = yield* connected.files
        .read("/tmp/does-not-exist-alpine")
        .pipe(Effect.flip);
      expect(alpineMissingRead._tag).toBe("Railway.SandboxFileError");

      yield* stack.destroy();
      expect(yield* waitUntilGone(declared.box.environmentId, declared.box.sandboxId)).toBe("gone");
    }).pipe(testRuntimeContext, Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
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

inPartition(
  "CreateSandbox handles >60s 202 handoff, 10x concurrent cold burst, adversarial filenames, 200 KB binary, early-exit write, SIGINT, and per-binding credentials",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const { environment } = yield* stack.deploy(sharedPartition);
      const sandboxes = yield* Railway.CreateSandbox(environment);
      const box = yield* sandboxes.create({ idleTimeoutMinutes: 5 });

      yield* Effect.gen(function* () {
        // 10x concurrent exec + files burst on a cold sandbox (singleflight JWT mint, zero 401/stampede).
        const burst = yield* Effect.all(
          Array.from({ length: 10 }, (_, idx) =>
            idx % 2 === 0
              ? box.exec(["echo", `burst-${idx}`]).pipe(
                  Effect.map((res) => {
                    expect(res.exitCode).toBe(0);
                    return res.stdout.trim();
                  }),
                )
              : Effect.gen(function* () {
                  const p = `/tmp/alchemy-burst/file-${idx}.txt`;
                  yield* box.files.write(p, `payload-${idx}`);
                  return yield* box.files.readText(p);
                }),
          ),
          { concurrency: "unbounded" },
        );
        expect(burst).toEqual([
          "burst-0",
          "payload-1",
          "burst-2",
          "payload-3",
          "burst-4",
          "payload-5",
          "burst-6",
          "payload-7",
          "burst-8",
          "payload-9",
        ]);

        // Adversarial filenames: embedded newlines in dir and filename, spaces, quotes, $VAR, backticks.
        const advDir = "/tmp/alchemy-adv-dir\nline2";
        const advFile = `${advDir}/file 'sq' "dq" $HOME \`id\`\npart2.txt`;
        yield* box.files.write(advFile, "adversarial-ok\n");
        expect(yield* box.files.readText(advFile)).toBe("adversarial-ok\n");
        const advStat = yield* box.files.stat(advFile);
        expect(advStat).toEqual({ path: advFile, type: "file", size: 15 });
        const advList = yield* box.files.list(advDir);
        expect(advList).toEqual([{ path: advFile, type: "file", size: 15 }]);
        yield* box.files.remove(advDir);
        const advGone = yield* box.files.stat(advFile).pipe(Effect.flip);
        expect(advGone._tag).toBe("Railway.SandboxFileError");

        // 200 KB binary round-trip across /stdin and base64 /logs.
        const bigBin = new Uint8Array(200 * 1024);
        for (let i = 0; i < bigBin.length; i++) {
          bigBin[i] = i & 0xff;
        }
        yield* box.files.write("/tmp/alchemy-200k.bin", bigBin);
        const readBin = yield* box.files.read("/tmp/alchemy-200k.bin");
        expect(readBin.length).toBe(bigBin.length);
        let mismatchAt = -1;
        for (let i = 0; i < bigBin.length; i++) {
          if (readBin[i] !== bigBin[i]) {
            mismatchAt = i;
            break;
          }
        }
        expect(mismatchAt).toBe(-1);
        yield* box.files.remove("/tmp/alchemy-200k.bin");

        // Early-exit files.write against an existing directory surfaces typed SandboxFileError (even on 502 stdin_failed / 409 exited).
        yield* box.files.makeDir("/tmp/alchemy-dir-target");
        const writeDirErr = yield* box.files
          .write("/tmp/alchemy-dir-target", new Uint8Array(64 * 1024))
          .pipe(Effect.flip);
        expect(writeDirErr._tag).toBe("Railway.SandboxFileError");
        yield* box.files.remove("/tmp/alchemy-dir-target");

        // SIGINT kill signal (mapped to wire "INT") reaches the running process.
        const sigintResult = yield* Effect.scoped(
          Effect.gen(function* () {
            const proc = yield* box.start(
              `exec python3 -c 'import signal, sys, time; signal.signal(signal.SIGINT, lambda *_: (print("got-sigint", flush=True), sys.exit(42))); print("ready", flush=True); time.sleep(60)'`,
              { stdin: false },
            );
            const ready = yield* proc.output.pipe(Stream.take(1), Stream.runCollect);
            expect(ready.length).toBe(1);
            yield* proc.kill("SIGINT");
            return yield* proc.wait;
          }),
        );
        expect(sigintResult.exitCode).toBe(42);
        expect(sigintResult.timedOut).toBe(false);

        // Per-binding explicit credentials take precedence over an invalid ambient RAILWAY_TOKEN.
        const credentials = yield* Railway.Credentials;
        const creds = yield* credentials;
        const isolatedKey = sanitizeKey(`ID_${box.sandboxId}`).toUpperCase();
        const isolatedEnv: Record<string, unknown> = {
          RAILWAY_TOKEN: "invalid-ambient-project-token",
          [`RAILWAY_SANDBOX_${isolatedKey}_ID`]: box.sandboxId,
          [`RAILWAY_SANDBOX_${isolatedKey}_ENVIRONMENT_ID`]: box.environmentId,
          [`RAILWAY_SANDBOX_${isolatedKey}_TOKEN`]: creds.token,
          [`RAILWAY_SANDBOX_${isolatedKey}_TOKEN_KIND`]: creds.tokenKind,
        };
        const isolatedClient = yield* Railway.ConnectSandbox({
          sandboxId: box.sandboxId,
          environmentId: box.environmentId,
        });
        const isolatedExec = yield* isolatedClient.exec("echo isolated-cred-ok").pipe(
          Effect.provideService(RuntimeContext, {
            Type: "Test.Runtime",
            id: "SandboxClientIsolated",
            env: {},
            set: () => Effect.succeed(""),
            get: <T>(key: string) => Effect.succeed(isolatedEnv[key] as T),
          }),
        );
        expect(isolatedExec.exitCode).toBe(0);
        expect(isolatedExec.stdout).toBe("isolated-cred-ok\n");

        // >60s sync exec with NO explicit timeout proves HTTP 202 handoff into execWait + execLogsCollect.
        const survived = yield* box.exec("sleep 63 && echo survived-60s");
        expect(survived.exitCode).toBe(0);
        expect(survived.timedOut).toBe(false);
        expect(survived.stdout.trim()).toBe("survived-60s");
      }).pipe(Effect.ensuring(box.destroy().pipe(Effect.ignore)));

      expect(yield* waitUntilGone(environment.environmentId, box.sandboxId)).toBe("gone");
      yield* stack.destroy();
    }).pipe(testRuntimeContext, Effect.ensuring(stack.destroy().pipe(Effect.ignore)), logLevel),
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

// Needs `RAILWAY_TEST_PROJECT_TOKEN` for the standing `alchemy-token-fixture` project.
const projectToken = process.env.RAILWAY_TEST_PROJECT_TOKEN;

const projectTokenScope = Query.fn(() => {
  const token = RailwayApi.projectToken();
  return {
    projectId: token.projectId,
    environmentId: token.environmentId,
  };
});

const createProjectSandbox = Query.fn(
  (input: { environmentId: string; image: string; idleTimeoutMinutes: number }) => {
    const sandbox = RailwayApi.sandboxCreate({ input });
    return {
      id: sandbox.id,
      environmentId: sandbox.environmentId,
      status: sandbox.status,
    };
  },
);

const readProjectSandbox = Query.fn((environmentId: string, id: string) =>
  RailwayApi.sandbox({ environmentId, id }).pipe(
    Query.map((sandbox) => ({
      id: sandbox.id,
      status: sandbox.status,
    })),
  ),
);

const destroyProjectSandbox = Query.fn((environmentId: string, id: string) => ({
  id: RailwayApi.sandboxDestroy({ environmentId, id }).id,
}));

// Gated on `RAILWAY_TEST_PROJECT_TOKEN` so runs without a project token fixture skip cleanly.
test.skipIf(!projectToken)(
  "Project-Access-Token mints a shell session and runs execSandbox live against alchemy-token-fixture",
  Effect.gen(function* () {
    const projectRailway = railwayWith(projectToken ?? "", "project");
    const scope = yield* projectTokenScope().pipe(Effect.provide(projectRailway));
    const created = yield* createProjectSandbox({
      environmentId: scope.environmentId,
      image: "alpine:3.21",
      idleTimeoutMinutes: 5,
    }).pipe(Effect.provide(projectRailway));

    yield* Effect.gen(function* () {
      if (created.status !== "RUNNING") {
        yield* readProjectSandbox(scope.environmentId, created.id).pipe(
          Effect.provide(projectRailway),
          Effect.repeat({
            until: (s) => s !== null && (s.status === "RUNNING" || s.status === "FAILED"),
            times: 10,
            schedule: Schedule.spaced("6 seconds"),
          }),
          Effect.filterOrFail(
            (s) => s !== null && s.status === "RUNNING",
            () =>
              new NotServing({ status: 500, body: "project-token sandbox did not reach RUNNING" }),
          ),
        );
      }

      const result = yield* Railway.execSandbox({
        sandboxId: created.id,
        environmentId: scope.environmentId,
        command: "echo project-token-ok",
      }).pipe(Effect.provide(projectRailway));
      expect(result.exitCode).toBe(0);
      expect(result.stdout).toBe("project-token-ok\n");
    }).pipe(
      Effect.ensuring(
        destroyProjectSandbox(scope.environmentId, created.id).pipe(
          Effect.provide(projectRailway),
          Effect.ignore,
        ),
      ),
    );

    expect(
      yield* waitUntilGone(scope.environmentId, created.id).pipe(Effect.provide(projectRailway)),
    ).toBe("gone");
  }).pipe(logLevel),
  {
    tags: ["provider:railway", "provider:railway:sandbox", "live"],
    timeout: 180_000,
  },
);

const gatewayProgram = Effect.gen(function* () {
  yield* Site;
  const box = yield* GatewayBox;
  const caller = yield* SandboxGatewayCaller;
  return { box, caller };
});

// Deploys two Railway Services (caller + gateway) and a Sandbox; gated under FAST like SandboxExecApi.
test.provider.skipIf(!!process.env.FAST)(
  "SandboxGateway routes ConnectSandbox calls through a dedicated Railway Service without exposing credentials to the caller",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();

      const { box, caller } = yield* stack.deploy(gatewayProgram);
      expect(caller.url).toContain("up.railway.app");

      const checked = yield* getJson(caller.url!, "/check");
      expect(checked).toEqual({
        exitCode: 0,
        stdout: expect.stringContaining(GATEWAY_MARKER),
        callerHasToken: false,
      });

      yield* stack.destroy();
      expect(yield* waitUntilServiceGone(caller.serviceId)).toEqual("gone");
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
    timeout: 420_000,
  },
);

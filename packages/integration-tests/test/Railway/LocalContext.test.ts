import { gunzipSync } from "node:zlib";
import {
  hashRailwayLocalContext,
  prepareRailwayLocalContext,
} from "@alchemy.run/railway/local-context";
import { expect, layer } from "@alchemy.run/test";
import { BunServices } from "@effect/platform-bun";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Result from "effect/Result";

// A pnpm workspace whose packages depend on each other: `a/node_modules/b`
// links to `b`, and `b/node_modules/a` back to `a`, a symlink cycle.
const makeWorkspace = Effect.fn(function* (ignore: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = yield* fs.makeTempDirectoryScoped({ prefix: "alchemy-railway-context-" });
  yield* fs.writeFileString(path.join(root, "Dockerfile"), "FROM scratch\nCOPY . /app\n");
  yield* fs.writeFileString(path.join(root, ".dockerignore"), ignore);
  for (const [name, dependency] of [
    ["a", "b"],
    ["b", "a"],
  ] as const) {
    const modules = path.join(root, "packages", name, "node_modules");
    yield* fs.makeDirectory(modules, { recursive: true });
    yield* fs.writeFileString(path.join(root, "packages", name, "index.js"), name);
    yield* fs.symlink(`../../${dependency}`, path.join(modules, dependency));
  }
  return { root, fs, path };
});

layer(BunServices.layer)("Railway local context", (test) => {
  test.effect(
    "prunes ignored node_modules without following symlink cycles",
    () =>
      Effect.gen(function* () {
        const { root, fs, path } = yield* makeWorkspace("**/node_modules\n");
        const reads: string[] = [];
        const guarded: FileSystem.FileSystem = {
          ...fs,
          readDirectory: (directory, options) => {
            reads.push(path.relative(root, directory));
            return fs.readDirectory(directory, options);
          },
          readDirectoryEntries: (directory) => {
            reads.push(path.relative(root, directory));
            return fs.readDirectoryEntries(directory);
          },
        };

        const hash = yield* hashRailwayLocalContext({ context: root }).pipe(
          Effect.provideService(FileSystem.FileSystem, guarded),
        );
        expect(hash).toMatch(/^[0-9a-f]{16}$/);
        expect(reads.filter((read) => read.includes("node_modules"))).toEqual([]);

        const prepared = yield* prepareRailwayLocalContext({ context: root });
        expect(prepared.codeHash).toBe(hash);
      }).pipe(Effect.scoped),
    { tags: ["unit", "provider:railway", "local"] },
  );

  test.effect(
    "uploads a directory whose contents are ignored as an empty directory",
    () =>
      Effect.gen(function* () {
        const { root, fs, path } = yield* makeWorkspace("**/node_modules\ncache/**\n");
        yield* fs.makeDirectory(path.join(root, "cache", "sub"), { recursive: true });
        yield* fs.writeFileString(path.join(root, "cache", "sub", "data"), "ignored");

        const prepared = yield* prepareRailwayLocalContext({ context: root });
        const tarball = yield* prepared.pack("test-service");
        const tar = yield* Effect.sync(() => gunzipSync(tarball).toString("latin1"));
        expect(tar).toContain("cache/\0");
        expect(tar).not.toContain("cache/sub");
      }).pipe(Effect.scoped),
    { tags: ["unit", "provider:railway", "local"] },
  );

  test.effect(
    "rejects a symlink the upload would include",
    () =>
      Effect.gen(function* () {
        const { root } = yield* makeWorkspace("");
        const result = yield* Effect.result(hashRailwayLocalContext({ context: root }));
        expect(Result.isFailure(result) && result.failure._tag).toBe(
          "Railway.ServiceContextSymlinkUnsupported",
        );
      }).pipe(Effect.scoped),
    { tags: ["unit", "provider:railway", "local"] },
  );

  test.effect(
    "hashes and packs a Dockerfile-less Railpack context when allowNoDockerfile is true",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "alchemy-railway-website-ctx-" });
        yield* fs.makeDirectory(path.join(root, "dist"), { recursive: true });
        yield* fs.writeFileString(
          path.join(root, "railpack.json"),
          JSON.stringify({
            steps: { build: { commands: ["echo ready"] } },
            deploy: { inputs: [{ local: true, include: ["dist"] }] },
          }),
        );
        yield* fs.writeFileString(path.join(root, "dist", "index.html"), "<h1>v1</h1>");

        const rejected = yield* Effect.result(hashRailwayLocalContext({ context: root }));
        expect(Result.isFailure(rejected) && rejected.failure._tag).toBe(
          "Railway.ServiceContextPathInvalid",
        );

        const hash1 = yield* hashRailwayLocalContext({
          context: root,
          allowNoDockerfile: true,
        });
        expect(hash1).toMatch(/^[0-9a-f]{16}$/);

        const prepared = yield* prepareRailwayLocalContext({
          context: root,
          allowNoDockerfile: true,
        });
        expect(prepared.codeHash).toBe(hash1);
        expect(prepared.dockerfilePath).toBeUndefined();

        const tarball = yield* prepared.pack("test-service");
        const tar = yield* Effect.sync(() => gunzipSync(tarball).toString("latin1"));
        expect(tar).toContain("railpack.json\0");
        expect(tar).toContain("dist/index.html\0");

        yield* fs.writeFileString(path.join(root, "dist", "index.html"), "<h1>v2</h1>");
        const hash2 = yield* hashRailwayLocalContext({
          context: root,
          allowNoDockerfile: true,
        });
        expect(hash2).not.toBe(hash1);
      }).pipe(Effect.scoped),
    { tags: ["unit", "provider:railway", "local"] },
  );
});

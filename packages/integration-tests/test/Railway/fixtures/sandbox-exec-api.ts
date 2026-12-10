import * as Railway from "@alchemy.run/railway";
import * as Effect from "effect/Effect";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Option from "effect/Option";
import { Partition, Site } from "./suite-env.ts";

export { Partition, Site };

export const EXEC_MARKER = "exec-from-railway-service";

/** The Sandbox {@link SandboxExecApi} runs commands in. */
export const Box = Railway.Sandbox("ExecBox", {
  environment: Partition,
  idleTimeoutMinutes: 10,
});

/**
 * HTTP Service that runs a command in {@link Box} through
 * {@link Railway.Exec} and returns its output, the shape of Railway's
 * sandbox quickstart.
 */
export default class SandboxExecApi extends Railway.Service<SandboxExecApi>()(
  "SandboxExecApi",
  {
    project: Site,
    environment: Partition,
    main: import.meta.url,
    port: 3000,
  },
  Effect.gen(function* () {
    const credentials = yield* Effect.serviceOption(Railway.Credentials).pipe(
      Effect.flatMap((opt) =>
        Option.isSome(opt) ? opt.value.pipe(Effect.option) : Effect.succeed(Option.none()),
      ),
    );
    const run = yield* Railway.Exec(
      Box,
      Option.isSome(credentials)
        ? { token: credentials.value.token, tokenKind: credentials.value.tokenKind }
        : undefined,
    );

    return {
      fetch: Effect.gen(function* () {
        const request = yield* HttpServerRequest;
        const path = new URL(request.url, "http://service").pathname;
        if (path === "/health" || path === "/") {
          return yield* HttpServerResponse.json({ ok: true });
        }
        if (path === "/exec") {
          const result = yield* run({ command: `echo ${EXEC_MARKER}` });
          return yield* HttpServerResponse.json({
            exitCode: result.exitCode,
            stdout: result.stdout,
          });
        }
        return yield* HttpServerResponse.json({ ok: false }, { status: 404 });
      }).pipe(
        Effect.catch((error) =>
          HttpServerResponse.json({ ok: false, error: String(error) }, { status: 500 }),
        ),
      ),
    };
  }).pipe(Effect.provide(Railway.ExecHttp)),
) {}

import * as Railway from "@alchemy.run/railway";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import { Partition, Site } from "./suite-env.ts";

export { Partition, Site };

export const GATEWAY_MARKER = "exec-via-railway-sandbox-gateway";

/** Declared Sandbox reached exclusively through {@link Railway.SandboxGateway}. */
export const GatewayBox = Railway.Sandbox("GatewayBox", {
  environment: Partition,
  idleTimeoutMinutes: 10,
});

/**
 * Caller Service whose `ConnectSandbox` binding runs inside a dedicated
 * `Railway.SandboxGateway` Service so Railway credentials stay off this host.
 */
export default class SandboxGatewayCaller extends Railway.Service<SandboxGatewayCaller>()(
  "SandboxGatewayCaller",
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
    const box = yield* Railway.ConnectSandbox(
      GatewayBox,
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
        if (path === "/check") {
          const result = yield* box.exec(`echo ${GATEWAY_MARKER}`);
          const projectToken = yield* Config.option(Config.String("RAILWAY_TOKEN")).pipe(
            Effect.orElseSucceed(() => Option.none()),
          );
          const apiToken = yield* Config.option(Config.String("RAILWAY_API_TOKEN")).pipe(
            Effect.orElseSucceed(() => Option.none()),
          );
          const boundToken = yield* Config.option(
            Config.String("RAILWAY_SANDBOX_GATEWAYBOX_TOKEN"),
          ).pipe(Effect.orElseSucceed(() => Option.none()));
          const hasSecret = (opt: Option.Option<string>) =>
            Option.isSome(opt) && opt.value.trim().length > 0;
          return yield* HttpServerResponse.json({
            exitCode: result.exitCode,
            stdout: result.stdout,
            callerHasToken: hasSecret(projectToken) || hasSecret(apiToken) || hasSecret(boundToken),
          });
        }
        return yield* HttpServerResponse.json({ ok: false }, { status: 404 });
      }).pipe(
        Effect.catch((error) =>
          HttpServerResponse.json({ ok: false, error: String(error) }, { status: 500 }),
        ),
      ),
    };
  }).pipe(
    Effect.provide(
      Railway.ConnectSandboxHttp.pipe(
        Layer.provide(Railway.SandboxGateway({ project: Site, environment: Partition })),
      ),
    ),
  ),
) {}

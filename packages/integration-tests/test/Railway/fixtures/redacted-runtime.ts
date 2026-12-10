import { Service } from "@alchemy.run/railway/Service";
import { Random } from "alchemy/Random";
import { sha256 } from "alchemy/Util/sha256";
import * as Config from "effect/Config";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import { Partition, Site } from "./suite-env.ts";

export { Site };

/** A Redacted value the Service reads through its runtime context. */
export const RuntimeSecret = Random("RuntimeSecret", { bytes: 16 });

export const PLAIN_ENV = { PLAIN_TEXT: "plain-text", PLAIN_SECRET: Redacted.make("plain-secret") };

// The raw environment, not the runtime's provider, which would unwrap a Redacted marker.
const plainEnv = (name: keyof typeof PLAIN_ENV) =>
  Config.option(Config.String(name)).pipe(
    Effect.map(Option.getOrNull),
    Effect.provideService(ConfigProvider.ConfigProvider, ConfigProvider.fromEnv()),
    Effect.orDie,
  );

/**
 * Reports whether the runtime-context value came back `Redacted` and the
 * SHA-256 of its text, plus what `process.env` holds for plain `env`.
 */
export default class RedactedRuntimeApi extends Service<RedactedRuntimeApi>()(
  "RedactedRuntimeApi",
  { project: Site, environment: Partition, main: import.meta.url, port: 3000, env: PLAIN_ENV },
  Effect.gen(function* () {
    const secret = yield* RuntimeSecret;
    const text = yield* secret.text;
    return {
      fetch: Effect.gen(function* () {
        const value: unknown = yield* text;
        const raw = Redacted.isRedacted(value) ? Redacted.value(value) : value;
        const digest = typeof raw === "string" ? yield* sha256(raw) : null;
        const plainText = yield* plainEnv("PLAIN_TEXT");
        const plainSecret = yield* plainEnv("PLAIN_SECRET");
        return yield* HttpServerResponse.json({
          isRedacted: Redacted.isRedacted(value),
          sha256: digest,
          plainText,
          plainSecret,
        });
      }),
    };
  }),
) {}

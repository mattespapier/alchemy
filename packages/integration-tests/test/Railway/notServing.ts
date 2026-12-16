import * as Data from "effect/Data";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import type * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Schedule from "effect/Schedule";

/** A deployed Service or Function answered, but not with what the test expects yet. */
export class NotServing extends Data.TaggedError("NotServing")<{ status: number; body: string }> {
  override get message() {
    return `status ${this.status}: ${this.body}`;
  }
}

const readJson = (res: HttpClientResponse.HttpClientResponse): Effect.Effect<unknown, NotServing> =>
  res.json.pipe(
    Effect.catch(() => Effect.fail(new NotServing({ status: res.status, body: "" }))),
    Effect.flatMap((body) =>
      res.status === 200
        ? Effect.succeed(body)
        : Effect.fail(new NotServing({ status: res.status, body: JSON.stringify(body) })),
    ),
  );

/** Poll a deployed Railway Service JSON endpoint until it answers 200. */
export const getJson = (
  url: string,
  path: string,
  options?: { readonly maxDuration?: Duration.Input; readonly times?: number },
) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    return yield* client.get(`${url}${path}`).pipe(
      Effect.timeoutOrElse({
        duration: "30 seconds",
        orElse: () => Effect.fail(new NotServing({ status: 0, body: "timeout" })),
      }),
      Effect.flatMap(readJson),
      Effect.mapError((e) =>
        e instanceof NotServing ? e : new NotServing({ status: 0, body: String(e) }),
      ),
      Effect.retry({
        while: (e) => e.status === 0 || e.status === 404 || e.status === 502 || e.status === 503,
        schedule: Schedule.exponential("500 millis").pipe(
          Schedule.upTo({ duration: options?.maxDuration ?? "60 seconds" }),
        ),
        times: options?.times ?? 12,
      }),
    );
  });

/** A deploy step failed; carries the deployment's build and deploy logs. */
export class DeploymentFailed extends Data.TaggedError("DeploymentFailed")<{
  reason: string;
  build: ReadonlyArray<string>;
  deploy: ReadonlyArray<string>;
}> {
  override get message() {
    return [
      this.reason,
      "--- build logs ---",
      ...this.build,
      "--- deploy logs ---",
      ...this.deploy,
    ].join("\n");
  }
}

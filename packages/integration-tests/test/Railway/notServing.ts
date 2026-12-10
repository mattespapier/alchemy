import * as Data from "effect/Data";

/** A deployed Service or Function answered, but not with what the test expects yet. */
export class NotServing extends Data.TaggedError("NotServing")<{ status: number; body: string }> {
  override get message() {
    return `status ${this.status}: ${this.body}`;
  }
}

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

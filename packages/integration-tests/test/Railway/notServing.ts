import * as Data from "effect/Data";

/** A deployed Service or Function answered, but not with what the test expects yet. */
export class NotServing extends Data.TaggedError("NotServing")<{ status: number; body: string }> {
  override get message() {
    return `status ${this.status}: ${this.body}`;
  }
}

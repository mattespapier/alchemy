import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Result from "effect/Result";

const DOMAIN_DELETE_RESENDS = 3;
const IN_PROGRESS_RESENDS = 5;

/**
 * Send a domain delete mutation, handling Railway's intermittent
 * `RailwayDomainDeleteFailed` (`"Failed to delete <service|custom> domain, please try again"`)
 * and `RailwayOperationInProgress` (`"An operation is already in progress"`).
 * Railway can return either error even when the delete is already underway
 * asynchronously, so live state (`isAbsent`) is checked first before sleeping
 * and resending on a bounded schedule.
 */
export const deleteDomainRetrying = Effect.fn(function* <
  A,
  E extends { readonly _tag: string },
  R,
  EO,
  RO,
>(input: {
  send: Effect.Effect<A, E, R>;
  isAbsent: Effect.Effect<boolean, EO, RO>;
  inProgressRetries?: { readonly times: number; readonly delay: Duration.Input };
}) {
  let deleteResends = 0;
  let inProgressResends = 0;
  for (;;) {
    const sent = yield* Effect.result(input.send);
    if (Result.isSuccess(sent)) return;
    const tag = sent.failure._tag;
    if (tag !== "RailwayDomainDeleteFailed" && tag !== "RailwayOperationInProgress") {
      return yield* Effect.fail(sent.failure);
    }
    const gone = yield* Effect.result(input.isAbsent);
    if (Result.isFailure(gone)) return yield* Effect.fail(sent.failure);
    if (gone.success) return;
    if (tag === "RailwayOperationInProgress") {
      const limit = input.inProgressRetries?.times ?? IN_PROGRESS_RESENDS;
      if (inProgressResends >= limit) {
        return yield* Effect.fail(sent.failure);
      }
      const delay = input.inProgressRetries?.delay ?? Duration.seconds(2);
      inProgressResends++;
      yield* Effect.sleep(delay);
    } else {
      if (deleteResends >= DOMAIN_DELETE_RESENDS) {
        return yield* Effect.fail(sent.failure);
      }
      yield* Effect.sleep(Duration.seconds(2 ** deleteResends));
      deleteResends++;
    }
  }
});

import { Service } from "@alchemy.run/railway/Service";
import type * as Effect from "effect/Effect";

export class BucketApi extends Service<BucketApi>()("BucketApi") {
  ping!: () => Effect.Effect<string>;
}

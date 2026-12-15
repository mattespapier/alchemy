import * as Railway from "@alchemy.run/railway";
import * as Effect from "effect/Effect";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { Partition, Site } from "./suite-env.ts";
import { Data, VOLUME_PORT } from "./volume-api.ts";

export const MOVED_PATH = "/mnt/moved";

/**
 * The `VolumeApi` Service with its {@link Railway.MountVolume} moved to
 * {@link MOVED_PATH}: same Service, same Volume, another mount path.
 */
export default class VolumeApiMoved extends Railway.Service<VolumeApiMoved>()(
  "VolumeApi",
  {
    project: Site,
    environment: Partition,
    main: import.meta.url,
    port: VOLUME_PORT,
  },
  Effect.gen(function* () {
    const mount = yield* Railway.MountVolume(Data, { path: MOVED_PATH });
    return {
      fetch: Effect.gen(function* () {
        yield* HttpServerRequest;
        return yield* HttpServerResponse.json({ ok: true, path: mount.path });
      }),
    };
  }).pipe(Effect.provide(Railway.MountVolumeLive)),
) {}

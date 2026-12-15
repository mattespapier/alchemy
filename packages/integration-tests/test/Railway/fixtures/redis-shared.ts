import { Redis } from "@alchemy.run/railway/Redis";
import { ActivePartition, Site } from "./suite-env.ts";

export { Site };

export const Cache = Redis("Cache", {
  project: Site,
  environment: ActivePartition,
});

export const REDIS_KEY = "alchemy-marker";
export const REDIS_VALUE = "hello-from-redis";
export const SESSIONS_VALUE = "hello-from-sessions";

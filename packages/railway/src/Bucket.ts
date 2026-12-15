import { Query, type UnwrapPlan } from "@distilled.cloud/core/query";
import {
  Railway,
  type Bucket as RailwayBucket,
  type BucketS3CompatibleCredentials,
} from "@distilled.cloud/railway";
import { Unowned, stripUnowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import {
  environmentPatchCommit,
  projectBuckets,
  projectEnvironments,
  readEnvironmentConfig,
  waitUntilDeleted,
  placementChanged,
  environmentIdOf,
  projectIdOf,
} from "./GraphQL.ts";
import {
  type BucketInstanceConfig,
  type EnvironmentConfigShape,
  parseEnvironmentConfig,
} from "./internal/environmentPatch.ts";
import * as ownership from "./internal/ownershipClaims.ts";
import { refuseRacedCreate, resolveRacedCreate } from "./internal/racedCreate.ts";
import { createRailwayName, matchesAlchemyPhysicalName, sanitizeRailwayName } from "./Metadata.ts";
import { listInOwnedProjects, type Project, type ProjectRef } from "./Project.ts";
import type { Providers } from "./Providers.ts";
import { withEnvironmentConfigLock } from "./transient.ts";

const bucketFields = <E>(bucket: Query<RailwayBucket, E>) => ({
  id: bucket.id,
  name: bucket.name,
  projectId: bucket.projectId,
  createdAt: bucket.createdAt,
});
const credentialsFields = <E>(credentials: Query<BucketS3CompatibleCredentials, E>) => ({
  accessKeyId: credentials.accessKeyId,
  bucketName: credentials.bucketName,
  endpoint: credentials.endpoint,
  region: credentials.region,
  secretAccessKey: credentials.secretAccessKey,
  urlStyle: credentials.urlStyle,
});
type CloudBucket = UnwrapPlan<ReturnType<typeof bucketFields>>;
type BucketS3CredentialsResultItem = UnwrapPlan<ReturnType<typeof credentialsFields>>;

const readBucketS3Credentials = Query.fn(
  (input: { bucketId: string; environmentId: string; projectId: string }) =>
    Railway.bucketS3Credentials(input).pipe(Query.map(credentialsFields)),
);

const bucketCreate = Query.fn((input: { projectId: string; name: string }) =>
  bucketFields(Railway.bucketCreate({ input })),
);

const bucketUpdate = Query.fn((id: string, name: string) =>
  bucketFields(Railway.bucketUpdate({ id, input: { name } })),
);

/**
 * A resource-valued prop: the resource itself, or an Effect that produces
 * it (so `yield* Project(...)` and `Project(...)` both type-check).
 */
type Ref<T> = T | Effect.Effect<T, never, Providers>;

/**
 * Environment identity a Bucket instance is deployed into. Accepts a
 * `Railway.Project` (its primary environment), a `Railway.Environment`,
 * or an `{ environmentId }` stub.
 */
export type BucketEnvironment = { readonly environmentId: string };

/** Default Railway bucket region (US West). A Bucket cannot change region. */
export const DEFAULT_BUCKET_REGION = "sjc";

/**
 * The regions a Railway bucket can be created in: `sjc` (US West,
 * California), `iad` (US East, Virginia), `ams` (EU West, Amsterdam) and
 * `sin` (Asia Pacific, Singapore).
 */
export const BUCKET_REGIONS = ["sjc", "iad", "ams", "sin"] as const;

export interface BucketProps {
  /**
   * Parent Railway Project, or a {@link ProjectRef} (`{ projectId, environmentId }`)
   * for a project made outside this stack. Changing it replaces the Bucket and
   * deletes its objects.
   */
  project: Ref<Project | ProjectRef>;
  /**
   * Environment to deploy the bucket instance into. Accepts a
   * `Railway.Project` (primary environment), a `Railway.Environment`, or
   * `{ environmentId }`. Changing it replaces the Bucket and deletes its objects.
   *
   * @default the project's primary environment, or the supplied `ProjectRef.environmentId`
   */
  environment?: Ref<BucketEnvironment>;
  /**
   * Display name. Unique per project. If omitted, a unique name is
   * generated from the stack, stage and logical ID. Changing it updates
   * in place via `bucketUpdate`. The S3 API name is this plus a hash
   * (`s3BucketName`).
   *
   * @default generated from the stack, stage and logical ID
   */
  name?: string;
  /**
   * Bucket region: `sjc`, `iad`, `ams` or `sin`. Another value fails with
   * `Railway.BucketRegionInvalid`. A change fails with
   * `Railway.BucketRegionImmutable`.
   *
   * @default "sjc"
   */
  region?: string;
}

export type Bucket = Resource<
  "Railway.Bucket",
  BucketProps,
  {
    /** Railway bucket id. */
    bucketId: string;
    /** Display name (unique per project). */
    name: string;
    /** Parent Railway project id. */
    projectId: string;
    /** Environment the instance is deployed in. */
    environmentId: string;
    /** Railway region code (`sjc`, `iad`, `ams`, `sin`). */
    region: string | undefined;
    /** Globally unique S3 bucket name (`{name}-{hash}`). */
    s3BucketName: string | undefined;
    /** S3 API endpoint (`https://t3.storageapi.dev`). */
    endpoint: string | undefined;
    /** S3 URL style (`virtual` or `path`). */
    urlStyle: string | undefined;
    /** S3 region reported by credentials (often `auto`). */
    s3Region: string | undefined;
    /**
     * S3 access key id from `bucketS3Credentials`. Never logged.
     */
    accessKeyId: Redacted.Redacted<string> | undefined;
    /**
     * S3 secret access key from `bucketS3Credentials`. Never logged.
     */
    secretAccessKey: Redacted.Redacted<string> | undefined;
    /** RFC3339 creation timestamp. */
    createdAt: string;
  },
  never,
  Providers,
  BucketLookup
>;

/**
 * Props for {@link Bucket.lookup}: find a bucket this stack
 * doesn't manage by its project, environment and id.
 */
export interface BucketLookup {
  /** Railway project id. */
  projectId: string;
  /** Railway environment id. */
  environmentId: string;
  /** Railway bucket id. */
  bucketId: string;
}

const resolveBucketProps = (
  props: BucketProps | Effect.Effect<BucketProps, never, Providers>,
): Effect.Effect<BucketProps, never, Providers> =>
  Effect.gen(function* () {
    const resolved = Effect.isEffect(props) ? yield* props : props;
    if (globalThis.__ALCHEMY_RUNTIME__) return resolved;
    const project = Effect.isEffect(resolved.project)
      ? yield* resolved.project as Effect.Effect<Project | ProjectRef, never, Providers>
      : resolved.project;
    const environment =
      resolved.environment === undefined
        ? undefined
        : Effect.isEffect(resolved.environment)
          ? yield* resolved.environment as Effect.Effect<BucketEnvironment, never, Providers>
          : resolved.environment;
    return { ...resolved, project, environment };
  });

const BucketResource = Resource<Bucket>("Railway.Bucket");

/**
 * A Railway.Bucket is S3-compatible object storage in a Project. Each
 * environment gets its own isolated instance and credentials. Bind
 * {@link PutObject} / {@link GetObject} (and the other S3 object ops) in
 * Service init — Alchemy injects the endpoint and credentials.
 *
 * Railway has no labels. Ownership is stamped into the display name via
 * `createPhysicalName`. `name` updates in place. Changing `project` or
 * `environment` replaces the Bucket. Changing `region` fails.
 *
 * Railway has no bucket delete. Destroying a Bucket deletes its instance and
 * objects from the environment; the project keeps an empty row under the same
 * name. Redeploying a Bucket deleted outside Alchemy creates a new bucket with
 * a new `bucketId` and keys, and the old objects do not come back. To keep
 * them, restore the bucket from the dashboard's Activity feed within 52 hours.
 *
 * :::caution[A bound Service gets the bucket's full keys]
 * Railway issues one read-write key pair per bucket instance and has no
 * scoped keys. Binding any operation, a read included, hands the Service
 * keys that can read, write and delete every object.
 * :::
 *
 * @see https://docs.railway.com/storage-buckets
 *
 * ### Create a Bucket
 * Pass a Project. Alchemy generates a unique name and deploys to the
 * project's primary environment in `sjc`.
 *
 * **Example:** Generated name
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const data = yield* Railway.Bucket("Data", { project: site });
 * ```
 *
 * :::caution[Changing `project` replaces the Bucket]
 * The Bucket is created in the new Project. The old Bucket's instance is
 * deleted with every object in it; copy the objects across first.
 * :::
 *
 * ### A stable name
 * Pass `name` when you need a stable display name. The S3 API name is
 * this plus a short hash (`s3BucketName`).
 *
 * **Example:** Explicit name
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const data = yield* Railway.Bucket("Data", {
 *   project: site,
 *   name: "uploads",
 * });
 * ```
 *
 * ### Region
 * Omit `region` to use `sjc`. It cannot be changed later.
 *
 * **Example:** Pin a region
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const data = yield* Railway.Bucket("Data", {
 *   project: site,
 *   region: "iad",
 * });
 * ```
 *
 * :::caution[Changing `region` fails]
 * Railway cannot move a bucket, so the deploy fails with
 * `Railway.BucketRegionImmutable`. To move the data, copy it to a second
 * Bucket in the new region.
 * :::
 *
 * ### Environment
 * Defaults to the Project's primary environment. Pass a
 * `Railway.Environment` (or `{ environmentId }`) to target another one.
 *
 * **Example:** Extra environment
 * ```typescript
 * const site = yield* Railway.Project("Site");
 * const staging = yield* Railway.Environment("Staging", { project: site });
 * const data = yield* Railway.Bucket("StagingData", {
 *   project: site,
 *   environment: staging,
 * });
 * ```
 *
 * :::caution[Changing `environment` replaces the Bucket]
 * The Bucket instance is created in the new environment. The old
 * instance is deleted with every object in it; copy the objects across
 * first.
 * :::
 *
 * ### Put and get objects
 * Railway buckets speak the S3 API. Bind {@link PutObject} /
 * {@link GetObject} in Service init.
 *
 * **Example:** Put an object from a Service
 * ```typescript
 * import * as Effect from "effect/Effect";
 * import * as HttpServerResponse from "effect/http/HttpServerResponse";
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Data = Railway.Bucket("Data", { project: Site });
 *
 * export default class Api extends Railway.Service<Api>()(
 *   "Api",
 *   { project: Site, main: import.meta.url },
 *   Effect.gen(function* () {
 *     const putObject = yield* Railway.PutObject(Data);
 *     const getObject = yield* Railway.GetObject(Data);
 *
 *     return {
 *       fetch: Effect.gen(function* () {
 *         yield* putObject({
 *           Key: "hello.txt",
 *           Body: "hello",
 *           ContentType: "text/plain",
 *         });
 *         const obj = yield* getObject({ Key: "hello.txt" });
 *         return yield* HttpServerResponse.json({ ok: obj.ETag !== undefined });
 *       }),
 *     };
 *   }).pipe(Effect.provide([Railway.PutObjectHttp, Railway.GetObjectHttp])),
 * ) {}
 * ```
 *
 * ### Protecting the data
 * Moving a Bucket to another project or environment replaces it, and the old
 * one is deleted with its objects. `RemovalPolicy.protect()` (from
 * `alchemy/RemovalPolicy`) fails any plan that would replace or delete it.
 * `RemovalPolicy.retain()` keeps the bucket on Railway when the stack stops
 * managing it.
 *
 * **Example:** Protect it in production
 * ```typescript
 * const data = yield* Railway.Bucket("Data", { project: site }).pipe(
 *   RemovalPolicy.protect(stack.stage === "prod"),
 * );
 * ```
 *
 * **Example:** Keep it when it leaves the stack
 * ```typescript
 * const data = yield* Railway.Bucket("Data", { project: site }).pipe(
 *   RemovalPolicy.retain(),
 * );
 * ```
 *
 * ### Module-scope declarations
 * Declare the Project once. Pass it into every child. Resource-valued
 * props accept the resource or an Effect producing it.
 *
 * **Example:** Module-scope Bucket
 * ```typescript
 * // src/data.ts
 * import * as Railway from "@alchemy.run/railway";
 *
 * export const Site = Railway.Project("Site");
 * export const Data = Railway.Bucket("Data", { project: Site });
 * ```
 *
 * ### Railway Infrastructure as Code ownership <!-- api-prose -->
 * Alchemy claims the Bucket at `bucket.<name>` under this stage's named
 * partial, `alchemy-<stack>-<stage>-<hash>`, so `railway config apply`
 * leaves it alone. An address another partial claims fails with
 * `Railway.OwnershipConflict`, and an existing Bucket with no state under
 * a foreign claim is taken over only with `--adopt`, which also moves the
 * claim to this stage. The claim shows in `railway config partials list`.
 * Destroy releases it. Releasing needs environment `ADMIN`: without it the
 * claim stays, and the destroy logs the `railway config partials release`
 * command an admin can run.
 *
 * ### Looking up an existing bucket
 * `Bucket.lookup` references a bucket Alchemy doesn't manage (created in
 * the Railway dashboard or by another stack). It is read during
 * plan/deploy, never created, updated or deleted.
 *
 * **Example:** Reference an existing bucket
 * ```typescript
 * const assets = Railway.Bucket.lookup({
 *   projectId: "a1b2c3d4-…",
 *   environmentId: "e5f6a7b8-…",
 *   bucketId: "c9d0e1f2-…",
 * });
 * ```
 *
 * @resource
 * @product Bucket
 */
export const Bucket: typeof BucketResource = Object.assign(
  (id: string, props: BucketProps | Effect.Effect<BucketProps, never, Providers>) =>
    BucketResource(id, resolveBucketProps(props)),
  BucketResource,
);

export class BucketNotCreated extends Data.TaggedError("Railway.BucketNotCreated")<{
  resourceName: string;
  projectId: string;
}> {
  override get message(): string {
    return `Railway did not return a bucket named "${this.resourceName}" in project ${this.projectId} after creating it.`;
  }
}

/** Railway did not return S3 credentials for a Bucket after deploying it. */
export class BucketCredentialsMissing extends Data.TaggedError("Railway.BucketCredentialsMissing")<{
  /** Railway bucket id. */
  bucketId: string;
  /** Environment the bucket instance lives in. */
  environmentId: string;
  /** Railway project id. */
  projectId: string;
}> {
  override get message(): string {
    return `Railway did not return S3 credentials for bucket ${this.bucketId} in environment ${this.environmentId} (project ${this.projectId}).`;
  }
}

/**
 * A region change on a Bucket. Railway cannot move a bucket, and replacing it
 * would delete its objects.
 */
export class BucketRegionImmutable extends Data.TaggedError("Railway.BucketRegionImmutable")<{
  /** Railway bucket id. */
  bucketId: string;
  /** Region the bucket is in. */
  region: string;
  /** Region the props ask for. */
  requested: string;
}> {
  override get message(): string {
    return `Railway cannot move bucket ${this.bucketId} from region "${this.region}" to "${this.requested}", and replacing it would delete its objects. Keep region "${this.region}", or create a new Bucket in "${this.requested}" and copy the objects across.`;
  }
}

/** A Bucket region Railway does not offer; see {@link BUCKET_REGIONS}. */
export class BucketRegionInvalid extends Data.TaggedError("Railway.BucketRegionInvalid")<{
  /** Region the props ask for. */
  region: string;
}> {
  override get message(): string {
    return `Invalid Railway bucket region "${this.region}". Valid regions: ${BUCKET_REGIONS.join(", ")}.`;
  }
}

export class BucketProjectRequired extends Data.TaggedError("Railway.BucketProjectRequired")<{
  message: string;
}> {}

export class BucketEnvironmentRequired extends Data.TaggedError(
  "Railway.BucketEnvironmentRequired",
)<{ message: string }> {}

const redact = (
  value: string | Redacted.Redacted<string> | undefined,
): Redacted.Redacted<string> | undefined => {
  if (value === undefined) return undefined;
  const secret = typeof value === "string" ? Redacted.make(value) : value;
  return Redacted.value(secret).length > 0 ? secret : undefined;
};

/** Railway marks `secretAccessKey` sensitive, so it already arrives `Redacted`. */
const nonEmpty = (
  value: Redacted.Redacted<string> | undefined,
): Redacted.Redacted<string> | undefined =>
  value !== undefined && Redacted.value(value).length > 0 ? value : undefined;

const keepSecret = (
  next: Redacted.Redacted<string> | undefined,
  previous: Redacted.Redacted<string> | undefined,
): Redacted.Redacted<string> | undefined => next ?? previous;

const instanceOf = (
  config: EnvironmentConfigShape,
  bucketId: string,
): BucketInstanceConfig | undefined => {
  const row = config.buckets?.[bucketId];
  if (row === undefined || row === null) return undefined;
  return row;
};

const isDeployed = (config: EnvironmentConfigShape, bucketId: string) => {
  const row = instanceOf(config, bucketId);
  return row !== undefined && row.isDeleted !== true;
};

const toAttrs = (
  bucket: CloudBucket,
  extra: {
    environmentId: string;
    region?: string;
    credentials?: BucketS3CredentialsResultItem;
    previous?: Partial<Bucket["Attributes"]>;
  },
): Bucket["Attributes"] => ({
  bucketId: bucket.id,
  name: bucket.name,
  projectId: bucket.projectId,
  environmentId: extra.environmentId,
  region: extra.region ?? extra.previous?.region,
  s3BucketName: extra.credentials?.bucketName ?? extra.previous?.s3BucketName,
  endpoint: extra.credentials?.endpoint ?? extra.previous?.endpoint,
  urlStyle: extra.credentials?.urlStyle ?? extra.previous?.urlStyle,
  s3Region: extra.credentials?.region ?? extra.previous?.s3Region,
  accessKeyId: keepSecret(redact(extra.credentials?.accessKeyId), extra.previous?.accessKeyId),
  secretAccessKey: keepSecret(
    nonEmpty(extra.credentials?.secretAccessKey),
    extra.previous?.secretAccessKey,
  ),
  createdAt: bucket.createdAt,
});

const resolveName = (id: string, name: string | undefined, existing?: string) =>
  Effect.gen(function* () {
    if (name !== undefined) return sanitizeRailwayName(name);
    if (existing !== undefined) return existing;
    return yield* createRailwayName(id);
  });

const listProjectBuckets = (projectId: string) =>
  projectBuckets(projectId, bucketFields).pipe(
    Effect.catchTag("RailwayNotFound", () => Effect.succeed([] as CloudBucket[])),
  );

const findInProject = (projectId: string, match: (bucket: CloudBucket) => boolean) =>
  listProjectBuckets(projectId).pipe(Effect.map((buckets) => buckets.find(match)));

const getEnvironmentConfig = (
  environmentId: string,
  projectId: string,
  options?: { readonly retryNotFound?: boolean },
) => {
  const read = readEnvironmentConfig({ id: environmentId, projectId }).pipe(
    Effect.map((env) => parseEnvironmentConfig(env.config)),
  );
  const retried =
    options?.retryNotFound === false
      ? read
      : read.pipe(
          Effect.retry({
            while: (e) => e._tag === "RailwayNotFound",
            times: 6,
            schedule: Schedule.spaced("2 seconds"),
          }),
        );
  return retried.pipe(
    Effect.catchTag("RailwayNotFound", () => Effect.succeed({} as EnvironmentConfigShape)),
  );
};

const deployOnce = Effect.fn(function* (input: {
  bucketId: string;
  environmentId: string;
  projectId: string;
  region: string;
  name: string;
  checkFirst?: boolean;
}) {
  if (input.checkFirst === true) {
    const config = yield* getEnvironmentConfig(input.environmentId, input.projectId, {
      retryNotFound: false,
    });
    if (isDeployed(config, input.bucketId)) {
      return instanceOf(config, input.bucketId);
    }
  }
  yield* withEnvironmentConfigLock(
    input.environmentId,
    environmentPatchCommit({
      environmentId: input.environmentId,
      commitMessage: `Alchemy: create bucket ${input.name}`,
      patch: { buckets: { [input.bucketId]: { region: input.region, isCreated: true } } },
    }),
  ).pipe(
    Effect.retry({
      while: (e) => e._tag === "RailwayNotFound",
      times: 6,
      schedule: Schedule.spaced("2 seconds"),
    }),
  );
  return yield* getEnvironmentConfig(input.environmentId, input.projectId, {
    retryNotFound: false,
  }).pipe(
    Effect.map((next) =>
      isDeployed(next, input.bucketId) ? instanceOf(next, input.bucketId) : undefined,
    ),
    Effect.repeat({
      schedule: Schedule.spaced("3 seconds"),
      until: (instance) => instance !== undefined,
      times: 4,
    }),
  );
});

const ensureDeployed = (input: {
  bucketId: string;
  environmentId: string;
  projectId: string;
  region: string;
  name: string;
}) =>
  Effect.suspend(() => {
    let attempt = 0;
    return Effect.suspend(() => deployOnce({ ...input, checkFirst: attempt++ > 0 })).pipe(
      Effect.repeat({
        until: (instance) => instance !== undefined,
        times: 3,
      }),
      Effect.filterOrFail(
        (instance): instance is BucketInstanceConfig => instance !== undefined,
        () => new BucketNotCreated({ resourceName: input.name, projectId: input.projectId }),
      ),
    );
  });

/**
 * Whether `bucketId` is still deployed in another live environment of `projectId`.
 * An environment whose config cannot be read counts as holding the bucket so a
 * live bucket in another environment is never silently renamed or hijacked.
 */
const deployedInOtherEnvironment = Effect.fn(function* (input: {
  readonly bucketId: string;
  readonly environmentId: string;
  readonly projectId: string;
}) {
  const environments = yield* projectEnvironments(input.projectId, (environment) => ({
    id: environment.id,
    deletedAt: environment.deletedAt,
  })).pipe(Effect.catchTag("RailwayNotFound", () => Effect.succeed([])));
  const others = environments.filter(
    (environment) => environment.deletedAt == null && environment.id !== input.environmentId,
  );
  if (others.length === 0) return false;
  const held = yield* Effect.forEach(
    others,
    (environment) =>
      getEnvironmentConfig(environment.id, input.projectId, { retryNotFound: false }).pipe(
        Effect.map((config) => isDeployed(config, input.bucketId)),
        Effect.catchTag("RailwayForbidden", () => Effect.succeed(true)),
      ),
    { concurrency: 4 },
  );
  return held.some(Boolean);
});

const recreateDeletedBucket = Effect.fn(function* (
  deleted: CloudBucket,
  input: {
    environmentId: string;
    projectId: string;
    name: string;
    logicalId: string;
    onCreated?: (bucketId: string) => void;
  },
) {
  if (
    yield* deployedInOtherEnvironment({
      bucketId: deleted.id,
      environmentId: input.environmentId,
      projectId: input.projectId,
    })
  ) {
    return yield* refuseRacedCreate(deleted, {
      name: input.name,
      resourceType: "Railway.Bucket",
      logicalId: input.logicalId,
    });
  }
  yield* bucketUpdate(deleted.id, `deleted-${deleted.id.slice(0, 8)}`);
  let made = yield* bucketCreate({ projectId: input.projectId, name: input.name });
  input.onCreated?.(made.id);
  if (made.name !== input.name) {
    made = yield* bucketUpdate(made.id, input.name);
  }
  return made;
});

/**
 * A bucket deleted from its environment keeps its project row and name but
 * ignores later deploys, so rename the dead row and create the bucket again.
 * Refuses without renaming if the bucket is still live in another environment.
 */
const replaceDeletedBucket = Effect.fn(function* (
  deleted: CloudBucket,
  input: {
    environmentId: string;
    projectId: string;
    region: string;
    name: string;
    logicalId: string;
    onCreated?: (bucketId: string) => void;
  },
) {
  const made = yield* recreateDeletedBucket(deleted, input);
  const deployed = yield* ensureDeployed({ bucketId: made.id, ...input });
  return { bucket: made, deployed };
});

const fetchCredentials = (input: { bucketId: string; environmentId: string; projectId: string }) =>
  readBucketS3Credentials({
    bucketId: input.bucketId,
    environmentId: input.environmentId,
    projectId: input.projectId,
  }).pipe(
    Effect.map((items) => items[0]),
    Effect.catchTag(
      ["RailwayNotFound", "RailwayBucketCredentialsNotReady"],
      () => Effect.undefined,
    ),
    Effect.repeat({
      schedule: Schedule.spaced("3 seconds"),
      until: (credentials) => credentials !== undefined,
      times: 4,
    }),
    Effect.filterOrFail(
      (credentials): credentials is BucketS3CredentialsResultItem => credentials !== undefined,
      () =>
        new BucketCredentialsMissing({
          bucketId: input.bucketId,
          environmentId: input.environmentId,
          projectId: input.projectId,
        }),
    ),
  );

const waitUntilGone = (input: { bucketId: string; projectId: string; environmentId: string }) =>
  waitUntilDeleted(
    "Bucket",
    input.bucketId,
    getEnvironmentConfig(input.environmentId, input.projectId, { retryNotFound: false }).pipe(
      Effect.map((config) => !isDeployed(config, input.bucketId)),
    ),
  );

/**
 * Observe a Bucket from its last known attributes or its props. `lookup`
 * passes the ids it was given as a partial `output`, as a refresh would.
 */
const readBucketAttributes = Effect.fn(function* ({
  id,
  olds,
  output,
}: {
  id: string;
  olds?: BucketProps;
  output?: Partial<Bucket["Attributes"]>;
}) {
  const projectId =
    output?.projectId ?? (olds !== undefined ? projectIdOf(olds.project) : undefined);
  const environmentId =
    output?.environmentId ??
    (olds !== undefined
      ? (environmentIdOf(olds.environment) ?? environmentIdOf(olds.project))
      : undefined);
  const name = yield* resolveName(id, olds?.name, output?.name);
  if (projectId === undefined) return undefined;

  const found =
    output?.bucketId !== undefined && output.bucketId.length > 0
      ? yield* findInProject(projectId, (bucket) => bucket.id === output.bucketId)
      : yield* findInProject(projectId, (bucket) => bucket.name === name);
  if (found === undefined) return undefined;

  const envId = environmentId ?? output?.environmentId ?? "";
  const config =
    envId.length > 0
      ? yield* getEnvironmentConfig(envId, projectId, { retryNotFound: false })
      : ({} as EnvironmentConfigShape);
  if (envId.length > 0 && !isDeployed(config, found.id)) {
    return undefined;
  }
  const attrs = toAttrs(found, {
    environmentId: envId,
    region: instanceOf(config, found.id)?.region ?? output?.region,
    previous: output,
  });
  if (output !== undefined) return attrs;
  const judged = yield* ownership.judgeFound(
    { kind: "bucket", environmentId: attrs.environmentId, name: attrs.name, id: attrs.bucketId },
    attrs,
  );
  if (judged !== undefined) return judged;
  return olds?.name === undefined && matchesAlchemyPhysicalName(found.name)
    ? attrs
    : Unowned(attrs);
});

export const BucketProvider = () =>
  Provider.succeed(Bucket, {
    stables: ["bucketId", "projectId", "environmentId", "createdAt"],
    nuke: { dependsOn: ["Railway.Project", "Railway.Environment", "Railway.Group"] },

    diff: Effect.fn(function* ({ news, olds, output }) {
      if (news === undefined || output === undefined) return undefined;
      if (placementChanged(news, output)) {
        return { action: "replace" as const };
      }
      const newsRegion = "region" in news ? news.region : undefined;
      const requestedRegion =
        newsRegion !== undefined
          ? isResolved(newsRegion)
            ? newsRegion
            : undefined
          : olds?.region !== undefined
            ? DEFAULT_BUCKET_REGION
            : undefined;
      if (
        requestedRegion !== undefined &&
        !(BUCKET_REGIONS as ReadonlyArray<string>).includes(requestedRegion)
      ) {
        return yield* new BucketRegionInvalid({ region: requestedRegion });
      }
      if (
        output.region !== undefined &&
        requestedRegion !== undefined &&
        requestedRegion !== output.region
      ) {
        return yield* new BucketRegionImmutable({
          bucketId: output.bucketId,
          region: output.region,
          requested: requestedRegion,
        });
      }
      return undefined;
    }),

    lookup: Effect.fn(function* ({ projectId, environmentId, bucketId }) {
      // The ids find it; an empty name only stops `read` deriving a physical
      // name, which needs a deploy's resource context. Railway answers an id
      // it doesn't know with Not Authorized, so that is a miss too.
      const attrs = yield* readBucketAttributes({
        id: bucketId,
        output: { projectId, environmentId, bucketId, name: "" },
      }).pipe(Effect.catchTag("RailwayForbidden", () => Effect.undefined));
      if (attrs === undefined) return undefined;
      // Railway reads S3 credentials back, so a looked-up bucket can be bound.
      const credentials = yield* fetchCredentials({ bucketId, environmentId, projectId });
      return {
        ...stripUnowned(attrs),
        s3BucketName: credentials.bucketName,
        endpoint: credentials.endpoint,
        urlStyle: credentials.urlStyle,
        s3Region: credentials.region,
        accessKeyId: redact(credentials.accessKeyId),
        secretAccessKey: nonEmpty(credentials.secretAccessKey),
      };
    }),

    read: readBucketAttributes,

    list: () =>
      listInOwnedProjects(
        "bucket",
        ({ project, environmentIds, owns }) =>
          Effect.gen(function* () {
            const buckets = (yield* listProjectBuckets(project.projectId)).filter((bucket) =>
              owns("bucket", bucket),
            );
            if (buckets.length === 0) return [];
            const nested = yield* Effect.forEach(environmentIds, (environmentId) =>
              getEnvironmentConfig(environmentId, project.projectId, {
                retryNotFound: false,
              }).pipe(
                Effect.map((config) =>
                  buckets
                    .filter(
                      (bucket) =>
                        owns("bucket", bucket, environmentId) && isDeployed(config, bucket.id),
                    )
                    .map((bucket) =>
                      toAttrs(bucket, {
                        environmentId,
                        region: instanceOf(config, bucket.id)?.region ?? undefined,
                      }),
                    ),
                ),
              ),
            );
            return nested.flat();
          }),
        (row) => `${row.bucketId}:${row.environmentId}`,
      ),

    reconcile: Effect.fn(function* ({ id, fqn, news, olds, output }) {
      const props = news;
      const projectId = projectIdOf(props.project) ?? output?.projectId;
      if (projectId === undefined) {
        return yield* new BucketProjectRequired({
          message: "Bucket requires a resolved Railway.Project",
        });
      }
      const environmentId =
        environmentIdOf(props.environment) ??
        environmentIdOf(props.project) ??
        output?.environmentId;
      if (environmentId === undefined) {
        return yield* new BucketEnvironmentRequired({
          message:
            "Bucket requires a Railway environment (pass environment or a Project with environmentId)",
        });
      }
      if (
        props.region !== undefined &&
        !(BUCKET_REGIONS as ReadonlyArray<string>).includes(props.region)
      ) {
        return yield* new BucketRegionInvalid({ region: props.region });
      }
      const name = yield* resolveName(id, props.name, output?.name);
      const owned = {
        kind: "bucket",
        environmentId,
        name,
        creator: { fqn, userGiven: props.name !== undefined },
      } as const;
      const reconcile = { output, olds };
      const region = props.region ?? output?.region ?? DEFAULT_BUCKET_REGION;

      const hadRecordedBucket = output?.bucketId !== undefined && output.bucketId.length > 0;
      const gateColdBucket = (found: CloudBucket) =>
        Effect.gen(function* () {
          const config = yield* getEnvironmentConfig(environmentId, projectId);
          const liveHere = isDeployed(config, found.id);
          const liveElsewhere =
            !liveHere &&
            (yield* deployedInOtherEnvironment({
              bucketId: found.id,
              environmentId,
              projectId,
            }));
          if (!liveHere && !liveElsewhere) return { bucket: found, config };
          const bucket = yield* resolveRacedCreate(found, {
            target: owned,
            generated: props.name === undefined && matchesAlchemyPhysicalName(found.name),
            resourceType: "Railway.Bucket",
            logicalId: id,
            projectId,
            reconcile,
          });
          return { bucket, config };
        });

      let deployedBucketId: string | undefined;
      const target = {
        environmentId,
        projectId,
        region,
        name,
        logicalId: id,
        onCreated: (bucketId: string) => {
          deployedBucketId = bucketId;
        },
      };
      const {
        current: initialBucket,
        previousName,
        state,
      } = yield* ownership.withCreateClaim(
        { ...owned, id: output?.bucketId },
        reconcile,
      )(
        Effect.gen(function* () {
          let found: CloudBucket | undefined;
          let observedConfig: Effect.Success<ReturnType<typeof getEnvironmentConfig>> | undefined;
          if (hadRecordedBucket) {
            found = yield* findInProject(projectId, (bucket) => bucket.id === output!.bucketId);
          } else {
            const byName = yield* findInProject(projectId, (bucket) => bucket.name === name);
            if (byName !== undefined) {
              const gated = yield* gateColdBucket(byName);
              found = gated.bucket;
              observedConfig = gated.config;
            }
          }

          let createdNow = found === undefined;
          if (found === undefined) {
            found = yield* bucketCreate({ projectId, name }).pipe(
              Effect.retry({
                while: (e) => e._tag === "RailwayNotFound",
                times: 6,
                schedule: Schedule.spaced("2 seconds"),
              }),
              Effect.catchTag("RailwayValidationError", (error) =>
                findInProject(projectId, (bucket) => bucket.name === name).pipe(
                  Effect.flatMap((existing) =>
                    existing !== undefined
                      ? gateColdBucket(existing).pipe(
                          Effect.map((gated) => {
                            createdNow = false;
                            observedConfig = gated.config;
                            return gated.bucket;
                          }),
                        )
                      : Effect.fail(error),
                  ),
                ),
              ),
            );
          }
          if (found === undefined) {
            return yield* new BucketNotCreated({ resourceName: name, projectId });
          }

          const renameIfNeeded = (bucket: CloudBucket) =>
            bucket.name === name
              ? Effect.succeed(bucket)
              : ownership
                  .beforeRename({ ...owned, name: bucket.name, id: bucket.id }, reconcile)
                  .pipe(Effect.andThen(bucketUpdate(bucket.id, name)));

          if (createdNow) {
            return {
              current: found.name === name ? found : yield* bucketUpdate(found.id, name),
              previousName: undefined,
              state: { kind: "createdNow" as const },
            };
          }
          const existing: CloudBucket = found;
          const config = observedConfig ?? (yield* getEnvironmentConfig(environmentId, projectId));
          if (config.buckets?.[existing.id]?.isDeleted === true) {
            const recreated = yield* recreateDeletedBucket(existing, {
              environmentId,
              projectId,
              name,
              logicalId: id,
            });
            return {
              current: recreated,
              previousName: existing.name,
              state: { kind: "recreated" as const, previousId: existing.id },
            };
          }
          if (isDeployed(config, existing.id)) {
            const existingInstance = instanceOf(config, existing.id);
            const observedRegion = existingInstance?.region ?? output?.region;
            const requestedRegion =
              props.region ?? (olds?.region !== undefined ? DEFAULT_BUCKET_REGION : undefined);
            if (
              observedRegion !== undefined &&
              requestedRegion !== undefined &&
              requestedRegion !== observedRegion
            ) {
              return yield* new BucketRegionImmutable({
                bucketId: existing.id,
                region: observedRegion,
                requested: requestedRegion,
              });
            }
            return {
              current: yield* renameIfNeeded(existing),
              previousName: existing.name,
              state: { kind: "deployed" as const, deployed: existingInstance },
            };
          }
          return {
            current: yield* renameIfNeeded(existing),
            previousName: existing.name,
            state: { kind: "undeployed" as const },
          };
        }),
      );

      let current = initialBucket;
      return yield* Effect.gen(function* () {
        let deployed: ReturnType<typeof instanceOf>;
        if (state.kind === "createdNow") {
          deployedBucketId = current.id;
          yield* ownership.afterCreate({ ...owned, id: output?.bucketId }, current.id, reconcile);
          deployed = yield* ensureDeployed({ bucketId: current.id, ...target });
        } else if (state.kind === "recreated") {
          deployedBucketId = current.id;
          yield* ownership.afterCreate(
            { ...owned, id: current.id !== state.previousId ? state.previousId : output?.bucketId },
            current.id,
            reconcile,
          );
          deployed = yield* ensureDeployed({ bucketId: current.id, ...target });
        } else if (state.kind === "deployed") {
          deployed = state.deployed;
          yield* ownership.afterCreate({ ...owned, id: output?.bucketId }, current.id, reconcile);
        } else {
          const existing = current;
          deployedBucketId = existing.id;
          const outcome = yield* deployOnce({ bucketId: existing.id, ...target }).pipe(
            Effect.flatMap((instance) =>
              instance !== undefined
                ? Effect.succeed({ bucket: existing, deployed: instance })
                : replaceDeletedBucket(existing, target),
            ),
          );
          deployedBucketId = outcome.bucket.id;
          current = outcome.bucket;
          deployed = outcome.deployed;
          yield* ownership.afterCreate(
            { ...owned, id: current.id !== existing.id ? existing.id : output?.bucketId },
            current.id,
            reconcile,
          );
        }
        const credentials = yield* fetchCredentials({
          bucketId: current.id,
          environmentId,
          projectId,
        });

        const attrs = toAttrs(current, {
          environmentId,
          region: deployed?.region ?? region,
          credentials,
          previous: output,
        });
        yield* ownership.releasePreviousNames(owned, [
          previousName,
          output !== undefined && output.bucketId.length > 0 ? output.name : undefined,
        ]);
        return attrs;
      }).pipe(
        Effect.onExit((exit) => {
          const orphanId = deployedBucketId;
          return Exit.isSuccess(exit) || orphanId === undefined
            ? Effect.void
            : Effect.uninterruptible(
                withEnvironmentConfigLock(
                  environmentId,
                  environmentPatchCommit({
                    environmentId,
                    commitMessage: `Alchemy: delete bucket ${name}`,
                    patch: { buckets: { [orphanId]: { isDeleted: true } } },
                  }),
                ).pipe(
                  Effect.catchTag("RailwayNotFound", () => Effect.void),
                  Effect.andThen(ownership.afterDelete({ ...owned, id: orphanId })),
                  Effect.catchCause((cause) =>
                    Effect.logWarning(`Failed to delete orphan Railway bucket ${orphanId}`, cause),
                  ),
                ),
              );
        }),
      );
    }),

    delete: Effect.fn(function* ({ output, force }) {
      const bucketId = output.bucketId;
      const environmentId = output.environmentId;
      const projectId = output.projectId;
      if (bucketId.length === 0 || environmentId.length === 0) return;
      const owned = {
        kind: "bucket",
        environmentId,
        name: output.name,
        id: bucketId,
      } as const;
      yield* ownership.beforeDelete(owned, {
        force,
        isGone:
          projectId.length > 0
            ? getEnvironmentConfig(environmentId, projectId, { retryNotFound: false }).pipe(
                Effect.map((config) => !isDeployed(config, bucketId)),
              )
            : Effect.succeed(false),
      });
      yield* withEnvironmentConfigLock(
        environmentId,
        environmentPatchCommit({
          environmentId,
          commitMessage: `Alchemy: delete bucket ${output.name}`,
          patch: { buckets: { [bucketId]: { isDeleted: true } } },
        }),
      ).pipe(Effect.catchTag("RailwayNotFound", () => Effect.void));
      if (projectId.length > 0) {
        yield* waitUntilGone({ bucketId, projectId, environmentId });
      }
      yield* ownership.afterDelete(owned, { force });
    }),
  });

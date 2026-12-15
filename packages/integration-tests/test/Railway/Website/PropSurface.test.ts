import * as Railway from "@alchemy.run/railway";
import { describe, expect } from "@alchemy.run/test";
import * as Test from "@alchemy.run/test/Alchemy";
import * as Alchemy from "alchemy";
import * as Command from "alchemy/Command";
import * as Output from "alchemy/Output";
import * as Plan from "alchemy/Plan";
import * as Stack from "alchemy/Stack";
import { Stage } from "alchemy/Stage";
import { inMemoryState, State, type ResourceState } from "alchemy/State";
import { ServerProvider as WebsiteServerProvider } from "alchemy/Website/Server";
import * as Cause from "effect/Cause";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Redacted from "effect/Redacted";
import { cloneFixture } from "../../Cloudflare/Utils/Fixture.ts";

const { test } = Test.make({
  providers: Railway.providers(),
  state: inMemoryState(),
});

const { test: devTest } = Test.make({
  providers: Railway.providers(),
  state: inMemoryState(),
  dev: true,
});

describe(
  "Railway.Website prop surfaces",
  { tags: ["unit", "provider:railway", "provider:railway:website", "local"] },
  () => {
    const _pins = [
      () =>
        Railway.Website.Vinext("Vinext", {
          rootDir: "./app",
          env: { GREETING: "Hello" },
          memo: { lockfile: true },
          assets: { notFoundHandling: "404-page" },
          dev: {},
          domain: "app.example.com",
          edgeRules: [
            {
              priority: 10,
              if: { attr: "http.path", op: "matches", value: "/admin*" },
              then: { action: "block", params: { status: 403 } },
            },
          ],
        }),
      () =>
        Railway.Website.Vite("V", {
          name: "web",
          assets: { notFoundHandling: "single-page-application" },
          vite: { outDir: "build" },
          edgeRules: [],
        }),
      () =>
        Railway.Website.Vite("V", {
          // @ts-expect-error spa sugar replaced by assets.notFoundHandling
          spa: true,
        }),
      () =>
        Railway.Website.Waku("W", {
          waku: { srcDir: "app" },
        }),
      () =>
        Railway.Website.Waku("W", {
          // @ts-expect-error srcDir lives on the waku bag
          srcDir: "app",
        }),
      () =>
        Railway.Website.Astro("A", {
          astro: { output: "static" },
          assets: { notFoundHandling: "404-page" },
        }),
      () =>
        Railway.Website.Nuxt("N", {
          nuxt: { app: { baseURL: "/docs/" } },
        }),
      () =>
        Railway.Website.SvelteKit("S", {
          kit: { paths: { base: "/docs" } },
        }),
      () =>
        Railway.Website.SolidStart("So", {
          nitro: { prerender: { routes: ["/"] } },
        }),
      () => Railway.Website.ReactRouter("R", {}),
      () => Railway.Website.TanStackStart("T", {}),
      () =>
        Alchemy.Stack(
          "StaticSiteStackPin",
          { providers: Railway.providers(), state: Alchemy.inMemoryState() },
          Effect.gen(function* () {
            return yield* Railway.Website.StaticSite("Docs", {
              command: "echo ok",
              outdir: "dist",
              edgeRules: [
                {
                  priority: 10,
                  if: { attr: "http.path", op: "eq", value: "/blocked" },
                  then: { action: "block", params: { status: 403 } },
                },
              ],
            });
          }),
        ),
    ];
    void _pins;

    test(
      "treats contradictory StaticSite spa and errorPage props as a defect",
      Effect.gen(function* () {
        const exit = yield* Effect.exit(
          Railway.Website.StaticSite("Bad", {
            command: "echo ok",
            outdir: "dist",
            spa: true,
            errorPage: "404.html",
          }).pipe(
            Effect.provide(Layer.mergeAll(Railway.providers(), Command.providers())),
            Effect.provideService(Stage, "unit"),
            Effect.provideService(Stack.Stack, {
              name: "prop-surface",
              stage: "unit",
              resources: {},
              bindings: {},
              actions: {},
            }),
          ),
        );
        expect(Exit.isFailure(exit)).toBe(true);
        if (Exit.isFailure(exit)) {
          const squashed = Cause.squash(exit.cause);
          expect(squashed).toBeInstanceOf(Railway.Website.StaticSiteConfigError);
        }
      }),
    );

    devTest.provider(
      "omits Redacted secrets from Website.Server build env while keeping plain and Output values",
      (stack) =>
        Effect.gen(function* () {
          const urlOut = Output.literal("https://api.example.com");
          const plan = yield* stack.plan(
            Railway.Website.Vite("Web", {
              env: {
                VITE_API_URL: urlOut,
                PUBLIC_MODE: "production",
                SESSION_SECRET: Redacted.make("super-secret"),
              },
            }),
          );
          const buildNode = Object.values(plan.resources).find(
            (node) => node?.resource.LogicalId === "Build",
          );
          expect(buildNode?.action).toBe("create");
          if (buildNode?.action === "create") {
            expect(buildNode.props.env).toEqual({
              VITE_API_URL: "https://api.example.com",
              PUBLIC_MODE: "production",
            });
          }

          const secretOnlyPlan = yield* stack.plan(
            Railway.Website.Vite("SecretOnly", {
              env: {
                SESSION_SECRET: Redacted.make("only-secret"),
              },
            }),
          );
          const secretBuildNode = Object.values(secretOnlyPlan.resources).find(
            (node) => node?.resource.LogicalId === "Build",
          );
          expect(secretBuildNode?.action).toBe("create");
          if (secretBuildNode?.action === "create") {
            expect(secretBuildNode.props.env).toBeUndefined();
          }
        }),
    );

    devTest.provider("defaults Vite assets.notFoundHandling to spa when omitted", (stack) =>
      Effect.gen(function* () {
        const planOptions = (site: ReturnType<typeof Railway.Website.Vite>) =>
          stack.plan(site).pipe(
            Effect.map((plan) => {
              const buildNode = Object.values(plan.resources).find(
                (node) => node?.resource.LogicalId === "Build",
              );
              expect(buildNode?.action).toBe("create");
              return buildNode?.action === "create"
                ? (buildNode.props.options as Record<string, unknown> | undefined)
                : undefined;
            }),
          );

        const defaultOpts = yield* planOptions(Railway.Website.Vite("Default"));
        expect(defaultOpts?.notFoundHandling).toBe("spa");

        const htmlOnlyOpts = yield* planOptions(
          Railway.Website.Vite("HtmlOnly", {
            assets: { htmlHandling: "drop-trailing-slash" },
          }),
        );
        expect(htmlOnlyOpts?.notFoundHandling).toBe("spa");
        expect(htmlOnlyOpts?.htmlHandling).toBe("drop-trailing-slash");

        for (const [input, expected] of [
          ["404-page", "404-page"],
          ["none", "none"],
          ["single-page-application", "spa"],
        ] as const) {
          const opts = yield* planOptions(
            Railway.Website.Vite(`Vite-${input}`, {
              assets: { notFoundHandling: input },
            }),
          );
          expect(opts?.notFoundHandling).toBe(expected);
          expect(
            (opts?.targetConfig as Record<string, unknown> | undefined)?.notFoundHandling,
          ).toBe(expected);
        }
      }),
    );

    test(
      "forwards edgeRules onto Railway.Service for StaticSite and framework sites",
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const staticCwd = yield* cloneFixture(
          path.join(import.meta.dirname, "fixtures", "staticsite"),
          {
            prefix: "alchemy-staticsite-edgerules-",
            tempRoot: path.join(import.meta.dirname, "..", "..", "..", ".tmp"),
            entries: ["src", "build.sh"],
          },
        );
        const viteRoot = yield* cloneFixture(
          path.resolve(import.meta.dirname, "../../Cloudflare/Website/vite-spa-fixture"),
          {
            prefix: "alchemy-vite-edgerules-railway-",
            tempRoot: path.join(import.meta.dirname, "..", "..", "..", ".tmp"),
            entries: ["index.html", "package.json", "src"],
          },
        );
        const rules: Railway.EdgeRule[] = [
          {
            description: "Block /blocked",
            priority: 10,
            if: { attr: "http.path", op: "matches", value: "/blocked*" },
            then: { action: "block", params: { status: 403, body: "site-edge-blocked" } },
          },
        ];
        const tokenConfigLayer = ConfigProvider.layer(
          ConfigProvider.fromUnknown({
            RAILWAY_TOKEN: "offline-placeholder",
            RAILWAY_API_URL: "http://127.0.0.1:1",
          }),
        );
        const projectSeed: ResourceState = {
          instanceId: "852f6ec2e19b66589825efe14dca2971",
          providerVersion: 0,
          logicalId: "Project",
          fqn: "Project",
          namespace: undefined,
          resourceType: "Railway.Project",
          status: "created",
          props: { description: "initial" },
          attr: {
            projectId: "proj-1",
            name: "project",
            description: "initial",
            workspaceId: "ws-1",
            environmentId: "env-1",
            environmentName: "production",
          },
          bindings: [],
          downstream: [],
        };
        const sitePlanProviders = () =>
          Layer.mergeAll(Railway.providers(), WebsiteServerProvider(), Command.providers());
        type SitePlanProviders = Layer.Success<ReturnType<typeof sitePlanProviders>>;
        const planSite = <
          A,
          E = never,
          Req extends SitePlanProviders | Stack.StackServices = never,
        >(
          name: string,
          effect: Effect.Effect<A, E, Req>,
        ) =>
          Effect.gen(function* () {
            const stateService = yield* State;
            const state = yield* stateService;
            yield* state.set({ stack: name, stage: "unit", fqn: "Project", value: projectSeed });
            const providers = sitePlanProviders();
            const stackSpec = yield* effect.pipe(
              Stack.make({
                name,
                providers,
                state: Layer.succeed(State, stateService),
              }),
              Effect.provideService(Stage, "unit"),
            );
            return yield* Plan.make(stackSpec).pipe(
              Effect.provide(providers),
              Effect.provide(tokenConfigLayer),
              Effect.provideService(Stack.Stack, stackSpec),
              Effect.provideService(Stage, "unit"),
            );
          });

        const staticPlan = yield* planSite(
          "static-edgerules",
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            return yield* Railway.Website.StaticSite("Blog", {
              project,
              cwd: staticCwd,
              command: "bash build.sh",
              shell: true,
              outdir: "dist",
              edgeRules: rules,
            });
          }),
        );
        const staticService = staticPlan.resources.Blog;
        expect(staticService?.action).toBe("create");
        if (staticService?.action === "create") {
          expect(staticService.props.edgeRules).toEqual(rules);
        }

        const vitePlan = yield* planSite(
          "vite-edgerules",
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            return yield* Railway.Website.Vite("Web", {
              project,
              rootDir: viteRoot,
              edgeRules: rules,
            });
          }),
        );
        const viteService = Object.values(vitePlan.resources).find(
          (node) => node?.resource.LogicalId === "Service",
        );
        expect(viteService?.action).toBe("create");
        if (viteService?.action === "create") {
          expect(viteService.props.edgeRules).toEqual(rules);
        }

        const omittedPlan = yield* planSite(
          "vite-edgerules-omitted",
          Effect.gen(function* () {
            const project = yield* Railway.Project("Project", { description: "initial" });
            return yield* Railway.Website.Vite("Plain", {
              project,
              rootDir: viteRoot,
            });
          }),
        );
        const omittedService = Object.values(omittedPlan.resources).find(
          (node) => node?.resource.LogicalId === "Service",
        );
        expect(omittedService?.action).toBe("create");
        if (omittedService?.action === "create") {
          expect("edgeRules" in omittedService.props).toBe(false);
        }
      }),
    );
  },
);

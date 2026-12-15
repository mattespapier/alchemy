# Railway tests

Run from the repository root or `packages/integration-tests`:

```sh
pnpm test:integration test/Railway --profile testing
pnpm test:integration test/Railway/Postgres.test.ts --profile testing
pnpm test:integration test/Railway/RailwayUnit.local.test.ts   # offline suites need no profile
```

## Credentials

The `testing` profile (or the environment) holds a Railway token:

- `RAILWAY_API_TOKEN`: an account or workspace token. Every live suite needs one. Leave `RAILWAY_TOKEN` unset when exporting `RAILWAY_API_TOKEN`, because `RAILWAY_TOKEN` takes precedence as a project token over `RAILWAY_API_TOKEN`.
- `RAILWAY_TEST_PROJECT_TOKEN`: a project token for an existing project. The project-token case in `Service.test.ts` skips without it.
- `RAILWAY_TEST_MEMBER_TOKEN` and `RAILWAY_TEST_MEMBER_ENVIRONMENT`: an account token of a user who is a MEMBER but not an ADMIN of a project kept for the test, and that project's `<projectId>/<environmentId>`. The non-admin cases in `Service.test.ts` and `Ownership/Claims.test.ts` skip without them. They clean up with `RAILWAY_API_TOKEN`, whose account must be an Admin of that project.

The OTLP tracing export case in `Service.test.ts` deploys a collector Worker on Cloudflare and is opt-in via `--tags provider:cloudflare` with Cloudflare credentials configured.

## Optional gates

| Variable                   | Turns on                                                                                                                       |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `RAILWAY_TEST_DNS`         | `Website/CustomDomainDns` cases, which publish records through Cloudflare and Route 53. Add Cloudflare and AWS to the profile  |
| `RAILWAY_TEST_CLOUD_AGENT` | CloudAgent cases, for a workspace with Priority Boarding                                                                       |
| `RAILWAY_TEST_DOMAIN`      | CustomDomain cases against a domain you control                                                                                |
| `RAILWAY_TEST_GITHUB`      | Service cases deployed from a GitHub repository                                                                                |
| `RAILWAY_TEST_GITHUB_REPO` | `owner/repo` built from `main` for the `waitForChecks` Service case in `Service.test.ts`                                       |

## The shared project

Most suites deploy into one standing project, `alchsuite-testlive` (`suiteProjectName.ts`), which `suiteProject.ts` finds or creates on first use, through the provider's create gate. Each test case or file gets its own environment in the project (`suitePartition`, `makeRailwayPartitionTest`), which `stack.destroy()` removes. `pnpm nuke` never deletes the project, because Alchemy did not generate its name. Nuke does look inside it while a test stage's claim remains there. It deletes the resources Alchemy stages claim, and a partition environment that holds only such resources or nothing. If an interrupted run leaves claimed resources or empty partition environments inside `alchsuite-testlive`, run `pnpm nuke --profile testing` before starting the next full suite run.

Railway allows one environment create per 30 seconds per workspace. Concurrent runs in one workspace fail with `RailwayRateLimited: You are creating environments too quickly`; run one at a time. `--fast` skips the cases that take several minutes.

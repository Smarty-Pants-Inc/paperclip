import { fileURLToPath } from "node:url";

import { configDefaults, defineConfig } from "../scripts/ci/vitest-unit-gate.ts";
import { offByList } from "../scripts/ci/unit-gate.mjs";
import unitTestsOff from "../scripts/ci/unit-tests-off.json" with { type: "json" };

export default defineConfig({
  resolve: {
    alias: [
      {
        find: /^@paperclipai\/paperclip-runner\/live$/,
        replacement: fileURLToPath(
          new URL("../packages/paperclip-runner/src/live/index.ts", import.meta.url),
        ),
      },
      {
        find: /^@paperclipai\/paperclip-runner$/,
        replacement: fileURLToPath(
          new URL("../packages/paperclip-runner/src/index.ts", import.meta.url),
        ),
      },
    ],
  },
  test: {
    exclude: [...configDefaults.exclude, ...offByList(unitTestsOff["server"])],
    environment: "node",
    include: ["src/**/*.test.ts", "scripts/**/*.test.mjs"],
    // Each server suite boots + tears down its own embedded Postgres in
    // beforeAll/afterAll. Under the loaded serial shard (maxWorkers=1) the
    // graceful shutdown can occasionally cross vitest's default 10s hookTimeout,
    // producing flaky "Hook timed out in 10000ms" afterAll failures on CI.
    // Allow 60 s for hooks and 30 s for teardown. The teardown limit is above
    // the observed worst case but still catches a hung shutdown.
    // agent-test-environment-routes.test.ts reloads the agent route graph
    // (~3,900 modules) in beforeAll. On one box it hit 30 s in 1 of 5 runs on
    // unmodified upstream and 2 of 5 on the fork. Restore hookTimeout to 30 s
    // when the suite loads the route graph only once.
    hookTimeout: 60_000,
    teardownTimeout: 30000,
    // The route/authz suites import very large modules (for example
    // src/routes/issues.ts and its dependency graph). The first test in each
    // file can pay the one-time Vite transform cost inside its own timeout
    // budget. Under file-parallel CI shards (up to 5 workers sharing Vite's
    // transform server on 8-core runners, with --retry=0 on Cloud Readiness),
    // simultaneous cold transforms regularly cross 15s and fail the first test,
    // which also lets fire-and-forget wakes leak into the next test. Match
    // teardownTimeout at 30s so cold module loading has room to finish
    // while genuinely hung tests still fail well inside the 20 minute job limit.
    testTimeout: 30000,
    isolate: true,
    maxConcurrency: 1,
    maxWorkers: 1,
    pool: "forks",
    // Server suites share process state and one embedded Postgres instance,
    // so tests inside a file must run one at a time. Do not set
    // sequence.concurrent to true.
    sequence: {
      concurrent: false,
      hooks: "list",
    },
    setupFiles: ["./src/__tests__/setup-supertest.ts"],
    // Suites run with the run_paperclip_script tool switched on, the behavior
    // they were written for. native-tool-contract-switch.test.ts covers the
    // switched-off default explicitly; set the variable to run any suite off.
    // Suites also run with connection content deletion switched on, the behavior
    // upstream's deletion suites were written for. The fork's default is off;
    // connection-content-deletion-default-off.fork.integration.test.ts and
    // connection-content-deletion-off.fork.integration.test.ts cover it explicitly.
    // File-backed S3 uploads run with 8 MiB parts, the size the storage suites
    // build their source files from (the default is 128 MiB, so each case would
    // need a file 16 times larger). The default is measured end to end by
    // scripts/benchmark-s3-file-upload-heap.ts against an S3 peer that checks
    // every part's Content-MD5.
    env: {
      // Exercise the opt-in retention worker; the policy suite also tests an unset setting.
      PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION: process.env.PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION ?? "on",
      PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT: process.env.PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT ?? "true",
      PAPERCLIP_CONNECTION_CONTENT_DELETION: process.env.PAPERCLIP_CONNECTION_CONTENT_DELETION ?? "on",
      PAPERCLIP_STORAGE_S3_FILE_PART_MIB: process.env.PAPERCLIP_STORAGE_S3_FILE_PART_MIB ?? "8",
    },
  },
});

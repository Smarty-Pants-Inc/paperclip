import os from "node:os";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// The fork's own browser specs. They are named *.fork.journey.ts so upstream's e2e shard partition
// (scripts/e2e-shard.mjs lists *.spec.ts) and its 16-shard ceiling test count upstream's specs only.
// Fix-line CI runs the fork-parallel project inside every e2e shard with --shard=i/n, and the
// fork-serial project once, on one worker, in the last shard: those specs change instance-wide state.
const SERIAL = ["for-you-blocked-zero-count.fork.journey.ts", "admin-sets-primary.fork.journey.ts"];
const workers = Number.parseInt(process.env.PAPERCLIP_E2E_WORKERS ?? "", 10)
  || Math.max(1, Math.min(4, Math.floor(os.availableParallelism() / 2)));
const chromium = base.projects?.[0] ?? {};

export default defineConfig({
  ...base,
  testMatch: "**/*.fork.journey.ts",
  workers,
  fullyParallel: workers > 1,
  outputDir: "test-results/fork-journeys",
  projects: [
    { ...chromium, name: "fork-parallel", testIgnore: SERIAL },
    { ...chromium, name: "fork-serial", testMatch: SERIAL, fullyParallel: false },
  ],
});

import os from "node:os";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// The fork's own browser specs. They are named *.fork.journey.ts so upstream's e2e shard partition
// (scripts/e2e-shard.mjs lists *.spec.ts) and its 16-shard ceiling test count upstream's specs only.
// Fix-line CI runs this config inside every e2e shard with --shard=i/n. None of these specs is serial,
// so they run with the same parallel workers the default config gives a parallel-safe spec list.
const workers = Number.parseInt(process.env.PAPERCLIP_E2E_WORKERS ?? "", 10)
  || Math.max(1, Math.min(4, Math.floor(os.availableParallelism() / 2)));

export default defineConfig({
  ...base,
  testMatch: "**/*.fork.journey.ts",
  workers,
  fullyParallel: workers > 1,
  outputDir: "test-results/fork-journeys",
});

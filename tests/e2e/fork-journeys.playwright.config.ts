import { randomUUID } from "node:crypto";
import os from "node:os";
import { defineConfig, type ReporterDescription } from "@playwright/test";
import base from "./playwright.config";

// The fork's own browser specs. They are named *.fork.journey.ts so upstream's e2e shard partition
// (scripts/e2e-shard.mjs lists *.spec.ts) and its 16-shard ceiling test count upstream's specs only.
// The Fork journeys workflow runs them on pull requests and in the merge queue; Fix-line CI runs them
// inside every e2e shard. The fork-parallel project runs with --shard=i/n; the fork-serial project
// runs alone on one worker, because its specs change instance-wide state.
const SERIAL = ["for-you-blocked-zero-count.fork.journey.ts", "admin-sets-primary.fork.journey.ts", "seen-card.fork.journey.ts", "organization-menu-other-servers.fork.journey.ts"];
const workers = Number.parseInt(process.env.PAPERCLIP_E2E_WORKERS ?? "", 10)
  || Math.max(1, Math.min(4, Math.floor(os.availableParallelism() / 2)));
const chromium = base.projects?.[0] ?? {};
// Each invocation in one job gets its own report and results folders: Playwright's HTML reporter
// empties its folder when a run finishes, and every run empties its outputDir when it starts.
const RUN = (process.env.FORK_JOURNEYS_RUN ?? "all").replace(/[^a-z0-9-]/gi, "");
const reporter = (Array.isArray(base.reporter) ? base.reporter : []).map((entry): ReporterDescription =>
  entry[0] === "html" ? ["html", { open: "never", outputFolder: `./playwright-report-fork-${RUN}` }] : entry);

// refused-task-card.fork.journey.ts needs its company IDs before the server starts, one for each flow and width.
// Worker processes reload this config and get the IDs of the main process.
const refusalCompanies = process.env.PAPERCLIP_E2E_REFUSAL_COMPANIES ??= Array.from({ length: 34 }, () => randomUUID()).join(",");
const webServer = [base.webServer ?? []].flat().map((server) => ({
  ...server, env: { ...server.env, PAPERCLIP_REFUSED_TASK_CARD_DELAY_COMPANY_IDS: refusalCompanies },
}));

export default defineConfig({
  ...base,
  webServer,
  testMatch: "**/*.fork.journey.ts",
  workers,
  fullyParallel: workers > 1,
  outputDir: `./test-results-fork-${RUN}`,
  reporter,
  projects: [
    { ...chromium, name: "fork-parallel", testIgnore: SERIAL },
    { ...chromium, name: "fork-serial", testMatch: SERIAL, fullyParallel: false },
  ],
});

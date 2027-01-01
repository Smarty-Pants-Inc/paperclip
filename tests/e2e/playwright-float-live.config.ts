import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import float from "./playwright-float.config";

// The live activity at the foot of a running turn, in the Float look. Float's own throwaway server and people, and a
// real Runner on it: only the Codex command it starts is scripted (fixtures/live-activity-codex.mjs).
// Run: PAPERCLIP_RUNNER_BINARY=<built paperclip-runnerd> pnpm exec playwright test --config tests/e2e/playwright-float-live.config.ts
const root = process.env.PAPERCLIP_LIVE_ACTIVITY_DIR ??= fs.mkdtempSync(path.join(os.tmpdir(), "live-activity-"));
const command = path.join(root, "codex");
const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
fs.mkdirSync(path.join(root, "home"), { recursive: true });
fs.writeFileSync(command, `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(path.resolve(import.meta.dirname, "fixtures/live-activity-codex.mjs"))} ${quote(root)} "$@"\n`, { mode: 0o755 });
const server = float.webServer as Exclude<typeof float.webServer, unknown[] | undefined>;

export default defineConfig({
  ...float,
  testMatch: "float-live.native.journey.ts",
  testIgnore: [],
  outputDir: "../../test-results/float-live",
  webServer: {
    ...server,
    command: "node --import ./cli/node_modules/tsx/dist/loader.mjs --import ./tests/e2e/fixtures/composer-stop-codex-loader.mjs tests/e2e/start-e2e-server.ts",
    env: { ...server.env, PAPERCLIP_STOP_CODEX_COMMAND: command, CODEX_HOME: path.join(root, "home"), OPENAI_API_KEY: "live-activity-fixture-key" },
  },
});

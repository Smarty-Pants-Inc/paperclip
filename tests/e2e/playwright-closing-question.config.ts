import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// The repo's own throwaway server with real runnerd and embedded Postgres; only the Codex command is pinned to the
// scripted provider (fixtures/closing-question-codex.mjs). Needs the Runner build (node scripts/agent-preflight.mjs).
// Run: pnpm exec playwright test --config tests/e2e/playwright-closing-question.config.ts
// Use a separate config because the provider command belongs only to this fixture.
const fixture = path.resolve(import.meta.dirname, "fixtures/closing-question-codex.mjs");
const out = process.env.CQ_OUT ?? fs.mkdtempSync(path.join(os.tmpdir(), "closing-question-"));
process.env.CQ_OUT = out;
fs.mkdirSync(path.join(out, "codex-home"), { recursive: true });
const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
const command = path.join(out, "codex");
fs.writeFileSync(command,
  `#!/bin/sh\nCQ_DIR=${quote(out)} exec ${quote(process.execPath)} ${quote(fixture)} "$@"\n`, { mode: 0o755 });
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;
export default defineConfig({
  ...base,
  testMatch: "closing-question.journey.ts",
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  timeout: 180_000,
  use: { ...base.use, viewport: { width: 1280, height: 1600 }, trace: "off" },
  outputDir: path.join(out, "test-results"),
  reporter: [["list"]],
  webServer: {
    ...server,
    command: "node --import ./cli/node_modules/tsx/dist/loader.mjs --import ./tests/e2e/fixtures/composer-stop-codex-loader.mjs tests/e2e/start-e2e-server.ts",
    env: {
      ...server?.env,
      PAPERCLIP_STOP_CODEX_COMMAND: command,
      CODEX_HOME: path.join(out, "codex-home"),
      OPENAI_API_KEY: "closing-question-fixture-key",
    },
  },
});

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork journey: what a person reads while an agent waits for a model, for its next try, for its next turn or for a check.
// It boots the repo's throwaway server with a limit of places, which the shared server of the other journeys doesn't have.
// The agents run in the real runnerd; their model is the script of the stop-then-send journey, which works until it is stopped.
// Run: PAPERCLIP_RUNNER_BINARY=<paperclip-runnerd> pnpm exec playwright test --config tests/e2e/playwright-waits-on-the-page.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL=chrome uses an installed Chrome.
if (!fs.existsSync(process.env.PAPERCLIP_RUNNER_BINARY ?? "")) throw new Error("Set PAPERCLIP_RUNNER_BINARY to the built paperclip-runnerd.");

// Workers load this file again and need the same folder.
const gate = process.env.STOP_SEND_GATE ??= fs.mkdtempSync(path.join(os.tmpdir(), "waits-"));
const command = path.join(gate, "codex");
if (!fs.existsSync(command)) {
  const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
  fs.mkdirSync(path.join(gate, "codex-home"));
  fs.writeFileSync(command, `#!/bin/sh\nSTOP_SEND_GATE=${quote(gate)} exec ${quote(process.execPath)} ${
    quote(path.resolve(import.meta.dirname, "fixtures/stop-then-send-codex.mjs"))} "$@"\n`, { mode: 0o755 });
}
const webServer = Array.isArray(base.webServer) ? base.webServer[0]! : base.webServer!;
export default defineConfig({
  ...base,
  testMatch: "waits-on-the-page.journey.ts",
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  timeout: 180_000,
  expect: { timeout: 30_000 },
  webServer: {
    ...webServer,
    env: {
      ...webServer.env,
      // Places go by priority, and there is a limit of them: only then the limit of a model counts.
      PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "20", PAPERCLIP_RUN_SLOTS_BY_PRIORITY: "5",
      PAPERCLIP_STOP_CODEX_COMMAND: command, CODEX_HOME: path.join(gate, "codex-home"), OPENAI_API_KEY: "waits-fixture-key",
      NODE_OPTIONS: `${webServer.env?.NODE_OPTIONS ?? ""} --import=${path.resolve(import.meta.dirname, "fixtures/composer-stop-codex-loader.mjs")}`,
    },
  },
  outputDir: "../../test-results/waits-on-the-page",
  reporter: [["list"]],
});

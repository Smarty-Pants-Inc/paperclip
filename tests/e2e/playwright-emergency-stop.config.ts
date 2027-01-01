import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork journey: what two owners of a company see of an Emergency STOP, and what the server still starts.
// It needs two people who sign in, so it boots the repo's throwaway server in authenticated mode (made-up people only).
// The agents run in the real runnerd; their model is the script of the stop-then-send journey, which works until it is stopped.
// Run: PAPERCLIP_RUNNER_BINARY=<paperclip-runnerd> pnpm exec playwright test --config tests/e2e/playwright-emergency-stop.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL=chrome uses an installed Chrome.
if (!fs.existsSync(process.env.PAPERCLIP_RUNNER_BINARY ?? "")) throw new Error("Set PAPERCLIP_RUNNER_BINARY to the built paperclip-runnerd.");

// Workers load this file again and need the same folder.
const gate = process.env.STOP_SEND_GATE ??= fs.mkdtempSync(path.join(os.tmpdir(), "emergency-stop-"));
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
  testMatch: "emergency-stop.journey.ts",
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  timeout: 240_000,
  expect: { timeout: 30_000 },
  // No trace: it would keep the cookies of the people who sign in.
  use: { ...base.use, storageState: undefined, trace: "off" },
  webServer: {
    ...webServer,
    env: {
      ...webServer.env,
      PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
      PAPERCLIP_AUTH_DISABLE_SIGN_UP: "false",
      PAPERCLIP_STOP_CODEX_COMMAND: command, CODEX_HOME: path.join(gate, "codex-home"), OPENAI_API_KEY: "emergency-stop-fixture-key",
      NODE_OPTIONS: `${webServer.env?.NODE_OPTIONS ?? ""} --import=${path.resolve(import.meta.dirname, "fixtures/composer-stop-codex-loader.mjs")}`,
      BETTER_AUTH_SECRET: process.env.BETTER_AUTH_SECRET ?? "playwright-e2e-emergency-stop-auth-secret",
    },
  },
  outputDir: "../../test-results/emergency-stop",
  reporter: [["list"]],
});

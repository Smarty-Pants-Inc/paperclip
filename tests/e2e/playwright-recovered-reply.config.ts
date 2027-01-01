import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Isolate the reply protocol from other native journeys. Only the test server
// loads the command override, not the production UI build or the user's CLI.
const home = fs.mkdtempSync(path.join(os.tmpdir(), "recovered-reply-"));
const command = path.join(home, "codex.mjs");
fs.copyFileSync(path.resolve(import.meta.dirname, "fixtures/recovered-reply-codex.mjs"), command);
fs.chmodSync(command, 0o700);
process.env.RECOVERED_REPLY_FIXTURE = "1";
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;

export default defineConfig({
  ...base,
  testMatch: "chat-recovered-answer-length.fork.journey.ts",
  workers: 1,
  fullyParallel: false,
  use: { ...base.use, trace: "off" },
  webServer: {
    ...server,
    command: "node --import ./cli/node_modules/tsx/dist/loader.mjs --import ./tests/e2e/fixtures/composer-stop-codex-loader.mjs tests/e2e/start-e2e-server.ts",
    env: {
      ...server?.env,
      HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000",
      PAPERCLIP_STOP_CODEX_COMMAND: command,
      CODEX_HOME: home,
      OPENAI_API_KEY: "recovered-reply-fixture-key",
    },
  },
});

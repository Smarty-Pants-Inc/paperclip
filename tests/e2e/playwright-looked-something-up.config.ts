import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// A dedicated throwaway server and a real Runner. Only the external Codex command is scripted, so the saved files, the
// downloads and the run log that the chat reads are the product's own.
const root = process.env.PAPERCLIP_LOOK_UP_DIR ??= fs.mkdtempSync(path.join(os.tmpdir(), "looked-something-up-"));
const fixture = path.resolve(import.meta.dirname, "fixtures/looked-something-up-codex.mjs");
const command = path.join(root, "codex");
const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
fs.mkdirSync(path.join(root, "home"), { recursive: true });
fs.writeFileSync(command, `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(fixture)} ${quote(root)} "$@"\n`, { mode: 0o755 });
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;

export default defineConfig({
  ...base,
  testMatch: "looked-something-up.journey.ts",
  workers: 1,
  fullyParallel: false,
  timeout: 420_000,
  use: {
    ...base.use,
    trace: "retain-on-failure",
    launchOptions: process.env.PAPERCLIP_E2E_CHROMIUM ? { executablePath: process.env.PAPERCLIP_E2E_CHROMIUM } : {},
  },
  outputDir: "../../test-results/looked-something-up",
  reporter: [["list"]],
  webServer: {
    ...server,
    command: "node --import ./cli/node_modules/tsx/dist/loader.mjs --import ./tests/e2e/fixtures/composer-stop-codex-loader.mjs tests/e2e/start-e2e-server.ts",
    env: {
      ...server.env,
      PAPERCLIP_STOP_CODEX_COMMAND: command,
      CODEX_HOME: path.join(root, "home"),
      OPENAI_API_KEY: "look-up-fixture-key",
      PAPERCLIP_AGENT_JWT_SECRET: "look-up-fixture-secret",
      // The journey holds one lock in the server's database, to see a look-up while it runs.
      PAPERCLIP_CONFIG: path.join(root, "config.json"),
    },
  },
});

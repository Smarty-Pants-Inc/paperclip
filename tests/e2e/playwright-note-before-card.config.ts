import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Isolated server + real Runner, with only the Codex app-server scripted.
const root = process.env.PAPERCLIP_NOTE_DIR ??= mkdtempSync(join(tmpdir(), "note-before-card-"));
const command = join(root, "codex");
const quote = (s: string) => "'" + s.replaceAll("'", "'\\''") + "'";
writeFileSync(command, `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(join(import.meta.dirname, "fixtures/note-before-card-codex.mjs"))} ${quote(root)} "$@"\n`, { mode: 0o755 });
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;
export default defineConfig({
  ...base,
  testMatch: "note-before-card.fork.journey.ts",
  workers: 1, fullyParallel: false, timeout: 120_000,
  outputDir: "../../test-results/note-before-card",
  reporter: "list",
  use: { ...base.use, video: "on", trace: "off",
    launchOptions: process.env.PAPERCLIP_E2E_CHROMIUM ? { executablePath: process.env.PAPERCLIP_E2E_CHROMIUM } : {} },
  webServer: {
    ...server,
    command: "node --import ./cli/node_modules/tsx/dist/loader.mjs --import ./tests/e2e/fixtures/composer-stop-codex-loader.mjs tests/e2e/start-e2e-server.ts",
    env: { ...server.env, PAPERCLIP_STOP_CODEX_COMMAND: command, CODEX_HOME: root,
      OPENAI_API_KEY: "note-fixture", PAPERCLIP_CHAT_PROSE_BESIDE_CARD: process.env.PAPERCLIP_CHAT_PROSE_BESIDE_CARD ?? "1" },
  },
});

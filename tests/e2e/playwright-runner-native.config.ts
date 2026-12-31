import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Opt-in native coverage uses real runnerd with the repo's deterministic Codex
// protocol fixture. Never let this suite fall through to a logged-in real Codex.
// Unlike the composer-stop config, turns complete (no --hold-turn), so agent
// setup's provider hello probe passes and replies are saved. Build and run as
// in doc/composer-stop.md, with --config tests/e2e/playwright-runner-native.config.ts.
const fixture = process.env.PAPERCLIP_STOP_FAKE_CODEX;
const fixtureDir = fs.mkdtempSync(
  path.join(os.tmpdir(), "runner-native-provider-"),
);
const logPath =
  process.env.PAPERCLIP_STOP_CODEX_LOG ??
  path.join(fixtureDir, "codex-calls.log");
process.env.PAPERCLIP_STOP_CODEX_LOG = logPath;
if (fixture) {
  if (!path.isAbsolute(fixture) || !fs.existsSync(fixture))
    throw new Error(
      "PAPERCLIP_STOP_FAKE_CODEX must name the built fake-codex-app-server binary",
    );
  fs.mkdirSync(path.join(fixtureDir, "codex-home"));
  const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
  fs.writeFileSync(
    path.join(fixtureDir, "codex"),
    // While the file "<log>.hold" exists, a provider that starts is busy until it is stopped (fixtures/busy-codex.mjs).
    `#!/bin/sh\nset -- ${quote(fixture)} --state-file ${quote(fixtureDir)}/state-$$.json --call-log ${quote(logPath)} "$@"
[ -e ${quote(`${logPath}.hold`)} ] && exec env -u NODE_OPTIONS ${quote(process.execPath)} ${quote(path.resolve(import.meta.dirname, "fixtures/busy-codex.mjs"))} "$@"
exec "$@"\n`,
    { mode: 0o755 },
  );
}
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;
export default defineConfig({
  ...base,
  testMatch: ["chat-report-reopened.fork.journey.ts", "agent-chat-runner-reply-permalink.fork.journey.ts", "chat-new-session-reason.fork.journey.ts", "stopped-agent-message-notice.fork.journey.ts"],
  timeout: 180_000,
  webServer: {
    ...server,
    env: {
      ...server?.env,
      HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000",
      PATH: `${fixtureDir}${path.delimiter}${process.env.PATH ?? ""}`,
      ...(fixture ? {
        // Provider selection prefers the installed dependency over PATH.
        // Scope this override and its empty credential home to the test server.
        PAPERCLIP_STOP_CODEX_COMMAND: path.join(fixtureDir, "codex"),
        CODEX_HOME: path.join(fixtureDir, "codex-home"),
        OPENAI_API_KEY: "composer-stop-fixture-key",
        NODE_OPTIONS: `${server?.env?.NODE_OPTIONS ?? ""} --import=${path.resolve(import.meta.dirname, "fixtures/composer-stop-codex-loader.mjs")}`,
      } : {}),
    },
  },
});

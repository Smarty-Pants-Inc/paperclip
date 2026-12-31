import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork config for the composer-stop native arm. It runs a fork copy of the
// upstream spec (identical scenario and arms; one stale UI label assertion
// adapted to this fork's person-Stop footer, see the comment in
// composer-stop.fork.journey.ts) with a fork wrapper around the deterministic
// Codex protocol fixture. The wrapper answers the agent setup hello probe
// normally and passes --hold-turn only to the run's real turn. The upstream
// config holds every turn, including the setup probe, so the agent stays in
// setup verification and the queued run is never claimed.
const fixture = process.env.PAPERCLIP_STOP_FAKE_CODEX;
const fixtureDir = fs.mkdtempSync(
  path.join(os.tmpdir(), "composer-stop-provider-fork-"),
);
const logPath =
  process.env.PAPERCLIP_STOP_CODEX_LOG ??
  path.join(fixtureDir, "codex-calls.log");
process.env.PAPERCLIP_STOP_CODEX_LOG = logPath;
const releasePath = process.env.PAPERCLIP_STOP_CODEX_RELEASE ??
  path.join(fixtureDir, "release-real-turn");
process.env.PAPERCLIP_STOP_CODEX_RELEASE = releasePath;
if (fixture) {
  if (!path.isAbsolute(fixture) || !fs.existsSync(fixture))
    throw new Error(
      "PAPERCLIP_STOP_FAKE_CODEX must name the built fake-codex-app-server binary",
    );
  fs.mkdirSync(path.join(fixtureDir, "codex-home"));
  const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
  const wrapper = path.resolve(
    import.meta.dirname,
    "fixtures/composer-stop-codex-wrapper.fork.mjs",
  );
  fs.writeFileSync(
    path.join(fixtureDir, "codex"),
    `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(wrapper)} ${quote(fixture)} ${quote(fixtureDir)}/state-$$.json ${quote(logPath)} ${quote(releasePath)} "$@"\n`,
    { mode: 0o755 },
  );
}
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;
export default defineConfig({
  ...base,
  testMatch: "composer-stop.fork.journey.ts",
  timeout: 90_000,
  webServer: {
    ...server,
    env: {
      ...server?.env,
      HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000",
      PATH: `${fixtureDir}${path.delimiter}${process.env.PATH ?? ""}`,
      PAPERCLIP_STOP_CODEX_RELEASE: releasePath,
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

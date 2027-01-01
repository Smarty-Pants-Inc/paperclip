import fs from "node:fs";
import { createRequire } from "node:module";
import { gzipSync } from "node:zlib";
import { tmpdir as tlTmp } from "node:os";
// Measurement only, never for the line: which waits a test meets, in this process and in the servers it starts.
process.env.TL_DIR = fs.mkdtempSync(`${tlTmp()}/waits-`);
const timelinePath = `${import.meta.dirname}/helpers/wait-timeline.cjs`;
createRequire(import.meta.url)(timelinePath);
process.env.NODE_OPTIONS = `${process.env.NODE_OPTIONS ?? ""} --require=${timelinePath}`;
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { beforeEach, expect } from "vitest";
import { markServerEnvironment } from "@paperclipai/adapter-utils/remote-command-environment";
import os from "node:os";
import path from "node:path";

// Keep the original home available only for read-only host port-lease checks.
process.env.PAPERCLIP_TEST_HOST_HOME ??= process.env.PAPERCLIP_HOME?.trim() || path.join(os.homedir(), ".paperclip");

// Receipt-spool recovery must never scan a developer's instance during tests.
const { home: paperclipTestHome, cleanup: cleanupPaperclipTestHome } = createIsolatedTestHome();
process.env.PAPERCLIP_HOME = paperclipTestHome;
process.env.PAPERCLIP_CONFIG = path.join(paperclipTestHome, "config.json");
process.env.PAPERCLIP_INSTANCE_ID = `vt-${process.pid}`;
// Setup-file afterAll hooks run before suites drain asynchronous heartbeats.
// Cleanup at worker exit, after all suite teardown, avoids deleting live state.
process.once("exit", cleanupPaperclipTestHome);
markServerEnvironment();

if (!process.env.CODEX_HOME) {
  const codexHome = fs.mkdtempSync(path.join(os.tmpdir(), "paperclip-vitest-codex-home-"));
  fs.writeFileSync(path.join(codexHome, "auth.json"), '{"OPENAI_API_KEY":"sk-vitest"}\n', { mode: 0o600 });
  process.env.CODEX_HOME = codexHome;
}

// Only the direct helper suite's isolated worker needs a clean PATH. Its bare
// `git credential fill` must reach Git, not the agent's GitHub launcher.
if (
  process.platform === "linux" &&
  expect.getState().testPath === path.join(import.meta.dirname, "git-credentials.test.ts") &&
  fs.existsSync("/usr/bin/git")
) {
  process.env.PATH = "/usr/bin:/bin";
}

// The automatic Tailscale HTTPS default (PAP-17158) probes for a real host
// broker socket, so leaving it enabled would make every test that starts a
// service named `paperclip-dev` behave differently on a broker-capable host
// than on CI. Tests that exercise the default opt in explicitly.
if (!process.env.PAPERCLIP_MANAGED_RUNTIME_HTTPS) {
  process.env.PAPERCLIP_MANAGED_RUNTIME_HTTPS = "off";
}

beforeEach(async () => {
  const { invalidateInstanceSettingsCache } = await import("../services/instance-settings-cache.js");
  invalidateInstanceSettingsCache();
});

{ const mark = (globalThis as any).__tlmark; if (mark) { const { beforeEach: b, afterEach: a, afterAll: z } = await import("vitest");
  b(ctx => { mark("test", { name: ctx.task.name }); }); a(ctx => { mark("testend", { name: ctx.task.name, state: ctx.task.result?.state }); }); 
  z(async () => { await new Promise(resolve => setTimeout(resolve, 1_500)); const dir = process.env.TL_DIR!;
    const all = fs.readdirSync(dir).map(name => fs.readFileSync(`${dir}/${name}`, "utf8").replaceAll(/^\{/gm, `{"pid":"${name.slice(0, -6)}",`)).join("");
    const text = gzipSync(all).toString("base64"), file = expect.getState().testPath!.split("/").pop();
    for (let n = 0; n * 1900 < text.length; n++) process.stdout.write(`TLGZ ${file} ${n} ${text.slice(n * 1900, (n + 1) * 1900)}\n`); }); } }

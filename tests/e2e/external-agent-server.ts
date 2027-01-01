import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs";
import { createRequire } from "node:module";
import os from "node:os";
import path from "node:path";
import { expect, test as base } from "@playwright/test";

const server = path.resolve(import.meta.dirname, "../../server");
const loader = createRequire(path.join(server, "package.json")).resolve("tsx");
const port = String(Number(process.env.PAPERCLIP_E2E_PORT ?? 3118));
const binary = process.env.PAPERCLIP_RUNNER_BINARY;
export const BASE = `http://127.0.0.1:${port}`;

interface TestServer {
  home: string;
  restart(): Promise<void>;
}

// Playwright's webServer.env extends the caller's environment. Spawn with an
// allow-list instead, in a fresh cwd with its own config and no dotenv files.
export const test = base.extend<{ instance: TestServer }>({
  instance: async ({}, use) => {
    const home = fs.mkdtempSync(path.resolve(os.tmpdir(), "refused-tool-e2e-"));
    const authSecret = randomUUID(), jwtSecret = randomUUID();
    let child: ChildProcess | undefined;
    async function start() {
      const health = () => fetch(`${BASE}/api/health`).then(r => r.ok, () => false);
      if (await health()) throw new Error("Test server port in use");
      child = spawn(process.execPath, ["--import", loader, path.join(server, "src/index.ts")], {
        cwd: home,
        stdio: ["ignore", "ignore", "inherit"],
        env: {
          PATH: process.env.PATH ?? "", HOME: home, TMPDIR: home, PAPERCLIP_CONFIG: path.join(home, "config.json"), PAPERCLIP_HOME: home, NODE_ENV: "test", LANG: "C.UTF-8",
          HOST: "127.0.0.1", PORT: port, SERVE_UI: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
          PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
          PAPERCLIP_PUBLIC_URL: "https://paperclip.test", PAPERCLIP_ALLOWED_HOSTNAMES: "paperclip.test,127.0.0.1,localhost",
          PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_MIGRATION_AUTO_APPLY: "true", PAPERCLIP_DB_BACKUP_ENABLED: "false",
          PAPERCLIP_TELEMETRY_DISABLED: "1", DO_NOT_TRACK: "1", PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false",
          BETTER_AUTH_SECRET: authSecret, PAPERCLIP_AGENT_JWT_SECRET: jwtSecret,
          ...(binary ? { PAPERCLIP_RUNNER_BINARY: path.resolve(binary) } : {}),
        },
      });
      await expect.poll(() => {
        if (child?.exitCode !== null || child.signalCode) throw new Error("Test server exited during startup");
        return health();
      }, { timeout: 180_000 }).toBe(true);
    }
    async function stop() {
      if (child && child.exitCode === null && !child.signalCode) {
        const exit = once(child, "exit");
        child.kill("SIGTERM");
        await exit;
      }
    }
    try {
      await start();
      await use({ home, async restart() {
        // Use the normal controller hand-off, preserving the live runner.
        fs.writeFileSync(path.join(home, "instances/default/hot-restart-intent.json"), JSON.stringify({
          version: 1, requestedAt: new Date().toISOString(), previousServerPid: child!.pid,
        }));
        await stop();
        await start();
      } });
    } finally {
      await stop();
      // This test's database, keys and sessions. The server seals its context
      // bundles against writing, so open the folders before removing them.
      for (const entry of fs.readdirSync(home, { recursive: true, withFileTypes: true })) {
        if (entry.isDirectory()) fs.chmodSync(path.join(entry.parentPath, entry.name), 0o700);
      }
      fs.rmSync(home, { recursive: true, force: true });
    }
  },
});

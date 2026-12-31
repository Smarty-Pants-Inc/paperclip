import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { removeTestHome } from "../helpers/remove-test-home.js";
import { instrumentNavLog } from "./helpers/onboarding-landing";
import { assertOnlyChatExists, installLaunchIntercepts, runOnboardingWizard } from "./conference-room-onboarding.shared";

// The shared server can already contain companies from another journey. Only
// the first-company case needs a private instance; use the normal E2E bootstrap.
const firstCompany = test.extend({
  baseURL: [async ({}, use) => {
    const socket = createServer().listen(0, "127.0.0.1");
    await once(socket, "listening");
    const address = socket.address();
    socket.close();
    await once(socket, "close");
    if (!address || typeof address === "string") throw new Error("Expected a loopback port");
    const origin = `http://127.0.0.1:${address.port}`;
    const home = await mkdtemp(path.join(tmpdir(), "first-company-"));
    const server = spawn(process.execPath, [
      "--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"),
      "--input-type=module", "-e", 'await import("./tests/e2e/start-e2e-server.ts"); process.send("ready");',
    ], {
      stdio: ["ignore", "ignore", "inherit", "ipc"],
      env: {
        ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_API_URL: origin,
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: undefined, PAPERCLIP_E2E_SERVER_CONFIG: undefined,
        PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "local_trusted",
        PAPERCLIP_OPEN_ON_LISTEN: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_E2E_BUILD_UI: "0",
      },
    });
    const exited = once(server, "exit");
    try {
      const [ready] = await Promise.race([once(server, "message"), exited]);
      if (ready !== "ready") throw new Error("Onboarding server exited before startup");
      await use(origin);
    } finally {
      try {
        server.kill("SIGTERM");
        await exited;
      } finally {
        removeTestHome(home);
      }
    }
  }, { scope: "test", timeout: 120_000 }],
});

test.describe("Chat launch after onboarding wizard", () => {
  for (const [title, existing] of [
    ["opens chat without creating a task or project", false],
    ["lands on chat even when a company already exists", true],
  ] as const) {
    const journey = existing ? test : firstCompany;
    journey(title, async ({ page, baseURL }) => {
      await instrumentNavLog(page);
      await installLaunchIntercepts(page, baseURL);
      if (existing) {
        const seed = await page.request.post("/api/companies", { data: { name: `Existing ${Date.now()}` } });
        expect(seed.ok()).toBe(true);
      }
      const before = await page.request.get("/api/companies");
      expect(before.ok()).toBe(true);
      const companies = await before.json();
      if (existing) expect(companies.length).toBeGreaterThan(0);
      else expect(companies).toEqual([]);

      const company = `Welcome ${Date.now()}`;
      await runOnboardingWizard(page, company);
      await expect(page).toHaveURL(/\/chats\/[^/]+$/);
      const landing = page.url();
      // The fork opens the conversation alone. Show the list before checking its only link.
      const show = page.getByRole("button", { name: "Show chat list", exact: true });
      await expect(show).toHaveAttribute("aria-pressed", "false");
      await expect(page.getByRole("navigation", { name: "Agent conversations" })).toHaveCount(0);
      await show.click();
      await assertOnlyChatExists(page, company);
      await expect(page).toHaveURL(landing);
      const paths = await page.evaluate(() => (window as unknown as { __navLog: string[] }).__navLog);
      expect(paths.filter(path => /\/dashboard(\/|$)/.test(path))).toEqual([]);
    });
  }
});

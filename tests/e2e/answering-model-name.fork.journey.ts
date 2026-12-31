import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { removeTestHome } from "../helpers/remove-test-home.js";

// The operator's setting is read by the server, and only a signed-in person's pages get it. So each case needs its own
// authenticated server: the shared local board has no setting and no signed-out viewer.
async function authenticatedServer(setting: string) {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "answering-model-"));
  const server = spawn(process.execPath, [
    "--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"),
    "--input-type=module", "-e", 'await import("./tests/e2e/start-e2e-server.ts"); process.send("ready");',
  ], {
    stdio: ["ignore", "ignore", "inherit", "ipc"],
    env: {
      ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home,
      PAPERCLIP_CONFIG: path.join(home, "config.json"), PAPERCLIP_API_URL: origin,
      PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_AUTH_DISABLE_SIGN_UP: "false",
      PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(),
      PAPERCLIP_MODEL_ANSWER_NAMES: setting,
    },
  });
  const exited = once(server, "exit");
  return {
    origin,
    ready: Promise.race([once(server, "message"), exited]),
    async stop() {
      server.kill("SIGTERM");
      await exited;
      removeTestHome(home);
    },
  };
}

const since = "2026-12-21T22:31:00Z";
const names = [{ saved: "example-model-1", savedLabel: "Example 1", shown: "Example 2", since }];

for (const { title, setting, named } of [
  { title: "pages print the model that answers, and the saved name beside it", setting: JSON.stringify(names), named: true },
  { title: "an invalid setting changes nothing", setting: '[{"saved":"example-model-1"}]', named: false },
]) {
  test(title, async ({ browser, playwright }, info) => {
    test.setTimeout(180_000);
    const page: Page = await browser.newPage({ serviceWorkers: "block" });
    const server = await authenticatedServer(setting);
    const { origin } = server;
    const stranger = await playwright.request.newContext();
    async function post(route: string, data: object = {}) {
      const response = await page.request.post(`${origin}/api/${route}`, { headers: { Origin: origin }, data });
      expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
      return response.json();
    }
    try {
      expect(await server.ready).toEqual(["ready"]);
      await post("auth/sign-up/email", { name: "Ari Admin", email: `${randomUUID()}@example.test`, password: randomUUID() });
      await post("bootstrap/claim");
      const signedIn = await (await page.request.get(`${origin}/api/health`)).json();
      const signedOut = await (await stranger.get(`${origin}/api/health`)).json();
      expect(signedIn.status).toBe("ok");
      expect(signedIn.modelAnswers).toEqual(named ? names : undefined);
      expect(signedOut).not.toHaveProperty("modelAnswers");

      const company = await post("companies", { name: "Amber Studio" });
      const runtimeConfig = { heartbeat: { enabled: false, wakeOnDemand: true } };
      const agent = await post(`companies/${company.id}/agents`, { name: "Garden Guide", adapterType: "pi_local",
        adapterConfig: { model: "paperclip/example-model-1" }, runtimeConfig });
      await post(`companies/${company.id}/agents`, { name: "Trail Guide", adapterType: "pi_local", reportsTo: agent.id,
        adapterConfig: { model: "paperclip/other-model" }, runtimeConfig });
      const worker = await post(`companies/${company.id}/agents`, { name: "River Guide", adapterType: "process", reportsTo: agent.id,
        adapterConfig: { command: "true" }, runtimeConfig });
      const { token } = await post(`agents/${agent.id}/keys`, { name: "journey" });
      const asAgent = await (await stranger.get(`${origin}/api/health`, { headers: { Authorization: `Bearer ${token}` } })).json();
      expect(asAgent).toHaveProperty("serverInfo");
      expect(asAgent).not.toHaveProperty("modelAnswers");
      await page.route("**/api/announcements/current", route => route.fulfill({ json: null }));
      const home = `${origin}/${company.issuePrefix}`;

      // The list of all agents.
      await page.goto(`${home}/agents/all`);
      const row = (name: string) => page.getByRole("table", { name: "Agent roster" }).getByRole("row").filter({ hasText: name });
      const cell = row("Garden Guide").getByRole("cell", { name: named ? "Example 2" : "paperclip/example-model-1", exact: true });
      await expect(cell).toBeVisible();
      if (named) await expect(cell).toHaveAttribute("title", "Saved name: Example 1");
      await expect(row("Trail Guide").getByRole("cell", { name: "paperclip/other-model", exact: true })).toBeVisible();
      await page.screenshot({ path: info.outputPath("agents.png") });

      // The organization chart.
      await page.getByRole("button", { name: "Org chart view" }).click();
      const cards = page.locator(".org-card-model-name");
      await expect(cards.filter({ hasText: named ? /^Example 2$/ : /^example-model-1$/ })).toBeVisible();
      await expect(cards.filter({ hasText: /^other-model$/ })).toBeVisible();
      await page.screenshot({ path: info.outputPath("org.png") });

      // The agent's settings name both, and saving another setting keeps the saved id.
      await page.goto(`${home}/agents/${agent.urlKey}/runtime`);
      const model = page.getByText(named ? "Example 2 (saved name: Example 1)" : "paperclip/example-model-1").first();
      await expect(model).toBeVisible();
      await model.scrollIntoViewIfNeeded();
      await page.screenshot({ path: info.outputPath("settings.png") });
      const saved = await (await page.request.get(`${origin}/api/agents/${agent.id}`)).json();
      expect(saved.adapterConfig.model).toBe("paperclip/example-model-1");

      // The composer of a chat with the agent.
      await page.goto(`${home}/chats/${agent.id}`);
      await expect(page.getByRole("button").filter({ hasText: named ? "Example 2" : "example-model-1" }).first()).toBeVisible();
      await page.screenshot({ path: info.outputPath("composer.png") });

      // A run's page names what answered that run: before the change, the saved model itself.
      const run = await post(`agents/${worker.id}/wakeup`, { source: "on_demand", triggerDetail: "manual" });
      const detail = `${origin}/api/heartbeat-runs/${run.id}`;
      await expect.poll(async () => (await (await page.request.get(detail)).json()).status).toBe("succeeded");
      for (const [startedAt, shown] of [["2026-12-21T22:30:59Z", "example-model-1"], [since, named ? "Example 2" : "example-model-1"]] as const) {
        // Only the model and the time are made up; no provider runs here.
        await page.route(url => /\/heartbeat-runs(\/[^/]+)?$/.test(url.pathname), async route => {
          const response = await route.fetch();
          const body = await response.json();
          const patch = (item: Record<string, unknown>) => item?.id === run.id
            ? { ...item, startedAt, createdAt: startedAt, usageJson: { model: "example-model-1", inputTokens: 1, outputTokens: 1 } } : item;
          await route.fulfill({ response, json: Array.isArray(body) ? body.map(patch) : patch(body) });
        });
        await page.goto(`${home}/agents/${worker.urlKey}/runs/${run.id}`);
        await expect(page.getByText(shown, { exact: true }).first()).toBeVisible();
        await page.screenshot({ path: info.outputPath(`run-${startedAt === since ? "after" : "before"}.png`) });
        await page.unrouteAll({ behavior: "wait" });
        await page.route("**/api/announcements/current", route => route.fulfill({ json: null }));
      }
    } finally {
      await Promise.all([page.close(), stranger.dispose()]).finally(() => server.stop());
    }
  });
}

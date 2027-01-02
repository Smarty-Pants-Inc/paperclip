import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { expect, test } from "@playwright/test";
import { removeTestHome } from "../helpers/remove-test-home.js";

// A separate server so the two protocol catalogs and gateway do not affect any other journey.
let taskUrl: string;
let stopServer: (() => Promise<void>) | undefined;
test.beforeAll(async () => {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(join(tmpdir(), "model-picker-"));
  const server = spawn(process.execPath, [
    "--import", resolve("cli/node_modules/tsx/dist/loader.mjs"), "--input-type=module", "-e", `
    await import("./tests/e2e/start-e2e-server.ts");
    const { createDb, environments } = await import("./packages/db/src/index.ts");
    const { addWorker, installCatalog, mixedGateway, pick } = await import("./server/src/__tests__/helpers/task-model-protocol.fork.ts");
    const db = createDb(process.env.DATABASE_URL);
    await installCatalog(process.env.PAPERCLIP_HOME);
    const gateway = await mixedGateway();
    const post = async (path, body) => {
      const res = await fetch(process.env.PAPERCLIP_API_URL + "/api/" + path, { method: "POST",
        headers: { "Content-Type": "application/json", Origin: process.env.PAPERCLIP_API_URL }, body: JSON.stringify(body) });
      if (!res.ok) throw new Error(path + " returned " + res.status);
      return res.json();
    };
    const company = await post("companies", { name: "Workshop" });
    const [env] = await db.insert(environments).values({ name: "Workspace", driver: "sandbox", status: "active" }).returning();
    const holder = await addWorker(db, company.id, "local-board", gateway.url, "openai", "North", env.id);
    await addWorker(db, company.id, "local-board", gateway.url, "anthropic", "South", env.id);
    const task = await post("companies/" + company.id + "/issues", { title: "Check the draft", assigneeAgentId: holder.id,
      status: "backlog", assigneeAdapterOverrides: pick("gpt-5.4") });
    process.send("/" + company.issuePrefix + "/issues/" + task.identifier);
  `], { stdio: ["ignore", "ignore", "inherit", "ipc"], env: { ...process.env, PORT: String(address.port),
    PAPERCLIP_API_URL: origin, PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: join(home, "config.json"),
    PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH: home, PAPERCLIP_DEPLOYMENT_MODE: "local_trusted",
    PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_OPEN_ON_LISTEN: "false" } });
  const exited = once(server, "exit");
  stopServer = async () => {
    server.kill("SIGTERM");
    await exited;
    removeTestHome(home);
  };
  const [path] = await Promise.race([once(server, "message"), exited]);
  if (typeof path !== "string") throw new Error("Test server exited before setup finished");
  taskUrl = origin + path;
});
test.afterAll(async () => { await stopServer?.(); });

test("a rejected task model restores the saved model and keeps the draft", async ({ page }, testInfo) => {
  const refusal = /North's AI connection can't run Claude Sonnet 4.6; agents who can: South/;
  const chooseClaude = async () => {
    await page.getByRole("button", { name: "Choose exact model" }).click();
    await page.getByRole("searchbox", { name: "Search or paste a model ID" }).fill("paperclip/claude-sonnet-4-6");
    await page.getByRole("button", { name: /Use exact ID/ }).click();
    await page.keyboard.press("Escape");
  };
  for (const width of [1280, 390]) {
    await page.setViewportSize({ width, height: 844 });
    await page.goto(taskUrl);
    const editor = page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]');
    await editor.fill("Check the next paragraph");
    const label = page.getByTestId("task-chat-composer-model-label");
    await expect(label).toHaveText(/gpt-5.4/i);
    await label.click();
    await chooseClaude();
    await expect(label).toHaveText(/sonnet/i);
    const result = page.waitForResponse(response => response.request().method() === "PATCH" && response.url().includes("/api/issues/"));
    await page.getByTestId("task-chat-composer-send").click();
    expect((await result).status()).toBe(422);
    await expect(page.getByText(refusal).first()).toBeVisible();
    await expect(editor).toHaveText("Check the next paragraph");
    await expect(label).toHaveText(/gpt-5.4/i);
    await page.screenshot({ path: testInfo.outputPath(`refusal-${width}.png`) });
  }

  await page.setViewportSize({ width: 1280, height: 844 });
  await page.goto(taskUrl);
  const panel = page.getByRole("button", { name: /^(Show|Hide) properties$/ });
  await expect(panel).toBeVisible();
  if (await panel.getAttribute("aria-label") === "Show properties") await panel.click();
  await page.getByRole("option", { name: "Properties" }).click();
  const holder = page.getByText("North", { exact: true }).last();
  await holder.click();
  await page.getByRole("button", { name: /South/ }).click();
  await expect(page.getByText(/South's AI connection can't run .*agents who can: North/).first()).toBeVisible();
  await expect(holder).toBeVisible();

  await page.getByRole("button", { name: "New task", exact: true }).first().click();
  const dialog = page.getByRole("dialog").filter({ has: page.getByRole("heading", { name: "New task" }) });
  const draft = dialog.getByRole("textbox", { name: "editable markdown" });
  await draft.fill("Another draft");
  await dialog.getByTestId("task-chat-composer-assignee").click();
  await page.getByRole("option", { name: /North/ }).click();
  const model = dialog.getByTestId("task-chat-composer-model-label");
  await model.click();
  await chooseClaude();
  await dialog.getByTestId("task-chat-composer-send").click();
  await expect(dialog.getByText(refusal).first()).toBeVisible();
  await expect(draft).toHaveText("Another draft");
  await expect(model).toHaveText(/gpt-5.4/i);
});

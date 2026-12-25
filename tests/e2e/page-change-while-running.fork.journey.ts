import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

// The service worker answers for page code, so a request that the test holds back would never be seen.
test.use({ serviceWorkers: "block" });
test.setTimeout(200_000);

const COMPOSER = '[data-testid="task-chat-composer-input"]';
// React ends a page change that is drawn as a transition after five seconds at the latest, and not before while live
// updates keep restarting it. A page change drawn at once stays far under this on a slow processor too.
const DRAWN_WITHIN_MS = 4_000;

const paragraph = "The build is green and the change is small. It touches `one file` and **nothing else**. ".repeat(12);
const message = (n: number) => `## Step ${n}\n\n${paragraph}\n\n- first [link](https://example.test/${n})\n- second\n\n| a | b |\n|---|---|\n| ${n} | x |\n\n\`\`\`ts\n${"console.log(value);\n".repeat(12)}\`\`\`\n`;

/** Clicks Inbox in the sidebar. Returns how long the chat stayed on screen after the click, measured in the page. */
async function openInbox(page: Page) {
  await page.evaluate((composer) => {
    const seen: { click?: number; left?: number } = (window as any).__pageChange = {};
    document.addEventListener("click", () => { seen.click = performance.now(); }, { capture: true, once: true });
    const watch = () => {
      if (seen.click && !document.querySelector(composer)) seen.left = performance.now();
      else requestAnimationFrame(watch);
    };
    requestAnimationFrame(watch);
  }, COMPOSER);
  await page.getByRole("link", { name: /^Inbox/ }).first().click({ noWaitAfter: true });
  await expect.poll(() => page.evaluate(() => Boolean((window as any).__pageChange.left)), { timeout: 60_000 }).toBe(true);
  return page.evaluate(() => Math.round((window as any).__pageChange.left - (window as any).__pageChange.click));
}

// A long chat with a running reply, on a slow processor: a click on Inbox leaves the chat at once, every time.
test("a click on Inbox answers at once while the chat's reply is running", async ({ page, request }) => {
  const f = await setup(request);
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  try {
    await page.goto(f.route);
    await send(page, "First question.");
    let chat: any;
    let person: string | undefined;
    await expect.poll(async () => {
      chat = await json(await request.get(f.chatPath));
      const comments = chat ? await json(await request.get(`/api/issues/${chat.id}/comments`)) as any[] : [];
      person = comments.find(comment => comment.authorUserId)?.authorUserId;
      return comments.some(comment => comment.authorAgentId);
    }, { timeout: 60_000 }).toBe(true);
    for (let n = 0; n < 160; n++) await sql`
      insert into issue_comments (company_id, issue_id, author_type, author_user_id, author_agent_id, body, created_at, updated_at)
      values (${f.company.id}::uuid, ${chat.id}::uuid, ${n % 2 ? "agent" : "user"}, ${n % 2 ? null : person!}, ${n % 2 ? f.agent.id : null},
        ${message(n)}, now() - make_interval(mins => ${400 - n}), now())`;
    // The next reply runs for the rest of the test and writes a line every 30 ms.
    await json(await request.patch(`/api/agents/${f.agent.id}`, { data: { adapterConfig: { command: process.execPath, graceSec: 1,
      args: ["-e", "let n=0;setInterval(()=>console.log('line '+(n++)+' word'.repeat(40)),30);setTimeout(()=>process.exit(0),170000)"] } } }));
    await page.goto(f.route);
    await expect(page.locator(COMPOSER).last()).toBeVisible({ timeout: 30_000 });
    await send(page, "Second question.");
    await expect.poll(async () => (await json(await request.get(`/api/companies/${f.company.id}/live-runs`))).length, { timeout: 30_000 }).toBe(1);
    await page.waitForTimeout(3_000);

    const processor = await page.context().newCDPSession(page);
    const times: number[] = [];
    for (let round = 0; round < 3; round++) {
      await processor.send("Emulation.setCPUThrottlingRate", { rate: 4 });
      await page.waitForTimeout(1_000);
      times.push(await openInbox(page));
      await processor.send("Emulation.setCPUThrottlingRate", { rate: 1 });
      await expect(page).toHaveURL(/\/decisions$/);
      // Back opens the chat again, with its messages.
      await page.goBack();
      await expect(page.locator(COMPOSER).last()).toBeVisible({ timeout: 30_000 });
      await expect(page.getByText("Second question.").last()).toBeVisible({ timeout: 30_000 });
      await page.waitForTimeout(2_000);
    }
    expect(Math.max(...times), `the chat stayed for ${times.join(", ")} ms after the click`).toBeLessThan(DRAWN_WITHIN_MS);
  } finally {
    await sql.end();
    await f.restore();
  }
});

// The first visit to a page whose code is still on its way: the click is answered with the loading mark, the sidebar stays.
test("a page whose code is still loading shows that it loads, beside the sidebar", async ({ page, request }) => {
  const f = await setup(request);
  try {
    let release = () => {};
    const held = new Promise<void>(resolve => { release = resolve; });
    await page.route(/\/WhatNeedsMe[^/]*\.(js|tsx)/, async route => { await held; await route.continue(); });
    await page.goto(f.route);
    await expect(page.locator(COMPOSER).last()).toBeVisible({ timeout: 30_000 });
    await page.getByRole("link", { name: /^Inbox/ }).first().click({ noWaitAfter: true });
    // The chat is gone, not only hidden: a hidden chat keeps drawing its live updates, and the new page waits for them.
    await expect(page.locator(COMPOSER)).toHaveCount(0, { timeout: 3_000 });
    await expect(page.getByRole("status").filter({ hasText: "Loading…" })).toBeVisible();
    await expect(page.getByRole("link", { name: /^Inbox/ }).first()).toBeVisible();
    release();
    await expect(page.getByText("Needs attention").first()).toBeVisible({ timeout: 30_000 });
  } finally {
    await f.restore();
  }
});

// Choosing another company opens the page the person last had there, in both directions.
test("a company switch returns to the page the person last had there", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const other = await json(await request.post("/api/companies", { data: { name: `Second company ${Date.now()}` } }));
    await json(await request.post(`/api/companies/${other.id}/agents`, { data: { name: "Beta", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"] }, runtimeConfig: { heartbeat: { enabled: false } } } }));
    const choose = async (company: { name: string }) => {
      const menu = page.getByRole("button", { name: /organization switcher/ }).first();
      await menu.click();
      await page.getByRole("menuitem").filter({ hasText: company.name }).first().click();
      await expect(menu).toHaveAttribute("aria-label", `Open ${company.name} organization switcher`);
    };
    await page.goto(f.route);
    await expect(page.locator(COMPOSER).last()).toBeVisible({ timeout: 30_000 });
    await choose(other);
    await expect(page).toHaveURL(new RegExp(`/${other.issuePrefix}/`));
    await page.getByRole("link", { name: /^Inbox/ }).first().click();
    await expect(page).toHaveURL(new RegExp(`/${other.issuePrefix}/decisions$`));
    await expect(page.getByText("Needs attention").first()).toBeVisible({ timeout: 30_000 });
    await choose(f.company);
    await expect(page).toHaveURL(new RegExp(`${f.route}$`));
    await expect(page.locator(COMPOSER).last()).toBeVisible({ timeout: 30_000 });
    await choose(other);
    await expect(page).toHaveURL(new RegExp(`/${other.issuePrefix}/decisions$`));
  } finally {
    await f.restore();
  }
});

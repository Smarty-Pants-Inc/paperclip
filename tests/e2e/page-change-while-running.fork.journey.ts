import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type CDPSession, type Page } from "@playwright/test";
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

/** Time both the chat leaving and the Inbox controls appearing, in the page. */
async function openInbox(page: Page, processor: CDPSession) {
  // Position the pointer before slowing the CPU. Otherwise locating the link in
  // the long, changing transcript can outlast the reply before a click is sent.
  await page.getByRole("link", { name: /^Inbox/ }).first().hover();
  await page.evaluate((composer) => {
    const seen: { click?: number; left?: number; ready?: number } = (window as any).__pageChange = {};
    document.addEventListener("click", () => { seen.click = performance.now(); }, { capture: true, once: true });
    const watch = () => {
      if (seen.click && !seen.left && !document.querySelector(composer)) seen.left = performance.now();
      if (seen.left && document.querySelector('[data-canonical-toolbar="inbox"]')?.getClientRects().length)
        seen.ready = performance.now();
      else requestAnimationFrame(watch);
    };
    requestAnimationFrame(watch);
  }, COMPOSER);
  await processor.send("Emulation.setCPUThrottlingRate", { rate: 4 });
  await page.mouse.down();
  await page.mouse.up();
  await expect.poll(() => page.evaluate(() => Boolean((window as any).__pageChange.ready)), { timeout: 30_000 }).toBe(true);
  return page.evaluate(() => {
    const { click, left, ready } = (window as any).__pageChange;
    return { chatGone: Math.round(left - click), inboxVisible: Math.round(ready - click) };
  });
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
    await expect.poll(async () => {
      const [run] = await json(await request.get(`/api/companies/${f.company.id}/live-runs`));
      if (!run) return false;
      const response = await request.get(`/api/heartbeat-runs/${run.id}/log?offset=0&limitBytes=65536`);
      if (response.status() === 404) return false; // Live before the first log write.
      return (await json(response)).content.includes("line 10 word");
    }, { timeout: 30_000 }).toBe(true);

    const processor = await page.context().newCDPSession(page);
    const times = [];
    for (let round = 0; round < 3; round++) {
      await expect(page.getByTestId("task-chat-composer-stop").last()).toBeVisible({ timeout: 30_000 });
      times.push(await openInbox(page, processor));
      await expect(page.getByText("Needs attention").first()).toBeVisible({ timeout: 30_000 });
      await processor.send("Emulation.setCPUThrottlingRate", { rate: 1 });
      await expect(page).toHaveURL(/\/decisions$/);
      // Back opens the chat again, with its messages.
      await page.goBack();
      await expect(page.locator(COMPOSER).last()).toBeVisible({ timeout: 30_000 });
      await expect(page.getByText("Second question.").last()).toBeVisible({ timeout: 30_000 });
    }
    console.log("Click to chat removal and visible Inbox controls (ms):", times);
    for (const time of times) {
      expect(time.chatGone).toBeLessThan(DRAWN_WITHIN_MS);
      expect(time.inboxVisible).toBeLessThan(DRAWN_WITHIN_MS);
    }
  } finally {
    await sql.end();
    await f.restore();
  }
});

async function holdRequest(page: Page, url: string | RegExp) {
  let release!: () => void;
  const held = new Promise<void>(resolve => { release = resolve; });
  await page.route(url, async route => { await held; await route.continue(); });
  return release;
}

// The first visit to a page whose code is still on its way: the click is answered with the loading mark, the sidebar stays.
test("a page whose code is still loading shows that it loads, beside the sidebar", async ({ page, request }) => {
  const f = await setup(request);
  const release = await holdRequest(page, /\/WhatNeedsMe[^/]*\.(js|tsx)/);
  try {
    await page.goto(f.route);
    const input = page.locator(COMPOSER).last().locator('[contenteditable="true"],textarea').first();
    await input.fill("Unsent chat draft");
    await page.getByRole("link", { name: /^Inbox/ }).first().click({ noWaitAfter: true });
    // The chat is gone, not only hidden: a hidden chat keeps drawing its live updates, and the new page waits for them.
    await expect(page.locator(COMPOSER)).toHaveCount(0, { timeout: 3_000 });
    await expect(page.getByRole("status").filter({ hasText: "Loading…" })).toBeVisible();
    await expect(page.getByRole("link", { name: /^Inbox/ }).first()).toBeVisible();
    release();
    await expect(page.getByText("Needs attention").first()).toBeVisible({ timeout: 30_000 });
    await page.goBack();
    await expect(input).toHaveText("Unsent chat draft");
  } finally {
    release();
    await f.restore();
  }
});

for (const phone of [false, true]) {
  test.describe(phone ? "phone" : "desktop", () => {
    test.use(phone ? { viewport: { width: 393, height: 852 }, isMobile: true, hasTouch: true } : {});

    const chunk = /\/WhatNeedsMe[^/]*\.(js|tsx)/;

    async function editWaitingMessage(page: Page, request: APIRequestContext, f: Awaited<ReturnType<typeof setup>>) {
      await page.goto(f.route);
      await send(page, { action: "hold" });
      await expect(page.getByText("Provider is streaming and ready to stop.").last()).toBeVisible({ timeout: 60_000 });
      const original = "Book the small room.";
      const edit = "Book the large room instead.";
      const draft = "Also order lunch.";
      await send(page, original);
      const chat = await json(await request.get(f.chatPath));
      const path = `/api/issues/${chat.id}/queued-comments`;
      const queued = async () => (await json(await request.get(path)))
        .entries.map(({ comment }: { comment: { id: string; body: string } }) => ({ id: comment.id, body: comment.body }));
      const input = page.locator(COMPOSER).last().locator('[contenteditable="true"]').first();
      await input.fill(draft);
      const change = page.getByRole("button", { name: "Edit message", exact: true });
      if (phone) await change.tap();
      else {
        await page.getByTestId("task-chat-scroller").getByText(original).hover();
        await change.click();
      }
      await expect(input).toHaveText(original);
      const [{ id }] = await queued();
      await input.press("ControlOrMeta+a");
      await input.pressSequentially(edit);
      await expect(input).toHaveText(edit);
      const inbox = page.getByRole("link", { name: /^Inbox/ }).first();
      const open = () => phone ? inbox.tap() : inbox.click();
      const save = page.getByRole("button", { name: "Save queued message" });
      return { path, id, queued, original, edit, draft, input, open, save };
    }

    test("Back warns when a slow Save conflicts after the editor has returned", async ({ page, request }) => {
      const f = await setup(request);
      const releaseInbox = await holdRequest(page, chunk);
      let releaseSave: (() => void) | undefined;
      try {
        const { path, id, queued, edit, draft, input, open, save } = await editWaitingMessage(page, request, f);
        const target = `${path}/${id}`;
        const { queueId, revision } = await json(await request.get(path));
        releaseSave = await holdRequest(page, target);
        await Promise.all([page.waitForRequest(target), save.click()]);
        await Promise.all([page.waitForRequest(chunk), open()]);
        await expect(page.getByRole("status").filter({ hasText: "Loading…" })).toBeVisible();
        await expect(page.locator(COMPOSER)).toHaveCount(0);

        // The other writer saves first. The original request only reaches the server after Back.
        const other = "Book the meeting hall.";
        await json(await request.patch(target, { data: { queueId, revision, body: other } }));
        await page.goBack();
        await expect(input).toHaveText(edit);
        const response = page.waitForResponse(target);
        releaseSave();
        expect((await response).status()).toBe(409);
        const warning = page.getByTestId("task-chat-queued-edit-error");
        await expect(warning).toContainText("The queue changed");
        await expect(warning).toBeVisible();
        await expect(input).toHaveText(edit);
        expect(await queued()).toEqual([{ id, body: other }]);

        // Leaving again must not separate the warning from permission to retry.
        releaseInbox();
        await open();
        await expect(page.getByText("Needs attention").first()).toBeVisible({ timeout: 30_000 });
        await page.goBack();
        await expect(input).toHaveText(edit);
        await expect(warning).toBeVisible();
        await save.click();
        await expect.poll(queued).toEqual([{ id, body: edit }]);
        await expect(input).toHaveText(draft);
        await expect(warning).toHaveCount(0);
      } finally {
        releaseSave?.();
        releaseInbox();
        await f.restore();
      }
    });

    test("Back keeps a queued edit before and after Inbox loads", async ({ page, request }) => {
      const f = await setup(request);
      const release = await holdRequest(page, chunk);
      try {
        const { id, queued, original, edit, draft, input, open, save } = await editWaitingMessage(page, request, f);
        await Promise.all([page.waitForRequest(chunk), open()]);
        await expect(page.getByRole("status").filter({ hasText: "Loading…" })).toBeVisible();
        await expect(page.locator(COMPOSER)).toHaveCount(0);
        await page.goBack();
        await expect(input).toHaveText(edit);
        await expect(save).toBeEnabled();
        const download = page.waitForResponse(chunk);
        release();
        await (await download).finished();
        await expect(input).toHaveText(edit);
        expect(await queued()).toEqual([{ id, body: original }]);

        // A completed visit unmounts the chat too. Only Save may change the waiting message.
        await open();
        await expect(page.getByText("Needs attention").first()).toBeVisible({ timeout: 30_000 });
        await page.goBack();
        await expect(input).toHaveText(edit);
        await save.click();
        await expect.poll(queued).toEqual([{ id, body: edit }]);
        await expect(input).toHaveText(draft);
        await open();
        await expect(page.getByText("Needs attention").first()).toBeVisible();
        await page.goBack();
        await expect(input).toHaveText(draft);
        await expect(save).toHaveCount(0);
      } finally {
        release();
        await f.restore();
      }
    });
  });
}

test("a reload keeps the edit's revision; Cancel brings back only the ordinary draft", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await send(page, { action: "hold" });
    await expect(page.getByText("Provider is streaming and ready to stop.").last()).toBeVisible({ timeout: 60_000 });
    const original = "Meet on Monday.";
    await send(page, original);
    const input = page.locator(COMPOSER).last().locator('[contenteditable="true"]').first();
    await input.fill("Invite the team.");
    await page.getByTestId("task-chat-scroller").getByText(original).hover();
    await page.getByRole("button", { name: "Edit message", exact: true }).click();
    await expect(input).toHaveText(original);
    await input.press("ControlOrMeta+a");
    await input.pressSequentially("Meet on Friday.");
    await expect(input).toHaveText("Meet on Friday.");

    // Another tab changes the very same message while the writer is away.
    await page.getByRole("link", { name: /^Inbox/ }).first().click();
    await expect(page.getByText("Needs attention").first()).toBeVisible({ timeout: 30_000 });
    const chat = await json(await request.get(f.chatPath));
    const path = `/api/issues/${chat.id}/queued-comments`;
    const queue = await json(await request.get(path));
    const id = queue.entries[0].comment.id;
    await json(await request.patch(`${path}/${id}`, { data: {
      queueId: queue.queueId, revision: queue.revision, body: "Meet on Tuesday.",
    } }));
    await page.goto(f.route);
    await expect(input).toHaveText("Meet on Friday.");
    await expect(page.getByTestId("task-chat-scroller").getByText("Meet on Tuesday.")).toBeVisible();
    await page.getByRole("button", { name: "Save queued message" }).click();
    await expect(page.getByTestId("task-chat-queued-edit-error")).toContainText("The queue changed");
    await expect(input).toHaveText("Meet on Friday.");
    await page.getByRole("button", { name: "Cancel", exact: true }).click();
    await expect(input).toHaveText("Invite the team.");
    await page.reload();
    await expect(input).toHaveText("Invite the team.");
    await expect(page.getByRole("button", { name: "Save queued message" })).toHaveCount(0);
    const saved = await json(await request.get(path));
    expect(saved.entries).toHaveLength(1);
    expect(saved.entries[0].comment).toMatchObject({ id, body: "Meet on Tuesday." });
  } finally {
    await f.restore();
  }
});

test("Back before Profile loads keeps the unsaved General settings draft", async ({ page, request }) => {
  const f = await setup(request);
  const profileChunk = /\/ProfileSettings[^/]*\.(js|tsx)/;
  const release = await holdRequest(page, profileChunk);
  try {
    const general = `/${f.company.issuePrefix}/company/settings`;
    await page.goto(general);
    const description = page.getByPlaceholder("Optional organization description");
    const draft = "Keep this draft until I save.";
    await description.fill(draft);
    await Promise.all([
      page.waitForRequest(profileChunk),
      page.getByRole("link", { name: "Profile", exact: true }).click(),
    ]);
    await expect(page.getByRole("status").filter({ hasText: "Loading…" })).toBeVisible();
    await page.goBack();
    await expect(page).toHaveURL(general);
    await expect(description).toHaveValue(draft);

    // The late download must neither replace General nor save the edit.
    const download = page.waitForResponse(profileChunk);
    release();
    await (await download).finished();
    const saved = await json(await request.get(`/api/companies/${f.company.id}`));
    expect(saved.description).toBe(f.company.description);
    await expect(page).toHaveURL(general);
    await expect(description).toHaveValue(draft);
  } finally {
    release();
    await f.restore();
  }
});

test("a full-page document fills the panel after the task layout is revealed", async ({ page, request }) => {
  const f = await setup(request);
  const release = await holdRequest(page, "**/api/workspace-preferences/me");
  try {
    const issue = await json(await request.post(`/api/companies/${f.company.id}/issues`, {
      data: { title: "Check a plan", status: "backlog" },
    }));
    const body = "This plan should fill the reading pane.";
    await json(await request.put(`/api/issues/${issue.id}/documents/design`, {
      data: { title: "Plan", format: "markdown", body },
    }));
    await page.goto(`/${f.company.issuePrefix}/issues/${issue.identifier}#document-design&viewer=full`);
    const shell = page.getByTestId("shell-prepared-outlet");
    await expect(shell.locator("aside").first()).toBeAttached();
    await expect(shell).toHaveAttribute("hidden", "");
    release();
    const panel = page.locator("aside").filter({ hasText: body });
    await expect(panel.getByText(body)).toBeVisible({ timeout: 30_000 });
    await expect.poll(() => panel.evaluate(el => el.getBoundingClientRect().width > innerWidth / 2)).toBe(true);
  } finally {
    release();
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

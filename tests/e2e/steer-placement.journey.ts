import { existsSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { json } from "./agent-chat.shared";

// pnpm exec playwright test --config tests/e2e/playwright-steer-placement.config.ts
const root = process.env.PAPERCLIP_PLACEMENT_DIR!;
const text = "Compare the plan with last week.";
type Frames = Record<string, string[]>;

test.beforeAll(async ({ request }) => {
  await json(await request.patch("/api/instance/settings/experimental", {
    data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true },
  }));
});

// Observe each animation frame, not just the final location. Ignore drafts and hidden copies.
async function record(page: Page, messages: Record<string, string>) {
  await page.addInitScript((messages) => {
    const frames: Frames = {};
    (window as unknown as { placements: Frames }).placements = frames;
    const tick = () => {
      const history = document.querySelector('[data-testid="task-chat-history-content"]');
      const tray = '[data-testid="task-chat-queued-messages"]';
      const feed = history ? document.createTreeWalker(history, NodeFilter.SHOW_TEXT) : null;
      const rows = [...document.querySelectorAll<HTMLElement>(tray)];
      const visible: string[] = [];
      for (let node = feed?.nextNode(); node; node = feed?.nextNode()) {
        const el = node.parentElement;
        if (el && !el.closest(tray + ',[contenteditable="true"]') && el.getClientRects().length) visible.push(node.textContent ?? "");
      }
      for (const [key, value] of Object.entries(messages)) {
        const inFeed = visible.some((line) => line.includes(value));
        const queued = rows.some((row) => row.innerText.includes(value));
        const where = inFeed ? queued ? "both" : "feed" : queued ? "tray" : null;
        const seen = frames[key] ??= [];
        if (where && seen.at(-1) !== where) seen.push(where);
      }
      requestAnimationFrame(tick);
    };
    requestAnimationFrame(tick);
  }, messages);
}

async function placements(page: Page) {
  const frames = await page.evaluate(() => (window as unknown as { placements: Frames }).placements);
  console.log("Painted locations:", JSON.stringify(frames));
  return frames;
}

async function openChat(page: Page, messages: Record<string, string>, interrupt = false) {
  // One output directory per case and repetition, shared by its probe and reply.
  const dir = test.info().outputPath("provider");
  mkdirSync(dir, { recursive: true });
  writeFileSync(join(root, "current"), dir);
  const company = await json(await page.request.post("/api/companies", { data: { name: `Chat placement ${Date.now()}` } }));
  const agent = await json(await page.request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Planner", role: "engineer", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, ...(interrupt ? { chatDelivery: "interrupt" } : {}) } },
  } }));
  await record(page, messages);
  await page.goto(`/${company.issuePrefix}/chats/${agent.id}`);
  const editor = page.getByRole("textbox", { name: "editable markdown" }).last();
  await editor.waitFor();
  const waitFor = (signal: string) => expect.poll(() => existsSync(join(dir, signal)), { timeout: 60_000 }).toBe(true);
  await waitFor("verified");
  const send = async (body: string) => {
    await editor.fill(body);
    await editor.press("Enter");
  };
  const conversation = () => page.request.get(`/api/companies/${company.id}/chats/${agent.id}`).then(json);
  const expectSteered = async () => {
    const chat = await conversation();
    await expect.poll(async () => {
      const comments = await json(await page.request.get(`/api/issues/${chat.id}/comments`));
      const message = comments.find((entry: { body: string }) => entry.body === text);
      const events = await json(await page.request.get(`/api/issues/${chat.id}/activity`));
      return events.some((event: { action: string; details: { commentId: string } }) =>
        event.action === "issue.queued_comment_steered" && message && event.details.commentId === message.id);
    }, { timeout: 30_000 }).toBe(true);
    await expect(page.getByTestId("task-chat-history-content").getByText(text, { exact: true }).first()).toBeVisible();
  };
  const stop = async () => {
    const chat = await conversation();
    const runs = await json(await page.request.get(`/api/issues/${chat.id}/live-runs`));
    for (const run of runs) await page.request.post(`/api/heartbeat-runs/${run.id}/cancel`, { data: {} });
  };
  return { dir, waitFor, send, stop, editor, expectSteered };
}

test("a text sent while the reply starts stays in the feed until steered", async ({ page }) => {
  const chat = await openChat(page, { text });
  const hold = join(chat.dir, "hold");
  writeFileSync(hold, "");
  try {
    await chat.send("Please review the plan.");
    await chat.waitFor("starting");
    await expect(page.getByRole("button", { name: "Stop", exact: true }).first()).toBeVisible();
    const listed = page.waitForResponse(async (response) => {
      if (!/\/queued-comments(\?|$)/.test(response.url()) || response.request().method() !== "GET") return false;
      const queue = await response.json().catch(() => null);
      return queue?.steeringDisposition === "temporarily_unavailable" &&
        queue.entries.some((entry: { comment: { body: string } }) => entry.comment.body === text);
    });
    await chat.send(text);
    await listed;
    await expect(page.getByText(text, { exact: true }).first()).toBeVisible();
    rmSync(hold);
    await chat.expectSteered();
    expect(await placements(page)).toEqual({ text: ["feed"] });
  } finally {
    rmSync(hold, { force: true });
    await chat.stop();
  }
});

const file = "Use this checklist as well.";
const queued = "Write the summary later.";
const orders = ["file text queue", "file queue text", "queue file text", "queue text file", "text queue file", "text file queue", "file text queue (starting)"];

for (const order of orders) {
  test(`live reply: ${order}`, async ({ page }) => {
    // Also cover a saved Interrupt: the page overrides it with Steer, never a new wire field.
    const override = order === "queue file text";
    const chat = await openChat(page, { file, text, queued }, override);
    try {
      const starting = order.endsWith("(starting)");
      if (starting) writeFileSync(join(chat.dir, "hold"), "");
      await chat.send("Please review the plan.");
      if (starting) await chat.waitFor("starting");
      else await expect(page.getByText("Checking the plan now.").first()).toBeVisible({ timeout: 60_000 });
      for (const action of order.split(" ").slice(0, 3)) {
        const body = action === "file" ? file : action === "queue" ? queued : text;
        const posted = page.waitForResponse((response) => response.request().method() === "POST" &&
          /\/comments$/.test(response.url()) && response.request().postDataJSON().body.startsWith(body));
        if (action === "file") {
          await page.getByTestId("task-chat-composer-actions").locator('input[type="file"]').setInputFiles({
            name: "checklist.txt", mimeType: "text/plain", buffer: Buffer.from("Check the dates."),
          });
          await expect(page.getByTestId("task-chat-composer-attachments")).toContainText("checklist.txt");
          await chat.editor.fill(file);
          await expect(page.getByTestId("task-chat-composer-send")).toBeEnabled();
          await chat.editor.press("Enter");
        } else if (action === "queue") {
          await chat.editor.fill(queued);
          await page.getByTestId("task-chat-composer-send-menu").click();
          await page.getByTestId("task-chat-send-mode-queue").click();
        } else {
          await chat.send(text);
        }
        const response = await posted;
        expect(response.ok()).toBe(true);
        const sent = response.request().postDataJSON();
        if (action === "file") expect(sent.attachmentIds).toHaveLength(1);
        if (action === "queue") expect(sent.chatDelivery.mode).toBe("queue");
        else if (override) expect(sent.chatDelivery).toEqual({ mode: "steer", runId: expect.any(String) });
      }
      await expect.poll(() => page.evaluate(() => Object.values((window as unknown as { placements: Frames }).placements)
        .filter((locations) => locations.length).length)).toBe(3);
      const expected = { file: ["tray"], text: ["feed"], queued: ["tray"] };
      expect(await placements(page)).toEqual(expected);
      if (starting) rmSync(join(chat.dir, "hold"));
      await chat.expectSteered();
      // Pending and saved rows can have separate tray containers during the handoff.
      const rows = page.getByTestId(/^task-chat-queued-message-/);
      await expect(rows.filter({ hasText: file })).toBeVisible();
      await expect(rows.filter({ hasText: queued })).toBeVisible();
      expect(await placements(page)).toEqual(expected);
    } finally {
      rmSync(join(chat.dir, "hold"), { force: true });
      await chat.stop();
    }
  });
}

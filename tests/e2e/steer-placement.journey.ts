import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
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

async function openChat(page: Page, messages: Record<string, string>) {
  const dir = mkdtempSync(join(root, "case-"));
  writeFileSync(join(root, "current"), dir);
  const company = await json(await page.request.post("/api/companies", { data: { name: `Chat placement ${Date.now()}` } }));
  const agent = await json(await page.request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Planner", role: "engineer", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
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

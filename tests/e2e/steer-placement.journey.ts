import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { join, resolve } from "node:path";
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
      const message = comments.find((entry: { body: string }) => entry.body.startsWith(text)); // The page appends a file's link.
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
  return { companyId: company.id as string, dir, waitFor, send, stop, editor, expectSteered, conversation };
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

/** The messages stand in the conversation in this order, once each, and stay so. */
async function expectOrder(page: Page, messages: string[]) {
  const history = page.getByTestId("task-chat-history-content");
  for (const message of messages) await expect(history.getByText(message, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
  for (let look = 0; look < 6; look += 1) {
    const drawn = (await history.innerText()).split("\n").filter((line) => messages.includes(line));
    expect(drawn).toEqual(messages);
    await page.waitForTimeout(500);
  }
}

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
      // Every message stands in the chat, also the ones that wait for the next reply; none has a second place.
      const expected = { file: ["feed"], text: ["feed"], queued: ["feed"] };
      expect(await placements(page)).toEqual(expected);
      if (starting) rmSync(join(chat.dir, "hold"));
      await chat.expectSteered();
      const history = page.getByTestId("task-chat-history-content");
      // The one that waits is outlined wherever it stands. The file joined the reply as the text did.
      const unheard = page.locator('[data-delivery-state="unheard"]');
      await expect(unheard.filter({ hasText: file })).toHaveCount(0);
      await expect(unheard.filter({ hasText: queued })).toHaveCount(1);
      for (const waiting of [file, queued]) await expect(history.getByText(waiting, { exact: true }).first()).toBeVisible();
      await expect(history.getByText("checklist.txt").first()).toBeVisible();
      await expect(page.getByTestId(/^task-chat-queued-message-/)).toHaveCount(0);
      // The text is in the reply and the two others wait: all three still stand in the order sent, also after a reload.
      const sentOrder = order.split(" ").slice(0, 3).map((action) => action === "file" ? file : action === "queue" ? queued : text);
      await expectOrder(page, sentOrder);
      expect(await placements(page)).toEqual(expected);
      await page.reload();
      await expectOrder(page, sentOrder);
    } finally {
      rmSync(join(chat.dir, "hold"), { force: true });
      await chat.stop();
    }
  });
}

test("a waiting message the person deletes is gone for the agent, and nothing else is", async ({ page }) => {
  const next = "Then list the open points.";
  const chat = await openChat(page, { queued, next });
  writeFileSync(join(chat.dir, "texts.json"), JSON.stringify(["Please review the plan.", queued, next]));
  const brought = (body: string) => readFileSync(join(chat.dir, "provider.log"), "utf8").split("\n").filter(line => line.includes(`brought: ${body}`)).length;
  const history = page.getByTestId("task-chat-history-content");
  try {
    await chat.send("Please review the plan.");
    await expect(page.getByText("Checking the plan now.").first()).toBeVisible({ timeout: 60_000 });
    for (const body of [queued, next]) {
      await chat.editor.fill(body);
      await expect(page.getByTestId("task-chat-composer-send")).toBeEnabled();
      await page.getByTestId("task-chat-composer-send-menu").click();
      await page.getByTestId("task-chat-send-mode-queue").click();
    }
    const remove = page.getByRole("button", { name: "Delete message" });
    await expect(remove).toHaveCount(2, { timeout: 20_000 });
    const { id } = await chat.conversation();
    const saved = async (): Promise<string[]> => (await json(await page.request.get(`/api/issues/${id}/comments`)))
      .map((comment: { id: string; body: string }) => `${comment.id} ${comment.body}`).sort();
    const waiting = async () => (await json(await page.request.get(`/api/issues/${id}/queued-comments`))).entries
      .map((entry: { comment: { body: string } }) => entry.comment.body);
    await expect.poll(waiting).toEqual([queued, next]);
    const before = await saved();

    await history.getByText(queued, { exact: true }).first().hover();
    await remove.first().click();
    await expect(history.getByText(queued, { exact: true })).toHaveCount(0, { timeout: 20_000 });
    await expect.poll(waiting, "the other one still waits").toEqual([next]);
    expect(await saved(), "one saved message is gone, and no other").toEqual(before.filter(line => !line.endsWith(queued)));

    // The agent gets what still waited, and in the whole chat never the deleted one.
    await history.getByText(next, { exact: true }).first().hover();
    await page.getByRole("button", { name: /Stop this reply and answer this message now|Send this message into the running reply/ }).click();
    await expect.poll(() => brought(next), { timeout: 60_000 }).toBeGreaterThan(0);
    await page.waitForTimeout(3_000);
    expect(brought("Please review the plan.")).toBeGreaterThan(0);
    expect(brought(queued), "requests that brought the deleted message to the agent").toBe(0);
    await page.reload();
    await expect(history.getByText(next, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
    await expect(history.getByText(queued, { exact: true })).toHaveCount(0);
    for (const line of before.filter(line => !line.endsWith(queued))) expect(await saved()).toContain(line);
  } finally {
    await chat.stop();
  }
});

test("the opt-in countdown stands on the message, and Cancel keeps the message back", async ({ page }) => {
  const setCountdown = async (on: boolean) => json(await page.request.patch("/api/instance/settings/experimental", { data: { enableQueuedMessageSteerCountdown: on } }));
  await setCountdown(true);
  const chat = await openChat(page, { queued, text });
  const history = page.getByTestId("task-chat-history-content");
  try {
    await chat.send("Please review the plan.");
    await expect(page.getByText("Checking the plan now.").first()).toBeVisible({ timeout: 60_000 });
    const { id } = await chat.conversation();
    const waiting = async () => (await json(await page.request.get(`/api/issues/${id}/queued-comments`))).entries
      .map((entry: { comment: { body: string } }) => entry.comment.body);
    await chat.send(queued);
    await expect(history.getByText(/^Sending in [1-5]s$/)).toBeVisible({ timeout: 20_000 });
    await history.getByRole("button", { name: "Cancel", exact: true }).click();
    await expect(history.getByText(/^Sending in \d+s$/)).toHaveCount(0);
    await page.waitForTimeout(7_000);
    expect(await waiting(), "kept back, not sent and not deleted").toEqual([queued]);
    await expect(history.getByText(queued, { exact: true })).toHaveCount(1);
    await expect(page.getByRole("button", { name: "Delete message" })).toHaveCount(1);

    // Another one that nobody keeps back goes into the reply when its time is up.
    await page.getByRole("button", { name: "Delete message" }).click();
    await expect.poll(waiting).toEqual([]);
    await chat.send(text);
    await expect(history.getByText(/^Sending in [1-5]s$/)).toBeVisible({ timeout: 20_000 });
    await chat.expectSteered();
    await expect(history.getByText(/^Sending in \d+s$/)).toHaveCount(0);
    expect(await placements(page)).toEqual({ queued: ["feed"], text: ["feed"] });
  } finally {
    await chat.stop();
    await setCountdown(false);
  }
});

for (const ending of ["answer now", "into this reply", "Stop", "Stop, and the first is deleted elsewhere", "Stop, and the first is edited elsewhere"]) {
  test(`messages waiting for the next reply keep their place: ${ending}`, async ({ page }, info) => {
    const next = "Then list the open points.";
    const chat = await openChat(page, { queued, next });
    const history = page.getByTestId("task-chat-history-content");
    const waiting = page.getByRole("button", { name: "Delete message" });
    const inOrder = async () => {
      const drawn = (await history.innerText()).split("\n");
      expect(drawn.indexOf(queued)).toBeGreaterThan(0);
      expect(drawn.indexOf(next)).toBeGreaterThan(drawn.indexOf(queued));
      expect(await placements(page)).toEqual({ queued: ["feed"], next: ["feed"] });
    };
    try {
      await chat.send("Please review the plan.");
      await expect(page.getByText("Checking the plan now.").first()).toBeVisible({ timeout: 60_000 });
      for (const body of [queued, next]) {
        if (ending === "answer now" && body === queued) await page.getByTestId("task-chat-composer-actions").locator('input[type="file"]').setInputFiles({
          name: "checklist.txt", mimeType: "text/plain", buffer: Buffer.from("Check the dates."),
        });
        await chat.editor.fill(body);
        await expect(page.getByTestId("task-chat-composer-send")).toBeEnabled();
        await page.getByTestId("task-chat-composer-send-menu").click();
        await page.getByTestId("task-chat-send-mode-queue").click();
      }
      await expect(waiting).toHaveCount(2, { timeout: 20_000 });
      await history.getByText(queued, { exact: true }).first().hover();
      await page.screenshot({ path: info.outputPath("waiting.png") });
      if (ending.startsWith("Stop")) {
        // A hosted run proves its end when its computer is gone, moments after it ended; this local fixture has none, so the
        // page is given that receipt then.
        await page.route(/\/api\/heartbeat-runs\/[^/]+$/, async (route) => {
          const response = await route.fetch();
          const run = await response.json();
          if (run.status === "cancelled" && Date.now() - Date.parse(run.finishedAt) > 3_000 && run.resultJson?.executionCancellation) {
            run.resultJson.executionCancellation.state = "acknowledged";
          }
          await route.fulfill({ response, json: run });
        });
        await page.getByRole("button", { name: "Stop", exact: true }).first().click();
        await expect(history.getByText(/^Stopped after/)).toBeVisible({ timeout: 30_000 });
        // Nothing goes out by itself after Stop, and the page does not say so: the next message offers Send now.
        const sendNow = page.getByRole("button", { name: "Send queued messages" });
        await expect(sendNow).toBeVisible({ timeout: 20_000 });
        await expect(page.getByText("Message on its way")).toHaveCount(0);
        await expect(page.getByTestId("task-chat-composer-send")).toBeVisible();
        await page.screenshot({ path: info.outputPath("stopped.png") });
        await inOrder();
        if (ending !== "Stop") {
          // Between the press and the read of the queue another window deletes or edits the message. The one behind it is
          // never sent, nor words that did not stand on this page when the person pressed.
          const edited = "Check the dates, not the names.";
          const listed = /\/api\/issues\/[^/]+\/queued-comments$/;
          await page.route(listed, async (route) => {
            await page.unroute(listed);
            const url = route.request().url();
            const queue = await json(await page.request.get(url));
            const [first] = queue.entries;
            expect(first.comment.body).toBe(queued);
            const change = { queueId: queue.queueId, revision: queue.revision };
            await json(ending.includes("deleted") ? await page.request.delete(`${url}/${first.comment.id}`, { data: change })
              : await page.request.patch(`${url}/${first.comment.id}`, { data: { ...change, body: edited } }));
            await route.continue();
          });
          await sendNow.click();
          await expect(history.getByText(queued, { exact: true })).toHaveCount(0, { timeout: 30_000 });
          await page.waitForTimeout(3_000);
          await expect(history.getByText("Checking the plan now.")).toHaveCount(1);
          await expect(history.getByText(next, { exact: true })).toBeVisible();
          if (ending.includes("deleted")) {
            await expect(waiting).toHaveCount(1);
            return;
          }
          // The new words stand there now, and the person can send them.
          await expect(waiting).toHaveCount(2);
          await expect(history.getByText(edited, { exact: true })).toBeVisible();
          await expect(page.getByRole("alert").filter({ hasText: "This message changed." })).toBeVisible();
          await page.screenshot({ path: info.outputPath("edited.png") });
          await sendNow.click();
          await expect(history.getByText("Checking the plan now.")).toHaveCount(2, { timeout: 60_000 });
          return;
        }
        await sendNow.click();
        await expect(history.getByText("Checking the plan now.")).toHaveCount(2, { timeout: 60_000 });
      } else if (ending === "answer now") {
        // A message with a file always waits for the next reply; it can end the running one.
        await page.getByRole("button", { name: "Stop this reply and answer this message now" }).click();
        await expect(history.getByText("Checking the plan now.")).toHaveCount(2, { timeout: 60_000 });
        await expect(waiting).toHaveCount(1);
      } else {
        await page.getByRole("button", { name: "Send this message into the running reply" }).click();
        await expect(waiting).toHaveCount(1, { timeout: 30_000 });
        await expect(history.getByText("Checking the plan now.")).toHaveCount(1);
      }
      await page.waitForTimeout(3_000);
      await page.screenshot({ path: info.outputPath("after.png") });
      await inOrder();
      await page.reload();
      await expectOrder(page, [queued, next]);
    } finally {
      await chat.stop();
    }
  });
}

/** Messages that wait after a Stop, in a chat whose page offers Send now. */
async function stopWithWaiting(page: Page, messages: string[]) {
  const chat = await openChat(page, Object.fromEntries(messages.map((message, index) => [`waiting ${index}`, message])));
  writeFileSync(join(chat.dir, "texts.json"), JSON.stringify(messages));
  await chat.send("Please review the plan.");
  await expect(page.getByText("Checking the plan now.").first()).toBeVisible({ timeout: 60_000 });
  for (const body of messages) {
    await chat.editor.fill(body);
    await expect(page.getByTestId("task-chat-composer-send")).toBeEnabled();
    await page.getByTestId("task-chat-composer-send-menu").click();
    await page.getByTestId("task-chat-send-mode-queue").click();
  }
  await expect(page.getByRole("button", { name: "Delete message" })).toHaveCount(messages.length, { timeout: 20_000 });
  // This local fixture has no hosted computer that could prove the stopped run's end, so the page is given that receipt.
  await page.route(/\/api\/heartbeat-runs\/[^/]+$/, async (route) => {
    const response = await route.fetch();
    const run = await response.json();
    if (run.status === "cancelled" && run.resultJson?.executionCancellation) run.resultJson.executionCancellation.state = "acknowledged";
    await route.fulfill({ response, json: run });
  });
  await page.getByRole("button", { name: "Stop", exact: true }).first().click();
  const sendNow = page.getByRole("button", { name: "Send queued messages" });
  await expect(sendNow).toBeVisible({ timeout: 30_000 });
  const queue = `/api/issues/${(await chat.conversation()).id}/queued-comments`;
  await expect.poll(async () => (await json(await page.request.get(queue))).targetRunId, { timeout: 30_000 }).toBeNull();
  /** How many turns the agent was asked for with this message in them. */
  const asked = (body: string) => readFileSync(join(chat.dir, "provider.log"), "utf8").split("\n").filter((line) => line.includes(`turn/start brought: ${body}`)).length;
  return { ...chat, queue, sendNow, asked };
}

/** Lets the server check every waiting message now, as it does by itself every 30 seconds: the end of an operator's drain
 * asks for it. Done when it has been at each of this chat's. */
async function serverChecksWaiting(page: Page, companyId: string, chatId: string) {
  const config = JSON.parse(readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(resolve("packages/db/package.json"))("postgres")(config.database.connectionString, {
    max: 1, connection: { default_transaction_read_only: "on" } });
  const checked = async (): Promise<number[]> => (await sql`select updated_at from agent_wakeup_requests
    where company_id = ${companyId} and payload->>'issueId' = ${chatId} and status = 'deferred_issue_execution' order by id`).map((row: { updated_at: Date }) => row.updated_at.getTime());
  try {
    const before = await checked();
    expect(before.length).toBeGreaterThan(1);
    await json(await page.request.post("/api/instance/task-drain", { data: {} }));
    await json(await page.request.delete("/api/instance/task-drain"));
    await expect.poll(async () => (await checked()).filter((at, index) => at > before[index]!).length, { timeout: 30_000 }).toBe(before.length);
  } finally {
    await sql.end();
  }
}

test("Send now after Stop goes out although the server checked the waiting messages meanwhile", async ({ page }, info) => {
  const next = "Then list the open points.";
  const chat = await stopWithWaiting(page, [queued, next]);
  try {
    const { id } = await chat.conversation();
    // The press has read the queue. Before its request reaches the server, the server checks the waiting messages.
    const revisions: string[] = [];
    await page.route("**/queued-comments/interrupt", async (route) => {
      revisions.push(route.request().postDataJSON().revision);
      await serverChecksWaiting(page, chat.companyId, id);
      revisions.push((await json(await page.request.get(chat.queue))).revision);
      await route.continue();
    });
    const answer = page.waitForResponse("**/queued-comments/interrupt", { timeout: 60_000 });
    await chat.sendNow.click();
    const response = await answer;
    await page.screenshot({ path: info.outputPath("pressed.png") });
    expect(response.status(), await response.text()).toBe(200);
    expect(revisions[1], "nothing a person sees has changed").toBe(revisions[0]);
    await expect.poll(() => chat.asked(queued), { message: "the agent has it", timeout: 60_000 }).toBe(1);
    await expect(page.getByRole("button", { name: "Delete message" }), "the other one still waits").toHaveCount(1);
    await expect(page.getByRole("alert").filter({ hasText: "This message changed." })).toHaveCount(0);
    expect(chat.asked(next)).toBe(0);
  } finally {
    await chat.stop();
  }
});

test("after another window's change an older Send now is refused, and two presses send once", async ({ page }) => {
  const [first, second, third] = [queued, "Then list the open points.", "And add the dates."];
  const chat = await stopWithWaiting(page, [first, second, third]);
  type Queue = { queueId: string; revision: string; entries: { comment: { id: string } }[] };
  const press = ({ queueId, revision }: Queue) => page.request.post(`${chat.queue}/interrupt`, { data: { queueId, revision, targetRunId: null } });
  const refused = async (queue: Queue, why: string) => {
    const response = await press(queue);
    expect(response.status(), why).toBe(409);
    expect(await response.text(), why).toContain("queued_comment_revision_conflict");
  };
  const change = async (method: "PUT" | "PATCH" | "DELETE", path: string, { queueId, revision }: Queue, data = {}): Promise<Queue> =>
    json(await page.request.fetch(`${chat.queue}/${path}`, { method, data: { queueId, revision, ...data } }));
  try {
    const read: Queue = await json(await page.request.get(chat.queue));
    const ids = read.entries.map(({ comment }) => comment.id);
    expect(ids).toHaveLength(3);
    // Moved and moved back, twice: the messages stand as before, but each move is a change of its own.
    const swapped = [ids[1], ids[0], ids[2]];
    const passed = [read];
    for (const orderedCommentIds of [swapped, ids, swapped, ids]) {
      passed.push(await change("PUT", "order", passed.at(-1)!, { orderedCommentIds }));
      for (const [index, queue] of passed.slice(0, -1).entries()) await refused(queue, `read before move ${index + 1}`);
    }
    const back = passed.at(-1)!;
    const edited = await change("PATCH", ids[1]!, back, { body: "Then list the closed points." });
    await refused(back, "edited");
    const left = await change("DELETE", ids[2]!, edited);
    await refused(edited, "deleted");
    expect(chat.asked(first), "nothing went out so far").toBe(0);

    const presses = await Promise.all([press(left), press(left)]);
    expect(presses.map((response) => response.status()).sort()).toEqual([200, 409]);
    await expect.poll(() => chat.asked(first), { timeout: 60_000 }).toBe(1);
    await refused(left, "already sent");
    await expect(page.getByRole("button", { name: "Delete message" }), "the other one still waits").toHaveCount(1);
    expect(chat.asked(first)).toBe(1);
  } finally {
    await chat.stop();
  }
});

// A person ends the reply on a task with Interrupt, so that their waiting file is read now. The reply reads "Stopped", the
// words of a Stop, and not "Run cancelled", the words for an end by the system.
for (const [device, viewport] of [["desktop", { width: 1280, height: 900 }], ["phone", { width: 390, height: 844 }]] as const) {
  test(`${device}: a reply on a task that the person interrupts reads Stopped`, async ({ page }) => {
    await page.setViewportSize(viewport);
    const dir = test.info().outputPath("provider");
    mkdirSync(dir, { recursive: true });
    writeFileSync(join(root, "current"), dir);
    const company = await json(await page.request.post("/api/companies", { data: { name: `Interrupt ${Date.now()}` } }));
    const agent = await json(await page.request.post(`/api/companies/${company.id}/agents`, { data: {
      name: "Sorter", role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    } }));
    const task = await json(await page.request.post(`/api/companies/${company.id}/issues`, {
      data: { title: "Song list", description: "Sort the songs.", status: "todo", assigneeAgentId: agent.id },
    }));
    const live = async (): Promise<{ id: string }[]> => json(await page.request.get(`/api/issues/${task.id}/live-runs`));
    try {
      await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
      await expect(page.getByText("Checking the plan now.").first()).toBeVisible({ timeout: 90_000 });
      const [first] = await live();
      await page.getByTestId("task-chat-composer-actions").locator('input[type="file"]').setInputFiles({
        name: "songs.txt", mimeType: "text/plain", buffer: Buffer.from("One song."),
      });
      await expect(page.getByTestId("task-chat-composer-send")).toBeEnabled({ timeout: 30_000 });
      await page.getByTestId("task-chat-composer-send").click();
      await expect(page.locator("[data-testid^='task-chat-queued-message-']")).toContainText("songs.txt", { timeout: 30_000 });
      // The request of the Interrupt button, which stands on the row only while the reply cannot take the message.
      const waiting = () => page.request.get(`/api/issues/${task.id}/queued-comments`).then(json);
      await expect.poll(async () => (await waiting()).queueId, { timeout: 30_000 }).toBeTruthy();
      const queue = await waiting();
      await json(await page.request.post(`/api/issues/${task.id}/queued-comments/interrupt`, {
        data: { queueId: queue.queueId, revision: queue.revision, targetRunId: first.id },
      }));
      const lines: string[] = [];
      for (const step of ["interrupted", "reloaded"]) {
        if (step === "reloaded") {
          await page.reload();
          await page.getByRole("button", { name: "More messages" }).click();
        }
        const ended = page.getByText(/^(Stopped|Run cancelled) after (\d+m )?\d+s$/).first();
        await expect(ended).toBeVisible({ timeout: 45_000 });
        await page.screenshot({ path: test.info().outputPath(`${device}-${step}.png`) });
        lines.push((await ended.innerText()).trim());
      }
      console.log("interrupt-on-task", JSON.stringify({ device, lines }));
      for (const line of lines) expect(line).toMatch(/^Stopped after /);
    } finally {
      for (const run of await live()) await page.request.post(`/api/heartbeat-runs/${run.id}/cancel`, { data: {} });
    }
  });
}

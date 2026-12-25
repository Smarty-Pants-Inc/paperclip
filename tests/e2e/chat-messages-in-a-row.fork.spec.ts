import { createServer, type Server } from "node:http";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json } from "./agent-chat.shared";

// Fork spec. A person sends ALPHA; while the agent works they send KIWI and then MANGO in a row. Every message joins the
// reply and stays in the feed: none is drawn in the tray ("Queued for next run"), none waits for a run of its own, each is
// answered by exactly one reply, and one run answers the chat. Both cases send the same burst. The provider writes either
// one final for both steers or a final for each. Real server, real Runner, real browser; only the model and Pi's driver are scripted
// (tests/e2e/fixtures/chat-messages-in-a-row-codex.mjs). That provider needs the id of a steered message: this spec serves
// it on a loopback address, for the one chat it drives (see the lookup below), so the provider reads no comment itself.
// Run: pnpm exec playwright test --config tests/e2e/playwright-chat-messages-in-a-row.config.ts
// Real Pi: CHAT_ROWS_REAL_PI=1 on the same command. The first case then runs against a real Pi and its model (CHAT_ROWS_PI_MODEL
// names the model, default paperclip/agent-default). It checks the same facts, but a real model's words are not scripted, so
// it counts agent replies that contain each word (exactly one each) and has no exact reply count.
test.setTimeout(180_000);

const WORDS = ["ALPHA", "KIWI", "MANGO"] as const;
const realPi = process.env.CHAT_ROWS_REAL_PI === "1";
const OPENING = realPi
  ? { "one-final": "Write the numbers 1 to 300, one per line. Then reply with the word ALPHA." }
  : { "one-final": "Please reply with the word ALPHA. CHAT-ROWS-ONE-FINAL", "two-finals": "Please reply with the word ALPHA. CHAT-ROWS-TWO-FINALS" };
const SECOND = "Also reply with the word KIWI.";
const THIRD = "And reply with the word MANGO.";
const REPLY = /Reply [0-9a-f]{6}(?:\/\d+)?: [A-Z +]+/;

let companyId = "";
let prefix = "";
const agents: Record<string, string> = {};
let originalSettings: Record<string, unknown> = {};
// The comment lookup the stand-in provider asks for: the id of the person's message that a steered text starts with, in the chat
// this spec is driving, or null. The provider gets nothing else, and nothing is written to a file.
let lookupServer: Server | null = null;
let lookupBoard: APIRequestContext | null = null;
let lookupChatId = "";

test.beforeAll(async ({ playwright }, info) => {
  const request = await playwright.request.newContext({ baseURL: info.project.use.baseURL! });
  originalSettings = await json(await request.get("/api/instance/settings/experimental"));
  await json(await request.fetch("/api/instance/settings/experimental", {
    method: "PATCH",
    data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true },
  }));
  const company = await json(await request.post("/api/companies", { data: { name: `Messages in a row ${Date.now()}` } }));
  companyId = company.id;
  prefix = company.issuePrefix;
  // One agent per case, so each case has a chat of its own.
  for (const mode of [...Object.keys(OPENING), "after-a-reply"]) {
    const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
      name: `Chat agent ${mode}`, role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: realPi ? { provider: "pi_rpc", model: process.env.CHAT_ROWS_PI_MODEL ?? "paperclip/agent-default" } : { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    } }));
    agents[mode] = agent.id;
  }
  await request.dispose();
  if (realPi) return;
  lookupBoard = await playwright.request.newContext({ baseURL: info.project.use.baseURL! });
  lookupServer = createServer((incoming, outgoing) => {
    const text = new URL(incoming.url ?? "/", "http://127.0.0.1").searchParams.get("text") ?? "";
    const find = async () => {
      if (!lookupChatId || !text || !lookupBoard) return null;
      const mine = (await comments(lookupBoard, lookupChatId)).filter((comment) => !comment.authorAgentId && text.startsWith(comment.body));
      return mine.sort((left, right) => right.body.length - left.body.length)[0]?.id ?? null;
    };
    void find().catch(() => null).then((id) => { outgoing.setHeader("content-type", "application/json"); outgoing.end(JSON.stringify({ id })); });
  });
  await new Promise<void>((done) => lookupServer!.listen(Number(process.env.PAPERCLIP_CHAT_ROWS_LOOKUP_PORT), "127.0.0.1", done));
});

test.afterAll(async ({ playwright }, info) => {
  await new Promise<void>((done) => (lookupServer ? lookupServer.close(() => done()) : done()));
  await lookupBoard?.dispose();
  const request = await playwright.request.newContext({ baseURL: info.project.use.baseURL! });
  await request.fetch("/api/instance/settings/experimental", {
    method: "PATCH",
    data: { enableAgentChat: originalSettings.enableAgentChat, enableClassicTaskInterface: originalSettings.enableClassicTaskInterface,
      enableNativeRunner: originalSettings.enableNativeRunner },
  });
  await request.dispose();
});

/** Records, on every change of the page, whether a message has ever been drawn in the tray. */
async function watchTray(page: Page) {
  await page.addInitScript((words) => {
    const seen: Record<string, boolean> = {};
    (window as unknown as { __inTray: Record<string, boolean> }).__inTray = seen;
    const look = () => {
      for (const tray of document.querySelectorAll('[data-testid="task-chat-queued-messages"]')) {
        for (const word of words) if (tray.textContent?.includes(word)) seen[word] = true;
      }
    };
    new MutationObserver(look).observe(document, { subtree: true, childList: true, characterData: true });
  }, WORDS.slice(1));
}
const everInTray = (page: Page) => page.evaluate(() => (window as unknown as { __inTray: Record<string, boolean> }).__inTray);

async function send(page: Page, text: string) {
  const editor = page.getByRole("textbox", { name: "editable markdown" }).last();
  await editor.click();
  await editor.fill(text);
  await page.keyboard.press("Enter");
}

interface Comment { id: string; body: string; authorAgentId: string | null; createdAt: string }
async function comments(request: APIRequestContext, issueId: string): Promise<Comment[]> {
  const list = await json(await request.get(`/api/issues/${issueId}/comments`));
  return (Array.isArray(list) ? list : list.items ?? list.comments ?? []) as Comment[];
}
const replies = (list: Comment[]) => list.filter((comment) => comment.authorAgentId && (realPi || REPLY.test(comment.body)));
const answered = (list: Comment[], word: string) => replies(list).filter((comment) => comment.body.includes(word)).length;

async function journey(page: Page, request: APIRequestContext, mode: keyof typeof OPENING) {
  await watchTray(page);
  await page.goto(`/${prefix}/chats/${agents[mode]}`);
  await send(page, OPENING[mode]!);
  const chatOf = async () => {
    const value = await request.get(`/api/companies/${companyId}/chats/${agents[mode]}`);
    return value.ok() ? await value.json() as { id?: string } : null;
  };
  await expect.poll(async () => (await chatOf())?.id ?? null, { timeout: 60_000 }).not.toBeNull();
  const chat = (await chatOf())! as { id: string };
  lookupChatId = chat.id;
  // The turn is working when the stand-in's first note is in the run's events (with a real Pi: when the run is live).
  let runId = "";
  const runEvents = async () => {
    const live = await json(await request.get(`/api/issues/${chat.id}/live-runs`)) as Array<{ id: string; status: string }>;
    runId = live.find((run) => run.status === "running")?.id ?? runId;
    return runId ? JSON.stringify(await json(await request.get(`/api/heartbeat-runs/${runId}/events`))) : "";
  };
  await expect.poll(async () => { const events = await runEvents(); return realPi ? events.length > 0 : events.includes("Working on it."); }, { timeout: 60_000 }).toBe(true);
  // Keep typing in the focused composer. Don't wait for a render, steering acknowledgement or final between sends.
  await send(page, SECOND);
  await page.keyboard.insertText(THIRD);
  await page.keyboard.press("Enter");
  await expect(page.getByText(SECOND).first()).toBeVisible();
  await expect(page.getByText(THIRD).first()).toBeVisible();
  // Every word is answered by a reply the agent saved.
  await expect.poll(async () => { const list = await comments(request, chat.id); return WORDS.every((word) => answered(list, word) > 0); }, { timeout: 120_000 }).toBe(true);
  // The chat is quiet: the run ended and nothing is running, queued or waiting. Each read is one more look after the run's end.
  let quietReads = 0;
  await expect.poll(async () => {
    const live = await json(await request.get(`/api/issues/${chat.id}/live-runs`)) as unknown[];
    const queue = await json(await request.get(`/api/issues/${chat.id}/queued-comments`)) as { entries?: unknown[] };
    quietReads = live.length === 0 && (queue.entries ?? []).length === 0 ? quietReads + 1 : 0;
    return quietReads;
  }, { timeout: 120_000 }).toBeGreaterThanOrEqual(3);
  const list = await comments(request, chat.id);
  const runs = await json(await request.get(`/api/companies/${companyId}/heartbeat-runs?agentId=${agents[mode]}&limit=50`));
  const chatRuns = (Array.isArray(runs) ? runs : runs.items ?? []).filter((run: { contextSnapshot?: { issueId?: string }; nativeIssueId?: string; issueId?: string }) =>
    (run.contextSnapshot?.issueId ?? run.issueId) === chat.id || run.nativeIssueId === chat.id);
  return { list, runs: chatRuns.length, tray: await everInTray(page) };
}

for (const mode of Object.keys(OPENING) as Array<keyof typeof OPENING>) {
  test(`messages sent in a row join the reply and none waits for a run of its own (${mode})`, async ({ page, request }) => {
    const seen = await journey(page, request, mode);
    // The observer only adds entries: a brief trip to the tray fails even if both messages end up in the feed.
    expect(seen.tray, "Neither KIWI nor MANGO should ever appear in the tray").toEqual({});
    // Every message is answered by exactly one reply: none twice, none left out. This holds with a real model too: each word
    // must be in exactly one agent reply, so an opening answered twice in the same run fails here, not only a second run.
    expect(Object.fromEntries(WORDS.map((word) => [word, answered(seen.list, word)]))).toEqual({ ALPHA: 1, KIWI: 1, MANGO: 1 });
    // Only one run starts for the chat.
    expect(seen.runs).toBe(1);
    // The scripted provider answers the same burst in one or two replies.
    if (!realPi) expect(replies(seen.list)).toHaveLength(mode === "one-final" ? 1 : 2);
  });
}

// A reply is written, but its run is not closed yet. The person sends two messages in a row in that moment: the first one
// starts the next run, the second is saved before that run exists. It joins the reply like any other message in a row.
test("two messages sent just as a reply ends are answered in one reply", async ({ page, request }) => {
  test.skip(realPi, "the moment between two replies needs the scripted provider");
  const agentId = agents["after-a-reply"]!;
  const second = "CHAT-ROWS-AFTER-A-REPLY Reply with the word KIWI, round 1.", third = "And with the word MANGO, round 1.";
  await watchTray(page);
  await page.goto(`/${prefix}/chats/${agentId}`);
  await send(page, "CHAT-ROWS-SLOW-TO-CLOSE Please reply with the word ALPHA.");
  await expect.poll(async () => {
    const value = await request.get(`/api/companies/${companyId}/chats/${agentId}`);
    return lookupChatId = value.ok() ? (await value.json() as { id?: string } | null)?.id ?? "" : "";
  }, { timeout: 60_000 }).not.toBe("");
  const chatId = lookupChatId;
  let firstRun = "";
  await expect.poll(async () => {
    const live = await json(await request.get(`/api/issues/${chatId}/live-runs`)) as Array<{ id: string }>;
    firstRun = live[0]?.id ?? firstRun;
    return firstRun ? REPLY.test(JSON.stringify(await json(await request.get(`/api/heartbeat-runs/${firstRun}/events`)))) : false;
  }, { timeout: 60_000 }).toBe(true);
  await send(page, second);
  await page.keyboard.insertText(third);
  await page.keyboard.press("Enter");
  let quietReads = 0;
  await expect.poll(async () => {
    const live = await json(await request.get(`/api/issues/${chatId}/live-runs`)) as unknown[];
    const queue = await json(await request.get(`/api/issues/${chatId}/queued-comments`)) as { entries?: unknown[] };
    return quietReads = live.length === 0 && (queue.entries ?? []).length === 0 ? quietReads + 1 : 0;
  }, { timeout: 120_000 }).toBeGreaterThanOrEqual(3);

  const list = await comments(request, chatId);
  const sent = (body: string) => list.find((comment) => !comment.authorAgentId && comment.body === body)!;
  const answer = await json(await request.get(`/api/companies/${companyId}/heartbeat-runs?agentId=${agentId}&limit=50`));
  const runs = (Array.isArray(answer) ? answer : answer.items ?? []) as Array<{ id: string; createdAt: string; contextSnapshot?: { wakeCommentId?: string } }>;
  const next = runs.find(({ contextSnapshot }) => contextSnapshot?.wakeCommentId === sent(second).id);
  const written = replies(list).map((comment) => comment.body.replace(/^Reply [^:]+: /, "")).sort();
  console.log("between two runs", JSON.stringify({ second: sent(second).createdAt, third: sent(third).createdAt, next: next?.createdAt, written, runs: runs.length }));
  // Only then is it the case this test is about.
  expect(Date.parse(sent(third).createdAt), "the second message is saved before the run it follows exists").toBeLessThan(Date.parse(next!.createdAt));
  // One reply for both, and the agent got the second message once: not in the opening's history and again as a joined message.
  expect(written).toEqual(["ALPHA", "KIWI + MANGO (second message received 1x)"]);
  expect(runs).toHaveLength(2);
  expect(await everInTray(page)).toEqual({});
});

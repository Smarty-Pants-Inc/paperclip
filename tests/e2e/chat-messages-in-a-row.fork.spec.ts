import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json } from "./agent-chat.shared";

// Fork spec. A person sends ALPHA; while the agent works they send KIWI and then MANGO in a row. Every message joins the
// reply and stays in the feed: none is drawn in the tray ("Queued for next run"), none waits for a run of its own, each is
// answered by exactly one reply, and one run answers the chat. A second case sends MANGO after the turn's first final, so
// the run writes two finals. Real server, real Runner, real browser; only the model and Pi's driver are scripted
// (tests/e2e/fixtures/chat-messages-in-a-row-codex.mjs).
// Run: pnpm exec playwright test --config tests/e2e/playwright-chat-messages-in-a-row.config.ts
test.setTimeout(180_000);

const WORDS = ["ALPHA", "KIWI", "MANGO"] as const;
const OPENING = { "one-final": "Please reply with the word ALPHA. CHAT-ROWS-ONE-FINAL", "two-finals": "Please reply with the word ALPHA. CHAT-ROWS-TWO-FINALS" };
const SECOND = "Also reply with the word KIWI.";
const THIRD = "And reply with the word MANGO.";
const REPLY = /Reply [0-9a-f]{6}(?:\/\d+)?: [A-Z +]+/;

let companyId = "";
let prefix = "";
const agents: Record<string, string> = {};
let originalSettings: Record<string, unknown> = {};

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
  for (const mode of Object.keys(OPENING)) {
    const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
      name: `Chat agent ${mode}`, role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    } }));
    agents[mode] = agent.id;
  }
  await request.dispose();
});

test.afterAll(async ({ playwright }, info) => {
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
  await page.addInitScript((texts) => {
    const seen: Record<string, boolean> = {};
    (window as unknown as { __inTray: Record<string, boolean> }).__inTray = seen;
    const look = () => {
      const tray = document.querySelector('[data-testid="task-chat-queued-messages"]');
      if (!tray) return;
      for (const [word, text] of Object.entries(texts)) if (tray.textContent?.includes(text)) seen[word] = true;
    };
    new MutationObserver(look).observe(document, { subtree: true, childList: true, characterData: true });
  }, { KIWI: SECOND, MANGO: THIRD });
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
const replies = (list: Comment[]) => list.filter((comment) => comment.authorAgentId && REPLY.test(comment.body));
const answered = (list: Comment[], word: string) => replies(list).filter((comment) => comment.body.includes(word)).length;

async function journey(page: Page, request: APIRequestContext, mode: keyof typeof OPENING) {
  await watchTray(page);
  await page.goto(`/${prefix}/chats/${agents[mode]}`);
  await send(page, OPENING[mode]);
  const chatOf = async () => {
    const value = await request.get(`/api/companies/${companyId}/chats/${agents[mode]}`);
    return value.ok() ? await value.json() as { id?: string } : null;
  };
  await expect.poll(async () => (await chatOf())?.id ?? null, { timeout: 60_000 }).not.toBeNull();
  const chat = (await chatOf())! as { id: string };
  // The turn is working when the stand-in's first note is in the run's events.
  let runId = "";
  const runEvents = async () => {
    const live = await json(await request.get(`/api/issues/${chat.id}/live-runs`)) as Array<{ id: string; status: string }>;
    runId = live.find((run) => run.status === "running")?.id ?? runId;
    return runId ? JSON.stringify(await json(await request.get(`/api/heartbeat-runs/${runId}/events`))) : "";
  };
  await expect.poll(async () => (await runEvents()).includes("Working on it."), { timeout: 60_000 }).toBe(true);
  await send(page, SECOND);
  if (mode === "one-final") {
    // KIWI is in the reply (the provider took it in) but not answered yet. MANGO follows at once, as a second message in a row.
    await expect(page.getByText(SECOND).first()).toBeVisible();
    await expect.poll(async () => {
      const run = await json(await request.get(`/api/heartbeat-runs/${runId}`)) as { resultJson?: { queuedSteeringAcknowledgements?: Record<string, { status?: string }> } };
      return Object.values(run.resultJson?.queuedSteeringAcknowledgements ?? {}).some((ack) => ack.status === "acknowledged");
    }, { timeout: 60_000 }).toBe(true);
    await send(page, THIRD);
  } else {
    // The turn's first final answers ALPHA and KIWI; MANGO is sent once the run has written it.
    await expect.poll(async () => /Reply [0-9a-f]{6}: ALPHA \+ KIWI/.test(await runEvents()), { timeout: 90_000 }).toBe(true);
    await send(page, THIRD);
  }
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

for (const mode of ["one-final", "two-finals"] as const) {
  test(`messages sent in a row join the reply and none waits for a run of its own (${mode})`, async ({ page, request }) => {
    const seen = await journey(page, request, mode);
    // MANGO is never drawn in the tray ("Queued for next run").
    expect(seen.tray.MANGO ?? false).toBe(false);
    // Every message is answered by exactly one reply: none twice, none left out.
    expect(Object.fromEntries(WORDS.map((word) => [word, answered(seen.list, word)]))).toEqual({ ALPHA: 1, KIWI: 1, MANGO: 1 });
    // Only one run starts for the chat.
    expect(seen.runs).toBe(1);
    // One run answers the chat in one reply, or in two when MANGO came after the first final.
    expect(replies(seen.list)).toHaveLength(mode === "one-final" ? 1 : 2);
  });
}

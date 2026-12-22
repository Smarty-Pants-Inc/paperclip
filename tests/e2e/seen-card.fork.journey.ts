import path from "node:path";
import { expect, test, type APIRequestContext, type APIResponse, type Page } from "@playwright/test";

// Ours. "Seen" cards: an acknowledgement question (one required option, no custom answer) is drawn as one button,
// and in a person's chat it hangs as one thin line at the foot of the message its run posted before it.
test.setTimeout(150_000);
// Each test sets the instance-wide chat flags and restores them: run the file's tests one after another, each on its own (a failure does not skip the next).
test.describe.configure({ mode: "default" });

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

const seenQuestions = (prompt: string) => ({
  version: 1,
  questionSet: {
    schema: "paperclip.question_set.v1",
    questions: [{ id: "seen", prompt, required: true, answerMode: "single_select", options: [{ id: "seen", label: "Seen" }] }],
  },
});

/** A company with one agent whose runs post a message and a Seen card, and the person's chat with it. */
async function setup(request: APIRequestContext) {
  const company = await json(await request.post("/api/companies", { data: { name: `Seen cards ${Date.now()}` } }));
  const original = await json(await request.get("/api/instance/settings/experimental"));
  await json(await request.patch("/api/instance/settings/experimental", { data: { enableAgentChat: true, enableClassicTaskInterface: false } }));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Reporter", adapterType: "process",
    adapterConfig: { command: process.execPath, args: [path.resolve("tests/e2e/fixtures/seen-card-agent.mjs")], graceSec: 1 },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  const chat = await json(await request.post(`/api/companies/${company.id}/chats/${agent.id}`, { data: {} }));
  const pending = async () => (await json(await request.get(`/api/issues/${chat.id}/interactions`)) as any[])
    .filter(card => card.status === "pending");
  /** Whether the Inbox's own feed holds this card's item. */
  const inboxHolds = async (cardId: string) => ((await json(await request.get(`/api/companies/${company.id}/attention?all=true`))).items as any[])
    .some(item => item.subject.id === cardId);
  return {
    company, agent, chat, pending, inboxHolds,
    route: `/${company.issuePrefix}/chats/${agent.id}`,
    restore: () => request.patch("/api/instance/settings/experimental", { data: {
      enableAgentChat: original.enableAgentChat, enableClassicTaskInterface: original.enableClassicTaskInterface,
    } }),
  };
}

const composerInput = (page: Page) => page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();

/** After Seen, focus sits on the message the card hung under, never in the composer. */
async function expectFocusOnMessage(page: Page) {
  const message = page.locator('[data-conversation-message="agent"]', { hasText: "The weekly report is ready" });
  await expect(message).toBeFocused();
  await expect(composerInput(page)).not.toBeFocused();
}

async function say(page: Page, text: string) {
  await composerInput(page).fill(text);
  await page.getByTestId("task-chat-composer-send").last().click();
}

test("a Seen card raised after the agent's chat message hangs at that message's foot, and one click clears it for good", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await say(page, "How did the week go?");
    const line = page.getByRole("group", { name: "Seen card: Weekly report" });
    await expect(line).toBeVisible({ timeout: 60_000 });
    const [card] = await f.pending();
    expect(card.sourceRunId, "the card carries its run").toBeTruthy();

    // At the foot of the message of its run, as one drawing: no composer takeover, no "Unanswered question" row.
    await expect(page.locator('[data-conversation-message="agent"]', { hasText: "The weekly report is ready" }).getByRole("group", { name: "Seen card: Weekly report" })).toBeVisible();
    await expect(page.getByTestId("task-chat-composer-takeover")).toHaveCount(0);
    await expect(page.getByTestId("task-chat-unanswered-question")).toHaveCount(0);
    await expect(line.getByRole("link")).toHaveAttribute("href", new RegExp(`/decisions\\?decisionId=${card.id}$`));
    await expect.poll(() => f.inboxHolds(card.id)).toBe(true);

    // The link opens that card's own Inbox item, which is the same record.
    await line.getByRole("link").click();
    await expect(page).toHaveURL(/\/decisions/);
    await expect(page.locator(`#coordinator-decision-${card.id}`).getByRole("button", { name: "Seen", exact: true })).toBeVisible();
    await page.goBack();

    await expect(line).toBeVisible();
    await line.getByRole("button", { name: "Seen: Weekly report" }).click();
    await expect(line).toHaveCount(0);
    // Focus goes to the message the card belonged to, not to the composer.
    await expectFocusOnMessage(page);
    await expect.poll(async () => (await f.pending()).length).toBe(0);
    await expect.poll(() => f.inboxHolds(card.id)).toBe(false);
    const [answered] = (await json(await request.get(`/api/issues/${f.chat.id}/interactions`))).filter((c: any) => c.id === card.id);
    expect(answered.status).toBe("answered");
    expect(answered.result.answers).toEqual([{ questionId: "seen", optionIds: ["seen"] }]);

    // No receipt, and it stays gone after a reload.
    await page.reload();
    await expect(page.getByText("The weekly report is ready")).toBeVisible();
    await expect(page.getByRole("group", { name: /^Seen card:/ })).toHaveCount(0);
    await expect(page.getByTestId("task-chat-composer-takeover")).toHaveCount(0);
  } finally { await f.restore(); }
});

test("the Inbox's Seen card is its prompt and one Seen button, with nothing to select first", async ({ page, request }) => {
  const f = await setup(request);
  try {
    // A person's or board's card, with no run: it is not tied to a message, so it is drawn as a card.
    const card = await json(await request.post(`/api/issues/${f.chat.id}/interactions`, { data: {
      kind: "ask_user_questions", title: "Handbook", continuationPolicy: "none", payload: seenQuestions("Mark the handbook as seen"),
    } }));
    await page.goto(`/${f.company.issuePrefix}/decisions`);
    await expect(page.getByText("Mark the handbook as seen")).toBeVisible({ timeout: 30_000 });
    await expect(page.getByRole("radio")).toHaveCount(0);
    await expect(page.getByText("Required")).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Submit answers" })).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Seen", exact: true })).toHaveCount(1);
    await page.getByRole("button", { name: "Seen", exact: true }).click();
    await expect(page.getByText("Mark the handbook as seen")).toHaveCount(0);
    await expect.poll(async () => (await json(await request.get(`/api/issues/${f.chat.id}/interactions`))).find((c: any) => c.id === card.id).status).toBe("answered");
  } finally { await f.restore(); }
});

test("a one-option question inside a form of two questions keeps its implicit Other", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const seen = seenQuestions("Mark the handbook as seen").questionSet.questions[0];
    await json(await request.post(`/api/issues/${f.chat.id}/interactions`, { data: {
      kind: "ask_user_questions", title: "Handbook and lunch", continuationPolicy: "none",
      payload: { version: 1, questionSet: { schema: "paperclip.question_set.v1", questions: [seen, {
        id: "lunch", prompt: "Lunch?", required: true, answerMode: "single_select", options: [{ id: "a", label: "Soup" }, { id: "b", label: "Salad" }],
      }] } },
    } }));
    await page.goto(`/${f.company.issuePrefix}/decisions`);
    await expect(page.getByText("Mark the handbook as seen")).toBeVisible({ timeout: 30_000 });
    await expect(page.getByRole("radio", { name: "Other" })).toBeVisible();
  } finally { await f.restore(); }
});

test("two Seen cards raised by one run hang under its message, each with its own button", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await say(page, "Two cards please");
    const first = page.getByRole("group", { name: "Seen card: Weekly report", exact: true });
    const second = page.getByRole("group", { name: "Seen card: Weekly report (2)" });
    await expect(first).toBeVisible({ timeout: 60_000 });
    await expect(second).toBeVisible();
    await expect(page.getByTestId("task-chat-composer-takeover")).toHaveCount(0);
    await first.getByRole("button", { name: "Seen: Weekly report" }).click();
    await expect(first).toHaveCount(0);
    // The next card is drawn as its own line, ready to be pressed (not busy).
    const next = second.getByRole("button", { name: "Seen: Weekly report (2)" });
    await expect(next).toBeEnabled();
    await expect(next).not.toHaveAttribute("aria-busy", "true");
    await next.click();
    await expect(second).toHaveCount(0);
    await expect.poll(async () => (await f.pending()).length).toBe(0);
  } finally { await f.restore(); }
});

test("a card in the legacy format is drawn as plain Paperclip draws it, in the chat and in the Inbox, with no thin line and no one button", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await say(page, "A legacy card please");
    // The run's card has a run id but no questionSet: the Inbox draws it with its older form, so the chat must not offer a line that opens a different card.
    await expect(page.getByText("The weekly report is ready")).toBeVisible({ timeout: 60_000 });
    await expect.poll(async () => (await f.pending()).length).toBe(1);
    const [card] = await f.pending();
    expect(card.sourceRunId, "the card carries its run").toBeTruthy();
    expect(card.payload.questionSet, "the card has no question set").toBeUndefined();
    // Drawn as a card (the composer takeover) first, so that "no line" is read after the chat has drawn the card.
    const takeover = page.getByTestId("task-chat-composer-takeover");
    await expect(takeover).toBeVisible();
    await expect(page.getByRole("group", { name: /^Seen card:/ })).toHaveCount(0);
    // The chat's own card is drawn as plain Paperclip draws it: the option and "Submit answers", not one button.
    await expect(takeover.getByRole("radio")).toHaveCount(1);
    await expect(takeover.getByRole("button", { name: "Submit answers" })).toBeVisible();
    await expect(takeover.getByRole("button", { name: "Seen", exact: true })).toHaveCount(0);
    await page.goto(`/${f.company.issuePrefix}/decisions`);
    await expect(page.getByText("Mark the weekly report as seen")).toBeVisible({ timeout: 30_000 });
    await expect(page.getByRole("radio")).toHaveCount(1);
    await expect(page.getByRole("button", { name: "Submit answers" })).toHaveCount(1);
  } finally { await f.restore(); }
});

test("a saved answer draft of a Seen card is gone once the card is answered from the thin line", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await say(page, "How did the week go?");
    const line = page.getByRole("group", { name: "Seen card: Weekly report" });
    await expect(line).toBeVisible({ timeout: 60_000 });
    const [card] = await f.pending();
    // On this build no action saves a draft for a one-button card. The build before this change saved one when a person selected the
    // option in the form and did not send it; a person who did that and later answers from the thin line is the case. This writes the
    // key and value that build wrote in a real run (local_trusted gives the person the id "local-board"). It is not an action of this build.
    const key = `paperclip:question:${JSON.stringify([f.company.id, "local-board", card.id])}`;
    await page.evaluate(([k, v]) => localStorage.setItem(k, v), [key, JSON.stringify({ page: 0, answers: { seen: { selectedOptionIds: ["seen"] } }, customActive: { seen: false } })]);
    await line.getByRole("button", { name: "Seen: Weekly report" }).click();
    await expect.poll(async () => (await json(await request.get(`/api/issues/${f.chat.id}/interactions`))).find((c: any) => c.id === card.id).status).toBe("answered");
    await expect(line).toHaveCount(0);
    // The browser keeps no saved answer for the settled card (waits on the record, not on a timer).
    await expect.poll(() => page.evaluate(k => localStorage.getItem(k), key)).toBeNull();
  } finally { await f.restore(); }
});

test("a file staged for a Seen card is gone once the card is answered from the thin line", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await say(page, "How did the week go?");
    const line = page.getByRole("group", { name: "Seen card: Weekly report" });
    await expect(line).toBeVisible({ timeout: 60_000 });
    const [card] = await f.pending();
    // On this build no action stages a file for a one-button card. The build before this change did when a person attached an image to "Other" in
    // the form and did not send it; a person who did that and later answers from the thin line is the case. This writes the entry that build wrote
    // in a real run: the file list, under the form's key for the card (local_trusted gives the person the id "local-board"). It is not an action of this build.
    const key = `paperclip:question-images:paperclip:question:${JSON.stringify([f.company.id, "local-board", card.id])}`;
    const store = (action: "put" | "get", k: string) => page.evaluate(([a, id]) => new Promise<unknown>((resolve, reject) => {
      const open = indexedDB.open("paperclip:issue-draft-files", 1);
      open.onupgradeneeded = () => open.result.createObjectStore("files");
      open.onerror = () => reject(open.error);
      open.onsuccess = () => {
        const files = open.result.transaction("files", "readwrite").objectStore("files");
        const done = a === "put"
          ? files.put([{ id: crypto.randomUUID(), file: new File([new Uint8Array([137, 80, 78, 71])], "screenshot.png", { type: "image/png" }), kind: "attachment" }], id)
          : files.get(id);
        done.onsuccess = () => { open.result.close(); resolve(a === "get" ? (done.result === undefined ? null : "staged") : true); };
        done.onerror = () => reject(done.error);
      };
    }), [action, k] as const);
    await store("put", key);
    expect(await store("get", key), "the file is staged before the answer").not.toBeNull();
    await line.getByRole("button", { name: "Seen: Weekly report" }).click();
    await expect.poll(async () => (await json(await request.get(`/api/issues/${f.chat.id}/interactions`))).find((c: any) => c.id === card.id).status).toBe("answered");
    await expect(line).toHaveCount(0);
    // The browser keeps no staged file for the answered card (waits on the record, not on a timer).
    await expect.poll(() => store("get", key)).toBeNull();
  } finally { await f.restore(); }
});

test.describe("on a phone, 390 by 844 with touch", () => {
  test.use({ viewport: { width: 390, height: 844 }, hasTouch: true });

  test("after Seen the card is gone and focus is on its message, so the keyboard stays down", async ({ page, request }) => {
    const f = await setup(request);
    try {
      await page.goto(f.route);
      await say(page, "How did the week go?");
      const line = page.getByRole("group", { name: "Seen card: Weekly report" });
      await expect(line).toBeVisible({ timeout: 60_000 });
      const [card] = await f.pending();
      await line.getByRole("button", { name: "Seen: Weekly report" }).tap();
      // Wait on the record's own status, not on a timer.
      await expect.poll(async () => (await json(await request.get(`/api/issues/${f.chat.id}/interactions`))).find((c: any) => c.id === card.id).status).toBe("answered");
      await expect(line).toHaveCount(0);
      await expectFocusOnMessage(page);
    } finally { await f.restore(); }
  });
});

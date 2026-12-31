import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type APIResponse, type Page } from "@playwright/test";

test.setTimeout(120_000);

type Card = Record<string, any>;

async function json<T = Record<string, any>>(response: APIResponse): Promise<T> {
  // The status only: a body can hold an agent's key, and the assertion message goes into the uploaded report.
  expect(response.ok(), `${new URL(response.url()).pathname}: ${response.status()}`).toBe(true);
  return response.json();
}

/** A company with an agent that has its own key, and a task that already shows one question with choices. */
async function taskWithAQuestion(api: APIRequestContext) {
  const company = await json(await api.post("/api/companies", { data: { name: `Ask ${randomUUID()}` } }));
  const agent = await json(await api.post(`/api/companies/${company.id}/agents`, { data: { name: "Asker", role: "engineer",
    adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", ""] },
    runtimeConfig: { heartbeat: { enabled: false } } } }));
  await expect.poll(async () => (await json(await api.get(`/api/agents/${agent.id}`))).status, { message: "the agent is ready" }).not.toBe("paused");
  const { token } = await json(await api.post(`/api/agents/${agent.id}/keys`, { data: { name: "ask" } }));
  const headers = { authorization: `Bearer ${token}` };
  const task = await json(await api.post(`/api/companies/${company.id}/issues`, { data: { title: "Plan the launch", status: "todo" } }));
  const ask = (data: Record<string, unknown>) => api.post(`/api/issues/${task.id}/ask`, { headers, data });
  const cards = async () => json<Card[]>(await api.get(`/api/issues/${task.id}/interactions`));
  const first = await json(await ask({ question: "Which day?", choices: ["Monday", "Tuesday"] }));
  return { ask, cards, company, first, headers, task, url: `/${company.issuePrefix}/issues/${task.identifier}` };
}

function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  return createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
}

// The read API can both repair old rows and omit invalid ones.
async function savedCards(issueId: string): Promise<Card[]> {
  const sql = database();
  try {
    return await sql`select id, payload from issue_thread_interactions where issue_id = ${issueId}`;
  } finally { await sql.end(); }
}

/** Rewrites one saved question the way an earlier server or a damaged row left it. */
async function rewriteQuestion(cardId: string, change: Record<string, unknown>) {
  const sql = database();
  try {
    const [row] = await sql`select payload from issue_thread_interactions where id = ${cardId}`;
    const { questionSet: _questionSet, ...payload } = row.payload;
    const saved = { ...payload, questions: [{ ...payload.questions[0], ...change }] };
    await sql`update issue_thread_interactions set payload = ${sql.json(saved)} where id = ${cardId}`;
  } finally { await sql.end(); }
}

async function answerInTheTask(page: Page, url: string, question: string, answer: string) {
  await page.goto(url);
  await expect(page.getByText(question).first()).toBeVisible({ timeout: 45_000 });
  const field = page.getByTestId("question-text-answer-composer").locator("[contenteditable='true']");
  await field.click();
  await page.keyboard.type(answer);
  await page.getByRole("button", { name: "Submit answers", exact: true }).click();
}

test("a question asked without choices is shown with a text field and can be answered", async ({ page, request }) => {
  const f = await taskWithAQuestion(request);
  const asked = await json(await f.ask({ question: "Anything else?" }));
  expect(asked.choices, "no choice is reported that the agent did not give").toBeUndefined();
  const saved = (await savedCards(f.task.id)).find((card) => card.id === asked.id);
  expect(saved?.payload).toMatchObject({
    questionSet: { questions: [{ id: "q1", prompt: "Anything else?", answerMode: "text", required: true }] },
    questions: [{ id: "q1", options: [{ freeText: true }] }],
  });
  expect((await f.cards()).map((card) => card.id)).toEqual([f.first.id, asked.id]);

  await answerInTheTask(page, f.url, "Anything else?", "Bring the banner");
  await expect.poll(async () => (await f.cards()).find((card) => card.id === asked.id)?.status).toBe("answered");
  const answered = (await f.cards()).find((card) => card.id === asked.id)!;
  expect(answered.result.answers).toEqual([{ questionId: "q1", optionIds: [], otherText: "Bring the banner" }]);
  expect((await f.cards()).find((card) => card.id === f.first.id)?.status).toBe("pending");
});

test("a question that an earlier server saved with an empty list of choices can be read and answered", async ({ page, request }) => {
  const f = await taskWithAQuestion(request);
  const old = await json(await f.ask({ question: "Who signs it?", choices: ["Nobody"] }));
  await rewriteQuestion(old.id, { options: [] });
  await page.setViewportSize({ width: 390, height: 844 });
  await answerInTheTask(page, f.url, "Who signs it?", "The owner");
  await expect.poll(async () => (await f.cards()).find((card) => card.id === old.id)?.status).toBe("answered");
});

test("the thread shows choices but not the written answer field", async ({ request }) => {
  const f = await taskWithAQuestion(request);
  const asked = await json(await f.ask({ question: "What else?", choices: [] }));
  const { interactions } = await json(await request.get(`/api/issues/${f.task.id}?view=thread`, { headers: f.headers }));
  expect(interactions.map((card: Card) => [card.id, card.choices])).toEqual([
    [f.first.id, ["Monday", "Tuesday"]], [asked.id, undefined],
  ]);
});

test("a real choice with a text field keeps its label on approval and rejection", async ({ request }) => {
  const f = await taskWithAQuestion(request);
  const url = `/api/issues/${f.task.id}`;
  for (const action of ["approve", "reject"]) {
    const card = await json(await request.post(`${url}/interactions`, { data: {
      kind: "ask_user_questions", title: "Pick a day", continuationPolicy: "none",
      payload: { version: 1, questions: [{ id: "day", prompt: "Which day?", selectionMode: "single",
        options: [{ id: "mon", label: "Monday" }, { id: "other", label: "Another day", freeText: true }] }] },
    } }));
    const result = await json(await request.post(`${url}/${action}`, { data: { interactionId: card.id, answer: "Friday" } }));
    expect(result).toMatchObject({ id: card.id, choices: ["Monday", "Another day"] });
  }
});

for (const fault of ["invalid payload", "unknown kind"]) {
  test(`a card with an ${fault} hides no other cards but still prevents a review decision`, async ({ page, request }) => {
    const f = await taskWithAQuestion(request);
    const damaged = await json(await f.ask({ question: "Damaged card", choices: ["Yes"] }));
    if (fault === "invalid payload") {
      await rewriteQuestion(damaged.id, { selectionMode: "unknown" });
    } else {
      const sql = database();
      try {
        await sql`update issue_thread_interactions set kind = 'future_kind' where id = ${damaged.id}`;
      } finally { await sql.end(); }
    }
    const url = `/api/issues/${f.task.id}`;
    expect((await f.cards()).map((card) => card.id)).toEqual([f.first.id]);
    const agentCards = await json<Card[]>(await request.get(`${url}/interactions`, { headers: f.headers }));
    expect(agentCards.map((card) => card.id)).toEqual([f.first.id]);
    const single = await json(await request.get(`${url}/chat-bootstrap`));
    expect(single.interactions.map((card: Card) => card.id)).toEqual([f.first.id]);
    // The chat reads several tasks in one request: the damaged card fails neither its own task nor the other one.
    const other = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Book the room", status: "todo" } }));
    const room = await json(await request.post(`/api/issues/${other.id}/ask`, { headers: f.headers, data: { question: "Where?", choices: ["Hall"] } }));
    const { items } = await json(await request.get(`/api/companies/${f.company.id}/issues/chat-bootstrap?ids=${f.task.id},${other.id}`));
    expect(items.map((item: Card) => [item.issue.id, item.interactions.map((card: Card) => card.id)]))
      .toEqual([[f.task.id, [f.first.id]], [other.id, [room.id]]]);
    await page.goto(f.url);
    await expect(page.getByText("Tuesday").first()).toBeVisible({ timeout: 45_000 });

    // Unlike a display read, moving into review must check all pending cards.
    const review = await request.fetch(url, { method: "PATCH", data: { status: "in_review", reviewInteractionId: f.first.id } });
    expect(review.status()).toBe(fault === "invalid payload" ? 400 : 422);
    expect((await review.json()).error).toBe(fault === "invalid payload" ? "Validation error" : "Unknown interaction kind: future_kind");
  });
}

test("the comment keeps a question or confirmation as it was written", async ({ request }) => {
  const f = await taskWithAQuestion(request);
  const text = "    npm run build\n    npm test\n\nWhich of these failed?\n";
  // The spaces around a text do not count toward its limit.
  const padded = `  ${"q".repeat(3999)}\n`;
  const asked = [await json(await f.ask({ question: text })), await json(await f.ask({ question: text, choices: ["Build", "Test"] })),
    await json(await f.ask({ question: padded })),
    await json(await request.post(`/api/issues/${f.task.id}/confirm`, { headers: f.headers, data: { prompt: text } }))];
  const comments = await json<Card[]>(await request.get(`/api/issues/${f.task.id}/comments`));
  expect(comments.map((comment) => comment.body).filter((body) => body === text)).toHaveLength(3);
  expect(comments.map((comment) => comment.body)).toContain(padded);
  expect((await f.cards()).map((card) => card.id)).toEqual([f.first.id, ...asked.map((card) => card.id)]);
});

test("only written questions must also fit 4,000 UTF-16 code units", async ({ request }) => {
  const f = await taskWithAQuestion(request);
  const question = "q".repeat(3990) + "✅👉🚀📌💡🔥🎯";
  for (const data of [{ question }, { question, choices: [] }]) {
    const response = await f.ask(data);
    expect(response.status()).toBe(400);
    expect(await response.json()).toMatchObject({ details: [{ path: ["question"] }] });
  }
  expect((await savedCards(f.task.id)).map((card) => card.id)).toEqual([f.first.id]);
  const choice = await json(await f.ask({ question, choices: ["Yes"] }));
  const written = await json(await f.ask({ question: "🚀".repeat(2000) }));
  expect((await f.cards()).map((card) => card.id)).toEqual([f.first.id, choice.id, written.id]);
});

test("a question or confirmation that could not be read back is refused, and nothing is saved", async ({ request }) => {
  const f = await taskWithAQuestion(request);
  const confirm = (prompt: string) => request.post(`/api/issues/${f.task.id}/confirm`, { headers: f.headers, data: { prompt } });
  const refusals = {
    question: [await f.ask({ question: "   " }), await f.ask({ question: "q".repeat(4001) })],
    choices: [
      await f.ask({ question: "Which?", choices: ["c".repeat(1001)] }),
      await f.ask({ question: "Which?", choices: [" "] }),
      await f.ask({ question: "Which?", choices: Array(130).fill("Day") }),
    ],
    prompt: [await confirm("   "), await confirm("p".repeat(1001))],
  };
  for (const [field, responses] of Object.entries(refusals)) for (const response of responses) {
    expect(response.status(), field).toBe(400);
    expect((await response.json()).details[0].path[0], "the refusal names the field").toBe(field);
  }
  expect((await savedCards(f.task.id)).map((card) => card.id)).toEqual([f.first.id]);
});

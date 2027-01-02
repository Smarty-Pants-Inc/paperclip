import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

test.setTimeout(150_000);

const april = "Check the April invoices.", may = "Check the May invoices.";
const notRead = "Not read before you stopped. Send it again if you still want it.";
const message = (page: Page, text: string) => page.getByTestId("task-chat-scroller").locator("[data-conversation-message]").filter({ hasText: text });

function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  return createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
}

/** The agent's next start stays in line while somebody else holds the agent's row, as when its files are being changed. */
async function holdStart(agentId: string) {
  const sql = database();
  const held = Promise.withResolvers<void>(), free = Promise.withResolvers<void>();
  const transaction = sql.begin(async (tx: any) => {
    await tx`select id from agents where id = ${agentId} for no key update`;
    held.resolve();
    await free.promise;
  }).finally(() => sql.end());
  await Promise.race([held.promise, transaction]);
  return async () => { free.resolve(); await transaction; };
}

/** The stopped message is there, with or without the line, for two seconds on end: the page has read everything by then. */
async function staysLike(page: Page, line: boolean) {
  await expect(message(page, april)).toBeVisible({ timeout: 30_000 });
  await page.waitForFunction(({ text, line }) => {
    const state = window as unknown as { otherwiseAt?: number }, now = performance.now();
    if (state.otherwiseAt === undefined || document.body.innerText.includes(text) !== line) state.otherwiseAt = now;
    return now - state.otherwiseAt > 2_000;
  }, { text: notRead, line }, { timeout: 30_000 });
  await expect(message(page, april).getByText(notRead)).toHaveCount(line ? 1 : 0);
  await expect(page.getByText(notRead)).toHaveCount(line ? 1 : 0);
}

/** Somebody writes to an agent and presses Stop before the agent has the message. Their browser can't save what the Stop gives
 * back (its storage is full), so no message box takes it: the message stays in the thread, and the line says that it wasn't read. */
async function stoppedMessage(page: Page, request: APIRequestContext) {
  await page.addInitScript(() => {
    const save = Storage.prototype.setItem;
    Storage.prototype.setItem = function (key, value) {
      if (key.includes(":stopped-comment:")) throw new DOMException("The quota has been exceeded.", "QuotaExceededError");
      save.call(this, key, value);
    };
  });
  const f = await setup(request);
  await expect.poll(async () => (await json(await request.get(`/api/agents/${f.agent.id}`))).lifecycleState, { timeout: 60_000 }).toBe("ready");
  // Every turn that starts from here on falls.
  await json(await request.patch(`/api/agents/${f.agent.id}`, { data: { adapterConfig: { command: process.execPath, args: ["-e", "process.exit(1)"] } } }));
  const release = await holdStart(f.agent.id);
  try {
    await page.goto(f.route);
    await send(page, april);
    await expect(message(page, april)).toBeVisible();
    await page.getByRole("button", { name: /^Stop/ }).first().click();
    await staysLike(page, true);
  } finally { await release(); }
  const chat = await json(await request.get(f.chatPath));
  const runs = async (): Promise<any[]> => json(await request.get(`/api/issues/${chat.id}/runs`));
  const [stopped] = await runs();
  const aprilId = stopped.resultJson.personStop.returned[0];
  expect(stopped).toMatchObject({ status: "cancelled", wakeCommentIds: [aprilId] });
  return { ...f, chat, runs, stopped, aprilId };
}

for (const [screen, viewport] of [["computer", { width: 1280, height: 900 }], ["phone", { width: 390, height: 844 }]] as const) test.describe(`on a ${screen}`, () => {
  test.use({ viewport });

  test("a stopped message keeps its line when somebody else had pressed Stop first", async ({ page, request }) => {
    const f = await stoppedMessage(page, request), sql = database();
    try {
      // This server knows one person only, so the colleague's earlier press is written down here. The receipt names the first who pressed.
      await sql`update heartbeat_runs set result_json = jsonb_set(result_json, '{personStop,userId}', '"colleague"') where id = ${f.stopped.runId}`;
      await page.reload();
      await staysLike(page, true);
    } finally { await sql.end(); await f.restore(); }
  });

  test("a stopped message keeps its line when the person retries another turn", async ({ page, request }) => {
    const f = await stoppedMessage(page, request);
    try {
      await send(page, may);
      await expect.poll(async () => (await f.runs())[0].status, { timeout: 60_000 }).toBe("failed");
      const [fallen] = await f.runs();
      expect(fallen.wakeCommentIds).not.toContain(f.aprilId);
      await page.getByTestId("task-execution-retry").first().click();
      await expect.poll(async () => (await f.runs())[0], { timeout: 60_000 }).toMatchObject({ status: "failed", retriedBy: { kind: "person" } });
      // What the Retry took along is the turn it was pressed on, and nothing of the stopped one.
      expect((await f.runs())[0].wakeCommentIds).toEqual(fallen.wakeCommentIds);
      await staysLike(page, true);
      await page.reload();
      await staysLike(page, true);
    } finally { await f.restore(); }
  });

  test("a stopped message loses its line when the person retries its own turn", async ({ page, request }) => {
    const f = await stoppedMessage(page, request);
    try {
      expect(await json(await request.post(`/api/issues/${f.chat.id}/retry`, { data: { idempotencyKey: randomUUID(), observedRunId: f.stopped.runId } })))
        .toMatchObject({ accepted: true });
      await staysLike(page, false);
      await page.reload();
      await staysLike(page, false);
    } finally { await f.restore(); }
  });

  test("a stopped message that an earlier turn had read isn't called unread", async ({ page, request }) => {
    const f = await stoppedMessage(page, request), sql = database();
    try {
      await sql`insert into heartbeat_runs (company_id, agent_id, scope_kind, issue_id, invocation_source, status, context_snapshot, started_at, finished_at, created_at)
        select company_id, agent_id, scope_kind, issue_id, invocation_source, 'succeeded', context_snapshot, created_at - interval '1 minute', created_at - interval '50 seconds',
          created_at - interval '1 minute' from heartbeat_runs where id = ${f.stopped.runId}`;
      await page.reload();
      await staysLike(page, false);
    } finally { await sql.end(); await f.restore(); }
  });
});

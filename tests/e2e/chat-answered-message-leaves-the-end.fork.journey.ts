import fs from "node:fs";
import { randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. A person writes two more messages while a reply runs. The server hands both to that reply, and it ends before the agent
// has read them. Each one then opens a reply of its own and is answered. From then on both stand where the person sent them. A
// message must not stay at the end of the chat, below everything that came after it, because the first reply never read it.
const FIRST = "Where do the beans go?", LATER = ["And the peas?", "And the leeks?"], ANSWERS = ["Peas go by the fence.", "Leeks go in the long bed."];
const MORNING = "Good morning, how is the gate?", MORNING_ANSWER = "The gate is painted.";
const PROGRESS = "Checking the planting map.";
const CHAT = [FIRST, ...LATER, ...ANSWERS, MORNING, MORNING_ANSWER];

/** The chat as the server saves it after that evening and the next morning, in the throwaway instance's own database. */
async function seedChat(companyId: string, agentId: string, chat: { id: string; conversationSessionGeneration: number; conversationUserId: string }) {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  const evening = Date.now() - 12 * 3_600_000, at = (seconds: number) => new Date(evening + seconds * 1_000);
  const ask = async (body: string, when: Date) => {
    const id = randomUUID();
    await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body, origin, client_request_id, created_at, updated_at)
      values (${id}, ${companyId}, ${chat.id}, 'user', ${chat.conversationUserId}, ${body}, 'comment', ${randomUUID()}, ${when}, ${when})`;
    await sql`insert into activity_log (company_id, actor_type, actor_id, action, entity_type, entity_id, details, created_at)
      values (${companyId}, 'user', ${chat.conversationUserId}, 'issue.comment_added', 'issue', ${chat.id}, ${sql.json({ commentId: id })}, ${when})`;
    return id;
  };
  /**
   * A finished reply that `opening` started, with what its agent reported: it read the opening; each message in `handed` reached it,
   * and no read of one ever came. Without an answer the reply ended before the agent wrote one.
   */
  const reply = async (opening: string, from: Date, to: Date, { answer, handed = [] }: { answer?: string; handed?: string[] }) => {
    const id = randomUUID(), turnId = randomUUID();
    await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, started_at, finished_at, updated_at, context_snapshot)
      values (${id}, ${companyId}, ${agentId}, ${chat.id}, ${chat.id}, 'native', 'succeeded', ${from}, ${from}, ${to}, ${to},
        ${sql.json({ issueId: chat.id, conversationSessionGeneration: chat.conversationSessionGeneration, wakeCommentId: opening, wakeCommentIds: [opening] })})`;
    const reported = [
      { when: new Date(+from + 500), itemId: `${turnId}:input:opening`, payload: { kind: "userMessage", text: "" } },
      ...handed.map((commentId, index) => ({ when: at(5.5 + index * 2), itemId: `${turnId}:steer:${commentId}`,
        payload: { kind: "steering_acknowledgement", text: "Steering acknowledged for the active turn.", status: "acknowledged" } })),
      answer
        ? { when: new Date(+from + 1_000), itemId: `${turnId}:answer`, payload: { kind: "agentMessage", text: answer, answers: [], channel: "final", providerPhase: "final_answer" } }
        : { when: at(8), itemId: `${turnId}:progress`, payload: { kind: "agentMessage", text: PROGRESS, channel: "progress", providerPhase: "commentary" } },
    ];
    for (const [index, { when, ...event }] of reported.entries()) {
      await sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, created_at, payload)
        values (${companyId}, ${agentId}, ${id}, ${index + 1}, 'item.completed', ${when}, ${sql.json({ prpEvent: {
          schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", runId: id, turnId, emittedAt: when.toISOString(), ...event } })})`;
    }
    if (answer) await sql`insert into issue_comments (company_id, issue_id, author_type, author_agent_id, created_by_run_id, body, created_at, updated_at)
      values (${companyId}, ${chat.id}, 'agent', ${agentId}, ${id}, ${answer}, ${to}, ${to})`;
    return id;
  };
  try {
    const opening = await ask(FIRST, at(0));
    const later = [await ask(LATER[0]!, at(4)), await ask(LATER[1]!, at(6))];
    const first = await reply(opening, at(1), at(9), { handed: later });
    for (const [index, commentId] of later.entries()) await sql`insert into activity_log (company_id, actor_type, actor_id, action, entity_type, entity_id, details, created_at)
      values (${companyId}, 'system', 'queue', 'issue.queued_comment_steered', 'issue', ${chat.id}, ${sql.json({ commentId, targetRunId: first })}, ${at(5 + index * 2)})`;
    const runs = [first];
    for (const [index, commentId] of later.entries()) runs.push(await reply(commentId, at(10 + index * 6), at(15 + index * 6), { answer: ANSWERS[index] }));
    runs.push(await reply(await ask(MORNING, at(36_000)), at(36_001), at(36_009), { answer: MORNING_ANSWER }));
    return runs;
  } finally { await sql.end(); }
}

const drawn = async (page: Page) => (await page.getByTestId("task-chat-history-content").innerText()).split("\n").filter(line => CHAT.includes(line));

for (const [size, viewport] of [["desktop", { width: 1280, height: 900 }], ["phone", { width: 393, height: 852 }]] as const) {
  test(`a message that a later reply answered stands where it was sent, not at the end of the chat (${size})`, async ({ page, request }, info) => {
    await page.setViewportSize(viewport);
    const f = await setup(request);
    try {
      const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
      const runs = await seedChat(f.company.id, f.agent.id, chat);
      for (const look of ["opened", "reloaded"]) {
        const replies = page.waitForResponse(response => {
          const url = new URL(response.url());
          return url.pathname === `/api/issues/${chat.id}/runs` && url.searchParams.has("requestCommentIds");
        });
        if (look === "opened") await page.goto(f.route);
        else await page.reload();
        await expect(page.getByText(MORNING_ANSWER, { exact: true })).toBeVisible({ timeout: 30_000 });
        const records = await (await replies).json();
        expect(records.map((run: { runId: string }) => run.runId)).toEqual(expect.arrayContaining(runs));
        // Only the first reply has no saved answer. Open its work: this line comes only from its events, after both steers.
        await page.getByRole("button", { name: /^Activity / }).click();
        await expect(page.getByText(PROGRESS, { exact: true })).toBeVisible();
        expect(await drawn(page), `the chat from the top, ${look}`).toEqual(CHAT);
        expect(await page.locator('[data-delivery-state="unheard"]').count()).toBe(0);
      }
      await page.screenshot({ path: info.outputPath("chat.png") });
    } finally {
      await f.restore();
    }
  });
}

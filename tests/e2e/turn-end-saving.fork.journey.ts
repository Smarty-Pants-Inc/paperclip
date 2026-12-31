import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test, type Page } from "@playwright/test";
import { createLocalAgentJwt } from "../../server/src/agent-auth-jwt";
import { json, setup } from "./agent-chat.shared";

// Ours. The agent has said its last word and its files are being saved, which can take minutes. The person reads "Saving"
// for that time, not "Working", and never longer: the save ends or fails, or its server is gone.
test.setTimeout(360_000); // a small box needs minutes for this

function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  return createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
}
type Sql = ReturnType<typeof database>;
type Reply = { runId: string; companyId: string; agentId: string; issueId: string };
const LAST_WORD = "The report is ready.";
const line = (page: Page) => page.locator(".task-chat-status-label");

async function event(sql: Sql, reply: Reply, eventType: string, payload: unknown) {
  await sql`with seq as (update heartbeat_runs set next_event_seq = next_event_seq + 1 where id = ${reply.runId} returning next_event_seq - 1 as seq)
    insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, stream, level, created_at, payload)
    select ${reply.companyId}, ${reply.agentId}, ${reply.runId}, seq, ${eventType}, 'system', 'info', now(), ${sql.json(payload)} from seq`;
}
const saveStarts = (sql: Sql, reply: Reply, controllerBootId: string) => event(sql, reply, "native.workspace_save", { state: "started", controllerBootId });
/** The end of a save and what the server makes of it, in one step, as an open page that reads in between would see only the first. */
const saveEnds = (sql: Sql, reply: Reply, outcome: string, then: (tx: Sql) => Promise<unknown>) => sql.begin(async (tx: Sql) => {
  await event(tx, reply, "native.workspace_save", { state: "ended", outcome });
  await then(tx);
});
/** Every wording of the line above the input box from now on, in order, each change once. */
async function watchLine(page: Page) {
  await page.evaluate(() => {
    const seen: string[] = [];
    const look = () => {
      const now = document.querySelector<HTMLElement>(".task-chat-status-label")?.innerText.trim() ?? "(none)";
      if (seen.at(-1) !== now) seen.push(now);
    };
    look();
    new MutationObserver(look).observe(document.body, { subtree: true, childList: true, characterData: true });
    (window as unknown as { lineWords: string[] }).lineWords = seen;
  });
  return () => page.evaluate(() => (window as unknown as { lineWords: string[] }).lineWords);
}

for (const view of [{ name: "desktop", width: 1280, height: 800 }, { name: "phone", width: 390, height: 844 }])
  for (const ending of ["saved", "failed", "server gone"] as const) test(`saving after the last word (${view.name}, ${ending})`, async ({ page, request }, info) => {
    await page.setViewportSize(view);
    const f = await setup(request), sql = database();
    const picture = async (name: string) => info.attach(`${view.name}-${ending}-${name}`, { body: await page.screenshot(), contentType: "image/png" });
    try {
      const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
      await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: "Good morning.", clientRequestId: randomUUID() } }));
      await expect.poll(async () => (await sql`select id from heartbeat_runs where company_id = ${f.company.id} and status = 'succeeded'`).length, { timeout: 90_000 }).toBe(1);
      const reply: Reply = { runId: randomUUID(), companyId: f.company.id, agentId: f.agent.id, issueId: chat.id };
      const question = randomUUID(), contract = randomUUID(), result = randomUUID();
      // The next question and its reply are made together, so that no other run takes it. The agent works.
      await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body)
        select ${question}, company_id, issue_id, author_type, author_user_id, 'Please write the report.' from issue_comments
        where issue_id = ${chat.id} and author_type = 'user' order by created_at limit 1`;
      await sql`update agents set adapter_type = 'paperclip_runner' where id = ${f.agent.id}`;
      await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, started_at, updated_at, context_snapshot)
        values (${reply.runId}, ${reply.companyId}, ${reply.agentId}, ${chat.id}, ${chat.id}, 'native', 'running', now(), now(), now(),
          ${sql.json({ issueId: chat.id, conversationSessionGeneration: chat.conversationSessionGeneration, wakeCommentId: question })})`;
      await sql`insert into native_run_finalizations (run_id, company_id, issue_id, phase, lease_owner, lease_expires_at)
        values (${reply.runId}, ${reply.companyId}, ${chat.id}, 'observed', 'journey', now() + interval '10 minutes')`;
      let source = 0;
      const agent = (eventType: string, payload: object, itemId?: string) => event(sql, reply, eventType, { prpEvent: { schema: "paperclip.prp.event.v1",
        schemaVersion: 1, eventType, runId: reply.runId, emittedAt: new Date().toISOString(), sourceEventId: `event-${++source}`, ...(itemId ? { itemId } : {}), payload } });
      await event(sql, reply, "lifecycle", {});
      await agent("turn.started", {});
      await page.goto(`/${f.company.issuePrefix}/chats/${f.agent.id}`);
      await expect(line(page), "the agent works").toHaveText("Working", { timeout: 90_000 });
      const words = await watchLine(page);

      // Its last word, then its result. The server begins to save: the run stays held, so that no other closes it meanwhile.
      await agent("item.completed", { kind: "agentMessage", channel: "final", text: LAST_WORD }, "answer-1");
      await agent("turn.completed", {});
      await sql`insert into completion_contracts (id, company_id, issue_id, revision, schema_version, policy_version, risk, completion_authority,
          incomplete_criteria_policy, contract_json, canonical_sha256, created_by_actor_type, created_by_actor_id)
        values (${contract}, ${reply.companyId}, ${chat.id}, 9001, 'paperclip.completion-contract.v1', 'test', 'standard', 'server_arbiter',
          'preserve_non_terminal', ${sql.json({ objective: "Report" })}, ${contract}, 'system', 'journey')`;
      await sql`update heartbeat_runs set completion_contract_id = ${contract} where id = ${reply.runId}`;
      await sql`insert into native_run_results (id, company_id, issue_id, run_id, completion_contract_id, server_fingerprint, schema_status, result_json, canonical_sha256)
        values (${result}, ${reply.companyId}, ${chat.id}, ${reply.runId}, ${contract}, ${result}, 'accepted', ${sql.json({})}, ${result})`;
      await sql`update native_run_finalizations set phase = 'workspace_finalizing', result_id = ${result}, updated_at = now()
        where run_id = ${reply.runId}`;
      const [server] = await sql`select substr(application_name, 11) as boot from pg_stat_activity where application_name like 'paperclip:%' and datname = current_database() limit 1`;
      await saveStarts(sql, reply, server.boot);
      // The agent's reply is stored as its comment. That is when an open page reads the run again.
      const token = createLocalAgentJwt(reply.agentId, reply.companyId, "paperclip_runner", reply.runId)!;
      await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: LAST_WORD },
        headers: { authorization: `Bearer ${token}`, "x-paperclip-run-id": reply.runId } }));
      await expect(line(page), "the open page says what happens").toHaveText("Saving", { timeout: 90_000 });
      await expect(page.locator("[data-testid=task-chat-status-line]")).toHaveCount(1);
      await picture("1-saving");
      if (ending !== "saved") {
        await page.reload();
        await expect(line(page), "a page opened meanwhile says it too").toHaveText("Saving", { timeout: 90_000 });
      }
      await expect(page.getByText(LAST_WORD, { exact: true }).first()).toBeVisible({ timeout: 90_000 });

      if (ending === "saved") {
        await saveEnds(sql, reply, "saved", async tx => {
          await tx`update native_run_finalizations set phase = 'committed', lease_owner = null, lease_expires_at = null, updated_at = now() where run_id = ${reply.runId}`;
          await tx`update heartbeat_runs set status = 'succeeded', finished_at = now() where id = ${reply.runId}`;
        });
        await expect(line(page), "the turn is finished").toHaveCount(0, { timeout: 90_000 });
        await expect(page.getByText(LAST_WORD, { exact: true })).toHaveCount(1);
        const shown = await words();
        console.log("turn-end-saving", view.name, JSON.stringify(shown));
        expect(shown.slice(shown.indexOf("Saving")), "one word for the whole save, then the finished turn").toEqual(["Saving", "(none)"]);
      } else if (ending === "failed") {
        // One try has failed and the next one waits: nothing is saved now.
        await saveEnds(sql, reply, "failed", tx => tx`update native_run_finalizations set phase = 'retryable_failure',
          failure_code = 'native_workspace_sync_out_failed', next_attempt_at = now() + interval '10 minutes', updated_at = now() where run_id = ${reply.runId}`);
        await expect(page.getByText("Saving", { exact: true })).toHaveCount(0, { timeout: 90_000 });
        await picture("2-between-two-tries");
        // The next one says it again, and is the last.
        await saveStarts(sql, reply, server.boot);
        await page.reload();
        await expect(line(page)).toHaveText("Saving", { timeout: 90_000 });
        await saveEnds(sql, reply, "failed", async tx => {
          await tx`update native_run_finalizations set phase = 'terminal_failure', failure_code = 'native_workspace_sync_out_retry_exhausted', next_attempt_at = null,
            updated_at = now() where run_id = ${reply.runId}`;
          await tx`update heartbeat_runs set status = 'failed', finished_at = now(), error_code = 'native_workspace_sync_out_retry_exhausted',
            error = 'The files of this turn could not be saved.' where id = ${reply.runId}`;
        });
        await expect(page.getByText("Saving", { exact: true })).toHaveCount(0, { timeout: 90_000 });
        // The task's own banner comes with the server's word on the run, which rows written by hand don't send.
        await page.reload();
        // Its words change once the server's recovery has looked at the run.
        await expect(page.getByText(/The last reply failed|This conversation paused after a problem/).first(), "the person reads that it failed").toBeVisible({ timeout: 90_000 });
      } else {
        // The person writes on meanwhile. The message waits for the save, and the line says so.
        await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: "And a summary, please.", clientRequestId: randomUUID() } }));
        await expect(page.getByText("And a summary, please.", { exact: true }).first()).toBeVisible({ timeout: 90_000 });
        await expect(line(page)).toHaveText("Saving");
        await picture("2-message-waits");
        // The server that saved died: no end is written, and nobody tells the page. The run it left is another boot's.
        await sql`update heartbeat_run_events set payload = payload || ${sql.json({ controllerBootId: randomUUID() })}
          where run_id = ${reply.runId} and event_type = 'native.workspace_save'`;
        await expect(page.getByText("Saving", { exact: true }), "the page finds out by itself").toHaveCount(0, { timeout: 90_000 });
      }
      await expect(page.getByText("Saving", { exact: true })).toHaveCount(0);
      await picture("3-after");
    } finally {
      // No process stands behind this reply: end it where it was made.
      await sql`update native_run_finalizations set phase = 'terminal_failure', next_attempt_at = null, lease_owner = null, lease_expires_at = null where company_id = ${f.company.id} and phase <> 'committed'`;
      await sql`update heartbeat_runs set status = 'cancelled', finished_at = now() where company_id = ${f.company.id} and status = 'running'`;
      await sql.end();
      await f.restore();
    }
  });

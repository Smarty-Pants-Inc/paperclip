import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test, type Page, type WebSocketRoute } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. The next reply can start only once the turn before it is saved. While another server still saves that turn, the reply
// asks again every few seconds. Nothing has failed, so the person reads one calm line for as long as that takes, and the
// ordinary working line from the moment the agent begins.
test.setTimeout(360_000); // a small box needs minutes for this

const CALM = /Waiting until your last turn is saved/;
const ALARM = /Retry scheduled|Reconnecting|Confirming execution/;

function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  return createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
}
type Sql = ReturnType<typeof database>;
type Reply = { runId: string; companyId: string; agentId: string; issueId: string };

const event = (sql: Sql, reply: Reply, seq: number, eventType: string, message: string | null, payload: unknown) => sql`
  with advanced as (update heartbeat_runs set next_event_seq = ${seq + 1} where id = ${reply.runId})
  insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, stream, level, message, created_at, payload)
  values (${reply.companyId}, ${reply.agentId}, ${reply.runId}, ${seq}, ${eventType}, 'system', 'info', ${message}, now(), ${sql.json(payload)})`;

/** The run's saved log. At each question the server writes one line about the reused workspace into it, which nobody sees. */
const logOf = (reply: Reply) => ({ ref: path.join(reply.companyId, reply.agentId, `${reply.runId}.ndjson`),
  file: path.join(path.dirname(process.env.PAPERCLIP_E2E_SERVER_CONFIG!), "data", "run-logs", reply.companyId, reply.agentId, `${reply.runId}.ndjson`) });
async function logsReuse(sql: Sql, reply: Reply) {
  const { file } = logOf(reply);
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.appendFileSync(file, `${JSON.stringify({ ts: new Date().toISOString(), stream: "stderr",
    chunk: '[paperclip] Execution workspace reuse freshness action "reuse" because workspace unchanged.\n' })}\n`);
  await sql`update heartbeat_runs set log_bytes = ${fs.statSync(file).size}, updated_at = now() where id = ${reply.runId}`;
}

/** The record as `deferNativeControllerRecovery` leaves it between two questions to the server that holds the conversation. */
const waits = (sql: Sql, reply: Reply) => sql`
  insert into native_run_finalizations (run_id, company_id, issue_id, phase, recovery_state, failure_code, failure_detail, next_attempt_at)
  values (${reply.runId}, ${reply.companyId}, ${reply.issueId}, 'retryable_failure', 'resuming_session', 'native_controller_recovery_waiting_for_owner',
    ${sql.json({ originalFailureCode: "native_controller_recovery_waiting_for_owner", recoveryMode: "same_session_resume",
      message: "Waiting for the retained native controller owner to release its lease.", providerSessionEstablished: false, providerEventsExist: false })},
    now() + interval '10 minutes')
  on conflict (run_id) do update set phase = excluded.phase, recovery_state = excluded.recovery_state, failure_code = excluded.failure_code,
    failure_detail = excluded.failure_detail, next_attempt_at = excluded.next_attempt_at, lease_owner = null, lease_expires_at = null`;

/** The record while the reply asks, and once the agent works. */
const holds = (sql: Sql, reply: Reply) => sql`
  update native_run_finalizations set phase = 'observed', recovery_state = null, failure_code = null, failure_detail = null, next_attempt_at = null,
    lease_owner = 'journey', lease_expires_at = now() + interval '10 minutes' where run_id = ${reply.runId}`;

/** Every wording the chat shows for the reply's state from now on, in order, each change once. */
async function watchWords(page: Page) {
  await page.evaluate(({ calm, alarm }) => {
    const seen: string[] = [], known = new RegExp(`(${calm})|(${alarm})|Starting|Preparing run|Working|Thinking`, "g");
    const look = () => {
      const now = ((document.querySelector("main") ?? document.body).innerText.match(known) ?? []).join(" + ") || "(none)";
      if (seen.at(-1) !== now) seen.push(now);
    };
    look();
    new MutationObserver(look).observe(document.body, { subtree: true, childList: true, characterData: true });
    (window as unknown as { saveWaitWords: string[] }).saveWaitWords = seen;
  }, { calm: CALM.source, alarm: ALARM.source });
  return () => page.evaluate(() => (window as unknown as { saveWaitWords: string[] }).saveWaitWords);
}

for (const view of [{ name: "desktop", width: 1280, height: 800 }, { name: "phone", width: 390, height: 844 }]) {
  for (const [alreadyOpen, scenario] of [
    [true, "already open: starting, three checks and Stop"],
    [false, "opened during the wait, then working"],
  ] as const) test(`one calm line (${view.name}, ${scenario})`, async ({ page, request }, info) => {
    await page.setViewportSize(view);
    const f = await setup(request);
    const sql = database();
    const picture = async (name: string) => info.attach(`${view.name}-${name}`, { body: await page.screenshot(), contentType: "image/png" });
    try {
      const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
      const reply: Reply = { runId: randomUUID(), companyId: f.company.id, agentId: f.agent.id, issueId: chat.id };
      // A first question, answered, as before any wait for a save.
      await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: "What is the first step?", clientRequestId: randomUUID() } }));
      await expect.poll(async () => (await sql`select id from heartbeat_runs where company_id = ${f.company.id} and status = 'succeeded'`).length, { timeout: 90_000 }).toBe(1);
      // The next question and the reply it starts are made together, so that no other run takes it.
      const question = { id: randomUUID() };
      await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body)
        select ${question.id}, company_id, issue_id, author_type, author_user_id, 'And the second step?' from issue_comments
        where issue_id = ${chat.id} and author_type = 'user' order by created_at limit 1`;

      // The reply has started and waits: another server still saves the turn before it.
      await sql`update agents set adapter_type = 'paperclip_runner' where id = ${f.agent.id}`;
      await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, started_at, updated_at, log_store, log_ref, log_bytes, context_snapshot)
        values (${reply.runId}, ${reply.companyId}, ${reply.agentId}, ${chat.id}, ${chat.id}, 'native', 'running', now(), now(), now(), 'local_file', ${logOf(reply).ref}, 0,
          ${sql.json({ issueId: chat.id, conversationSessionGeneration: chat.conversationSessionGeneration, wakeCommentId: question.id })})`;
      await event(sql, reply, 1, "lifecycle", "run started", {});
      await logsReuse(sql, reply);
      const writes = async (body: string, deferred: boolean) => {
        const looked = page.waitForResponse(async response =>
          new URL(response.url()).pathname === `/api/issues/${chat.id}/runs` && response.ok() &&
          (await response.json()).some((run: { runId: string; execution?: { retryAt: string | null } }) =>
            run.runId === reply.runId && Boolean(run.execution?.retryAt) === deferred), { timeout: 30_000 });
        await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body, clientRequestId: randomUUID() } }));
        await (await looked).finished();
        await expect(page.getByText(body, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
      };
      const announce = () => event(sql, reply, 2, "native.runner_connection", "The last turn of this conversation is not saved yet. This turn starts once it is.", { state: "saving_last_turn" });
      await waits(sql, reply);
      if (!alreadyOpen) await announce();
      await page.goto(`/${f.company.issuePrefix}/chats/${f.agent.id}`);
      await expect(page.getByTestId("task-chat-composer-input").first()).toBeVisible({ timeout: 45_000 });
      await expect(page.getByText("And the second step?", { exact: true }).first()).toBeVisible({ timeout: 45_000 });
      const words = await watchWords(page);
      if (alreadyOpen) {
        // Drive the two sides of the five-second boundary by the actual receipt, not by a browser clock.
        await expect.soft(page.locator(".task-chat-status-label")).toHaveText(/Starting|Getting ready|Preparing/, { timeout: 10_000 });
        expect.soft((await words()).join(", ")).not.toMatch(ALARM);
        await expect.soft(page.getByText(CALM)).toHaveCount(0);
        await announce();
        await writes("Please keep going.", true);
      }
      await expect.soft(page.getByText(CALM), "the wait has its own words").toBeVisible({ timeout: 20_000 });
      expect.soft(await page.getByText(ALARM).count(), "a wait is no failure").toBe(0);
      await picture("1-waits");

      // Watch both sides of three re-checks. A response from the preceding phase cannot stand in for this one.
      const checks = [[3, "Are you there?", "Take your time."], [5, "One more thing.", "That is all."], [7, "Still here.", "Thank you."]] as const;
      for (const [seq, asks, waitsOn] of checks) {
        await holds(sql, reply);
        await event(sql, reply, seq, "lifecycle", "run started", {});
        await logsReuse(sql, reply);
        await writes(asks, false);
        expect.soft(await page.getByText(CALM).isVisible(), "the same line during the check").toBe(true);
        await waits(sql, reply);
        await event(sql, reply, seq + 1, "lifecycle", "native continuation waiting for the retained controller lease", {});
        await writes(waitsOn, true);
        expect.soft(await page.getByText(CALM).isVisible(), "still the same line").toBe(true);
      }
      const shown = await words();
      console.log("save-wait-one-calm-line", view.name, JSON.stringify(shown));
      expect.soft(shown.join(", "), "never a retry before the wait either").not.toMatch(ALARM);
      const calm = shown.findIndex(line => CALM.test(line));
      expect.soft(calm === -1 ? shown : shown.slice(calm), "once it stands, one line and nothing else").toEqual(["Waiting until your last turn is saved"]);

      if (alreadyOpen) {
        await page.getByTestId("task-chat-composer-stop").last().click();
        await expect.poll(async () => (await json(await request.get(`/api/heartbeat-runs/${reply.runId}`))).status,
          { timeout: 30_000 }).toBe("cancelled");
        // With queued input, Stop returns the text to the editor and can leave a secondary Stop control.
        await expect(page.getByTestId("task-chat-composer-input").last()).toContainText("One more thing.", { timeout: 30_000 });
        await expect(page.getByText(CALM)).toHaveCount(0);
        return;
      }

      // The save is through and the agent begins.
      const said = `The second step is the save ${randomUUID()}`;
      const prp = (seq: number, eventType: string, payload: object, itemId?: string) => ({ schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType,
        runId: reply.runId, emittedAt: new Date().toISOString(), sourceEventId: `event-${seq}`, ...(itemId ? { itemId } : {}), payload });
      await holds(sql, reply);
      await event(sql, reply, 9, "native.runner_connection", "The last turn of this conversation is saved.", { state: "restored" });
      await event(sql, reply, 10, "turn.started", null, { prpEvent: prp(10, "turn.started", {}) });
      await writes("That's everything.", false);
      await expect.soft(page.locator(".task-chat-status-label"), "the open page shows the first work").toHaveText("Working", { timeout: 10_000 });
      await expect.soft(page.getByText(CALM)).toHaveCount(0);
      const throughWork = await words();
      console.log("through-first-event", view.name, JSON.stringify(throughWork));
      expect.soft(throughWork.slice(calm)).toEqual(["Waiting until your last turn is saved", "Working"]);
      await page.reload();
      await expect.soft(page.locator(".task-chat-status-label")).toHaveText("Working", { timeout: 30_000 });
      await expect.soft(page.getByText(ALARM)).toHaveCount(0);
      await expect.soft(page.getByText(CALM)).toHaveCount(0);
      await picture("working");
      await event(sql, reply, 11, "item.completed", null, { prpEvent: prp(11, "item.completed", { kind: "agentMessage", text: said }, "answer-1") });
      await page.reload();
      await expect(page.getByText(said, { exact: true }).first(), "the page shows the agent's words").toBeVisible({ timeout: 60_000 });
      await expect.soft(page.getByText(ALARM), "no wait beside the agent's words").toHaveCount(0);
      await expect.soft(page.getByText(CALM), "the wait is over").toHaveCount(0);
      await picture("2-works");
    } finally {
      // No process stands behind this reply: end it where it was made.
      await sql`update native_run_finalizations set phase = 'terminal_failure', next_attempt_at = null, lease_owner = null, lease_expires_at = null where company_id = ${f.company.id}`;
      await sql`update heartbeat_runs set status = 'cancelled', finished_at = now() where company_id = ${f.company.id} and status = 'running'`;
      await sql.end();
      await f.restore();
    }
  });
}

for (const view of [{ name: "desktop", width: 1280, height: 800 }, { name: "phone", width: 390, height: 844 }])
test(`one calm line (${view.name}, he writes nothing more)`, async ({ page, request }) => {
  // Nothing he does makes the page read the runs again. It met the reply while its server still prepared it, and from then on
  // hears that server's startup steps: each try names the wait, and its end takes the name back.
  await page.setViewportSize(view);
  const f = await setup(request);
  const sql = database(), sockets: WebSocketRoute[] = [];
  try {
    await page.routeWebSocket(/\/events\/ws/, socket => { socket.connectToServer(); sockets.push(socket); });
    const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
    await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: "What is the first step?", clientRequestId: randomUUID() } }));
    await expect.poll(async () => (await sql`select id from heartbeat_runs where company_id = ${f.company.id} and status = 'succeeded'`).length, { timeout: 90_000 }).toBe(1);
    const reply: Reply = { runId: randomUUID(), companyId: f.company.id, agentId: f.agent.id, issueId: chat.id }, question = randomUUID();
    await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body)
      select ${question}, company_id, issue_id, author_type, author_user_id, 'And the second step?' from issue_comments
      where issue_id = ${chat.id} and author_type = 'user' order by created_at limit 1`;
    await sql`update agents set adapter_type = 'paperclip_runner' where id = ${f.agent.id}`;
    await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, status, created_at, started_at, updated_at, context_snapshot)
      values (${reply.runId}, ${reply.companyId}, ${reply.agentId}, ${chat.id}, 'running', now(), now(), now(),
        ${sql.json({ issueId: chat.id, conversationSessionGeneration: chat.conversationSessionGeneration, wakeCommentId: question })})`;
    await event(sql, reply, 1, "lifecycle", "run started", {});
    await page.goto(`/${f.company.issuePrefix}/chats/${f.agent.id}`);
    await expect(page.getByText("And the second step?", { exact: true }).first()).toBeVisible({ timeout: 45_000 });
    await expect(page.locator(".task-chat-status-label")).toBeVisible({ timeout: 30_000 });
    await page.waitForLoadState("networkidle");
    const words = await watchWords(page);

    await sql`update heartbeat_runs set runtime_mode = 'native', native_issue_id = ${chat.id} where id = ${reply.runId}`;
    await waits(sql, reply);
    await event(sql, reply, 2, "native.runner_connection", "The last turn of this conversation is not saved yet. This turn starts once it is.", { state: "saving_last_turn" });
    const says = (stage: string | null) => {
      const at = new Date().toISOString();
      for (const socket of sockets) socket.send(JSON.stringify({ id: Date.now(), companyId: reply.companyId, type: "heartbeat.run.startup_stage", createdAt: at,
        payload: { runId: reply.runId, agentId: reply.agentId, issueId: chat.id, stage, sessionResumed: false, updatedAt: at } }));
    };
    for (let ask = 0; ask < 4; ask++) {
      says("saving_last_turn");
      await page.waitForTimeout(2_000);
      says(null);
      await page.waitForTimeout(3_000);
    }
    const shown = await words(), calm = shown.findIndex(line => CALM.test(line));
    console.log("save-wait-one-calm-line, quiet", view.name, JSON.stringify(shown));
    expect.soft(shown.join(", ")).not.toMatch(ALARM);
    expect(calm === -1 ? shown : shown.slice(calm), "once it stands, one line and nothing else").toEqual(["Waiting until your last turn is saved"]);
  } finally {
    await sql`update native_run_finalizations set phase = 'terminal_failure', next_attempt_at = null, lease_owner = null, lease_expires_at = null where company_id = ${f.company.id}`;
    await sql`update heartbeat_runs set status = 'cancelled', finished_at = now() where company_id = ${f.company.id} and status = 'running'`;
    await sql.end();
    await f.restore();
  }
});

for (const [state, label] of [
  ["native_session_interrupted", "a turn that failed and is tried again still says so"],
  ["save_not_finished", "a save that times out ends in a visible failure"],
  ["agent_directory_busy", "Waiting for agent files"],
  ["workspace_busy", "Waiting for workspace"],
  ["provider_limit_wait", "Waiting for provider usage"],
  ["previous_run_settling", "Waiting for the previous run to stop"],
] as const) test(label, async ({ page, request }) => {
  const f = await setup(request);
  const sql = database();
  try {
    const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
    await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: "What is the first step?", clientRequestId: randomUUID() } }));
    await expect.poll(async () => (await sql`select id from heartbeat_runs where company_id = ${f.company.id} and status = 'succeeded'`).length, { timeout: 60_000 }).toBe(1);
    const reply: Reply = { runId: randomUUID(), companyId: f.company.id, agentId: f.agent.id, issueId: chat.id }, question = randomUUID();
    await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body)
      select ${question}, company_id, issue_id, author_type, author_user_id, 'And the second step?' from issue_comments
      where issue_id = ${chat.id} and author_type = 'user' order by created_at limit 1`;
    await sql`update agents set adapter_type = 'paperclip_runner' where id = ${f.agent.id}`;
    await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, started_at, updated_at, context_snapshot)
      values (${reply.runId}, ${reply.companyId}, ${reply.agentId}, ${chat.id}, ${chat.id}, 'native', 'running', now(), now(), now(),
        ${sql.json({ issueId: chat.id, conversationSessionGeneration: chat.conversationSessionGeneration, wakeCommentId: question })})`;
    await event(sql, reply, 1, "lifecycle", "run started", {});
    const open = () => page.goto(`/${f.company.issuePrefix}/chats/${f.agent.id}`);
    if (state === "save_not_finished") {
      await waits(sql, reply);
      await event(sql, reply, 2, "native.runner_connection", null, { state: "saving_last_turn" });
      await open();
      await expect(page.getByTestId("task-chat-composer-stop").last()).toBeVisible({ timeout: 45_000 });
      await event(sql, reply, 3, "native.runner_connection", "The last turn of this conversation could not be saved in time.", { state });
      await sql`update native_run_finalizations set phase = 'terminal_failure', recovery_state = null,
        failure_code = 'native_warm_owner_handover_timeout', next_attempt_at = null where run_id = ${reply.runId}`;
      await sql`update heartbeat_runs set status = 'failed', finished_at = now(), error_code = 'native_warm_owner_handover_timeout',
        error = 'The last turn of this conversation could not be saved in time.' where id = ${reply.runId}`;
      await page.reload();
      await expect(page.getByText(/could not be saved in time|Couldn't finish|Failed/i).first()).toBeVisible({ timeout: 45_000 });
      await expect(page.getByText(ALARM)).toHaveCount(0);
    } else if (state === "native_session_interrupted") {
      await sql`insert into native_run_finalizations (run_id, company_id, issue_id, phase, recovery_state, failure_code, failure_detail, next_attempt_at)
        values (${reply.runId}, ${reply.companyId}, ${reply.issueId}, 'retryable_failure', 'resuming_session', 'native_session_interrupted',
          ${sql.json({ originalFailureCode: "native_session_interrupted", message: "The connection broke off." })}, now() + interval '10 minutes')`;
      await open();
      await expect(page.getByText("The agent will continue.").first()).toBeVisible({ timeout: 60_000 });
    } else {
      if (state === "previous_run_settling") {
        const previous = { id: randomUUID() };
        await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, started_at, finished_at)
          values (${previous.id}, ${reply.companyId}, ${reply.agentId}, ${chat.id}, ${chat.id}, 'native', 'succeeded',
            now() - interval '2 minutes', now() - interval '2 minutes', now() - interval '1 minute')`;
        await sql`insert into native_run_finalizations (run_id, company_id, issue_id, phase, lease_owner, lease_expires_at)
          values (${previous.id}, ${reply.companyId}, ${chat.id}, 'observed', 'journey', now() + interval '10 minutes')`;
        await sql`update heartbeat_runs set status = 'queued', started_at = null, retry_of_run_id = ${previous.id} where id = ${reply.runId}`;
      } else {
        await sql`update heartbeat_runs set status = 'scheduled_retry', started_at = null, scheduled_retry_reason = ${state},
          scheduled_retry_at = now() + interval '10 minutes' where id = ${reply.runId}`;
      }
      await open();
      await expect(page.getByText(label).first()).toBeVisible({ timeout: 45_000 });
      await expect(page.getByText(ALARM)).toHaveCount(0);
    }
    await expect(page.getByText(CALM)).toHaveCount(0);
  } finally {
    await sql`update native_run_finalizations set phase = 'terminal_failure', next_attempt_at = null, lease_owner = null, lease_expires_at = null where company_id = ${f.company.id}`;
    await sql`update heartbeat_runs set status = 'cancelled', finished_at = now() where company_id = ${f.company.id} and status in ('running', 'scheduled_retry', 'queued')`;
    await sql.end();
    await f.restore();
  }
});

import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIResponse, type Page } from "@playwright/test";
import { createLocalAgentJwt } from "../../server/src/agent-auth-jwt";

// The real path of a person's main agent pressing Retry for that person, on a throwaway local instance: the person is
// the local board; the agents are real process agents; each stopped run and each pressing run is started by the
// server itself (an assignment). Every step's answer is recorded, so the same spec, run on an earlier build, shows
// that build's answers next to this one's (soft assertions: every step runs).
test.setTimeout(600_000);

const PERSON = "local-board";
const WAITING = "setTimeout(() => {}, 600000)"; // test-budget:allow-sleep: an agent's own process that stays alive; the spec cancels its run

type Answer = { status: number; answer: Record<string, unknown> };
type Step = { step: string; status?: number; code?: string | null; error?: string | null; detail?: unknown };

function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  return createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
}

async function read(response: APIResponse): Promise<Answer> {
  const text = await response.text();
  let answer: Record<string, unknown> = {};
  try { answer = text ? JSON.parse(text) as Record<string, unknown> : {}; } catch { answer = { text }; }
  return { status: response.status(), answer };
}

const codeOf = (answer: Record<string, unknown>) => {
  const code = (answer.details as Record<string, unknown> | undefined)?.code ?? answer.code ?? null;
  return typeof code === "string" ? code : null;
};

test("a person's main agent presses Retry for that person, through the server and the run view", async ({ page, request }) => {
  const sql = database();
  const steps: Step[] = [];
  const record = (step: string, result: Answer | number, detail?: unknown) => {
    if (typeof result === "number") steps.push({ step, status: result, detail });
    else steps.push({ step, status: result.status, code: codeOf(result.answer),
      error: typeof result.answer.error === "string" ? result.answer.error : null, detail });
  };
  const running: Array<string> = [];
  const restore: Array<() => Promise<unknown>> = [];
  try {
    // The task page with its Activity tab, where the run view shows who pressed each Retry.
    const experimental = (await read(await request.get("/api/instance/settings/experimental"))).answer;
    await request.patch("/api/instance/settings/experimental", { data: { enableClassicTaskInterface: true } });
    restore.push(() => request.patch("/api/instance/settings/experimental",
      { data: { enableClassicTaskInterface: experimental.enableClassicTaskInterface === true } }));
    const company = (await read(await request.post("/api/companies", { data: { name: `Retry ${Date.now()}` } }))).answer;
    const cid = company.id as string;
    // The person's own workspace choice for this company: the classic task page, with its tabs.
    await request.put(`/api/companies/${cid}/workspace-preferences/me`, { data: { coordinatorWorkspaceEnabled: false } });
    const agent = async (name: string, script: string) => (await read(await request.post(`/api/companies/${cid}/agents`, {
      data: { name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", script], graceSec: 1 },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } } }))).answer as { id: string; name: string };
    const SP = await agent("Pat's agent", WAITING), SP2 = await agent("Pat's new agent", WAITING);
    const B = await agent("Builder", "process.exit(1)");
    const setMain = async (agentId: string) =>
      (await read(await request.put(`/api/companies/${cid}/primary-agent/me`, { data: { primaryAgentId: agentId } }))).status;

    /** A task assigned to the builder; the server runs it and the run fails: the stopped run Retry acts on. */
    const stoppedTask = async (title: string) => {
      const issue = (await read(await request.post(`/api/companies/${cid}/issues`,
        { data: { title, status: "todo", assigneeAgentId: B.id } }))).answer as { id: string; identifier: string };
      let latest: Record<string, unknown> | undefined;
      await expect.poll(async () => {
        [latest] = await sql`select id, status, responsible_user_id from heartbeat_runs
          where company_id = ${cid} and issue_id = ${issue.id} order by created_at desc limit 1`;
        return String(latest?.status ?? "none");
      }, { timeout: 120_000 }).toMatch(/^(failed|timed_out|cancelled|scheduled_retry)$/);
      return { issueId: issue.id, identifier: issue.identifier, runId: String(latest!.id), run: latest };
    };
    /** The agent's own run for the person: the server runs the task the person assigned it. */
    const pressingRun = async (agentId: string) => {
      const issue = (await read(await request.post(`/api/companies/${cid}/issues`,
        { data: { title: `Watch the build (${agentId.slice(0, 8)})`, status: "todo", assigneeAgentId: agentId } }))).answer as { id: string };
      let run: Record<string, unknown> | undefined;
      await expect.poll(async () => {
        [run] = await sql`select id, agent_id, status, responsible_user_id, context_snapshot->>'executionIdentityCause' as cause
          from heartbeat_runs where company_id = ${cid} and issue_id = ${issue.id} and agent_id = ${agentId} and status = 'running' limit 1`;
        return String(run?.status ?? "none");
      }, { timeout: 120_000 }).toBe("running");
      running.push(String(run!.id));
      return run!;
    };
    const asAgent = (agentId: string, runId: string) =>
      ({ Authorization: `Bearer ${createLocalAgentJwt(agentId, cid, "process", runId, PERSON)}` });
    const press = async (headers: Record<string, string>, task: { issueId: string; runId: string }, key = randomUUID(),
      observedRunId = task.runId) =>
      read(await request.post(`/api/issues/${task.issueId}/retry`, { headers, data: { idempotencyKey: key, observedRunId } }));
    const switchTo = async (enabled: boolean) => {
      const path = `/api/companies/${cid}/primary-agent/me/answers`;
      let answer = await read(await request.put(path, { data: enabled ? { enabled, confirmMeaning: "acts_with_my_authority" } : { enabled } }));
      // A build with only the older page takes the person's own turn-on without the meaning.
      if (answer.status === 400 && enabled) answer = await read(await request.put(path, { data: { enabled } }));
      return answer.status;
    };
    const grant = async (agentId: string, enabled: boolean) => (await read(await request.patch(`/api/agents/${agentId}/permission-grants`,
      { data: { permissionKey: "tasks:retry", enabled } }))).status;
    const rows = async (issueId: string) => ({
      counts: await sql`select actor_id, details from activity_log where entity_id = ${issueId} and action = 'issue.retry_requested_by_agent'`,
      outcomes: await sql`select details->>'outcome' as outcome from activity_log where entity_id = ${issueId} and action = 'issue.retry_press_outcome' order by created_at`,
      receipts: await sql`select id, status, payload->'taskRetry'->'pressedBy' as presser from agent_wakeup_requests
        where company_id = ${cid} and reason = 'task_retry' and idempotency_key like 'task-retry:%' and payload->>'issueId' = ${issueId}`,
    });
    const startedRun = async (...receiptIds: string[]) => {
      let run: Record<string, unknown> | undefined;
      await expect.poll(async () => {
        [run] = await sql`select id, started_at, responsible_user_id, wakeup_request_id, context_snapshot->>'taskRetryRequestId' as receipt
          from heartbeat_runs where company_id = ${cid} and started_at is not null
            and context_snapshot->>'taskRetryRequestId' = any(${receiptIds}::text[]) limit 1`;
        return Boolean(run);
      }, { timeout: 120_000 }).toBe(true);
      return run!;
    };
    const runView = async (issueId: string) => (await read(await request.get(`/api/issues/${issueId}/runs`))).answer as unknown as
      Array<{ runId: string; retriedBy?: { kind: string; summary: string } | null; pendingRetry?: { summary: string } | null }>;
    const film = async (target: Page, task: { identifier: string }, text: string, name: string) => {
      await target.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
      await target.getByRole("tab", { name: /Activity/ }).first().click({ timeout: 30_000 }).catch(() => undefined);
      const shown = target.getByText(text).first();
      await expect.soft(shown).toBeVisible({ timeout: 30_000 });
      await shown.scrollIntoViewIfNeeded().catch(() => undefined);
      await target.screenshot({ path: test.info().outputPath(`${name}.png`) });
    };

    record("setup: P's main agent is SP", await setMain(SP.id),
      await sql`select user_id, primary_agent_id from user_company_preferences where company_id = ${cid}`);
    record("setup: P's membership", 0, await sql`select principal_id, status, membership_role from company_memberships
      where company_id = ${cid} and principal_type = 'user'`);
    const spRun = await pressingRun(SP.id);
    record("setup: SP's pressing run", 0, spRun);
    const sp = asAgent(SP.id, String(spRun.id));

    // T2: no opt-in, no grant.
    const t2 = await stoppedTask("T2");
    record("setup: a stopped run", 0, t2.run);
    let answer = await press(sp, t2);
    record("T2 SP presses, no switch, no grant", answer, (await rows(t2.issueId)).counts.length);
    expect.soft(answer.status).toBe(403);
    expect.soft(codeOf(answer.answer)).toBe("delegation_not_enabled");

    // T1b: P saves tasks:retry on SP; the switch never set.
    record("T1b P saves the grant on SP", await grant(SP.id, true));
    const grantRows = async () => sql`select principal_id, granted_by_user_id, permission_key, scope from principal_permission_grants
      where company_id = ${cid} and principal_type = 'agent' and principal_id = ${SP.id} and permission_key = 'tasks:retry'`;
    const before = await grantRows();
    answer = await press(sp, await stoppedTask("T1b"));
    record("T1b SP presses with the grant", answer, { grantRows: before });
    expect.soft(answer.status, "the grant that P saved counts until P sets the switch").toBe(202);
    expect.soft(await grantRows()).toEqual(before);

    // T2b: with the grant still there: a first explicit off, then on, off, on.
    const t2bSequence: Array<[string, boolean, number]> = [["first explicit off", false, 403], ["on", true, 202],
      ["off", false, 403], ["on again", true, 202]];
    for (const [label, enabled, expected] of t2bSequence) {
      record(`T2b switch ${label}`, await switchTo(enabled));
      answer = await press(sp, await stoppedTask(`T2b ${label}`));
      record(`T2b SP presses after ${label}`, answer);
      expect.soft(answer.status, label).toBe(expected);
    }

    // T1: the grant removed, the switch on.
    record("T1 P removes the grant", await grant(SP.id, false));
    const t1 = await stoppedTask("T1");
    answer = await press(sp, t1);
    const t1Rows = await rows(t1.issueId);
    record("T1 SP presses by the switch", answer, t1Rows);
    expect.soft(answer.status).toBe(202);
    expect.soft(t1Rows.counts[0]?.details).toMatchObject({ forUserId: PERSON, basis: "switch" });
    expect.soft(t1Rows.receipts[0]?.presser).toMatchObject({ kind: "agent", agentId: SP.id, basis: "switch", forUserId: PERSON });
    let t1Run: Record<string, unknown> | null = null;
    if (answer.status === 202) {
      t1Run = await startedRun(String(t1Rows.receipts[0]!.id));
      const shown = (await runView(t1.issueId)).find(item => item.runId === t1Run!.id);
      record("T1 started; the run view", 0, { run: t1Run, retriedBy: shown?.retriedBy ?? null });
      expect.soft(t1Run.responsible_user_id).toBe(PERSON);
      expect.soft(shown?.retriedBy?.kind).toBe("agent");
    }

    // T4: P's main agent becomes SP2; old SP presses; SP2 presses with no new act of P's.
    record("T4 P's main agent becomes SP2", await setMain(SP2.id));
    answer = await press(sp, await stoppedTask("T4 old"));
    record("T4 old SP presses", answer);
    expect.soft(answer.status).toBe(403);
    const sp2Run = await pressingRun(SP2.id);
    record("T4 SP2's pressing run", 0, { run: sp2Run, sp2: SP2.id });
    answer = await press(asAgent(SP2.id, String(sp2Run.id)), await stoppedTask("T4 new"));
    record("T4 SP2 presses", answer);
    expect.soft(answer.status).toBe(202);
    record("T4 P's main agent is SP again", await setMain(SP.id));

    // T8: pressed, accepted and started kept apart, behind a real hold (the builder paused by the board).
    const t8 = await stoppedTask("T8");
    // The pause's own stop settles before press 1: while the builder is still "pausing", its lifecycle stop cancels the
    // agent's queued work, a press made meanwhile included, and press 3 would then find no press to join.
    const pauseBuilder = async (step: string) => {
      record(`${step} the board pauses the builder`, (await read(await request.post(`/api/agents/${B.id}/pause`, { data: {} }))).status);
      let pause: Record<string, unknown> | undefined;
      await expect.poll(async () => {
        [pause] = await sql`select lifecycle_state, (select count(*)::int from heartbeat_runs
          where agent_id = ${B.id} and status in ('queued', 'running')) as live_runs from agents where id = ${B.id}`;
        return { pausing: pause?.lifecycle_state === "pausing", liveRuns: pause?.live_runs };
      }, { timeout: 30_000, message: `${step}: the builder's pause settles (no longer pausing, no queued or running run)` })
        .toEqual({ pausing: false, liveRuns: 0 });
      record(`${step} the builder's pause settled`, 0, pause);
    };
    await pauseBuilder("T8");
    const key = randomUUID();
    const first = await press(sp, t8, key);
    record("T8 press 1", first);
    const stale = await press(sp, t8, randomUUID(), String(spRun.id));
    record("T8 press 2 with a run that is not the latest attempt", stale, stale.answer);
    const replay = await press(sp, t8, key);
    record("T8 press 1's key again", replay, { same: replay.answer.requestId === first.answer.requestId });
    const joined = await press(sp, t8);
    record("T8 press 3 while press 1 waits", joined, joined.answer);
    const capped = await press(sp, t8);
    record("T8 press 4", capped);
    const t8Rows = await rows(t8.issueId);
    record("T8 rows", 0, { counts: t8Rows.counts.length, outcomes: t8Rows.outcomes.map((row: Record<string, unknown>) => row.outcome),
      receipts: t8Rows.receipts.map((row: Record<string, unknown>) => ({ id: row.id, status: row.status })) });
    expect.soft([first.status, stale.status, replay.status, joined.status, capped.status]).toEqual([202, 200, 202, 202, 429]);
    expect.soft(replay.answer.requestId).toBe(first.answer.requestId);
    // Press 3 joined press 1: its answer names press 1's receipt. A press 1 that was cancelled fails here.
    expect.soft(joined.answer, "press 3 joins press 1's receipt").toMatchObject({ joined: true, requestId: first.answer.requestId });
    expect.soft(t8Rows.counts).toHaveLength(3);
    const waiting = (await runView(t8.issueId)).find(item => item.runId === t8.runId);
    record("T8 the run view while it waits", 0, waiting?.pendingRetry ?? null);
    expect.soft(waiting?.pendingRetry?.summary ?? "").toContain("It is accepted, not started yet.");
    if (process.env.MAIN_AGENT_RETRY_FILM === "1") await film(page, t8, "It is accepted, not started yet.", "1-accepted-not-started");
    record("T8 the board resumes the builder", (await read(await request.post(`/api/agents/${B.id}/resume`, { data: {} }))).status);
    if (first.status === 202) {
      const started = await startedRun(...(await rows(t8.issueId)).receipts.map((row: Record<string, unknown>) => String(row.id)));
      record("T8 runs started for the task's Retries", 0, await sql`select id, started_at, context_snapshot->>'taskRetryRequestId' as receipt
        from heartbeat_runs where company_id = ${cid} and issue_id = ${t8.issueId} and started_at is not null
          and context_snapshot ? 'taskRetryRequestId'`);
      const shown = (await runView(t8.issueId)).find(item => item.runId === started.id);
      record("T8 started after the hold; the run view", 0, shown?.retriedBy ?? null);
      expect.soft(shown?.retriedBy?.summary ?? "").toContain("Pat's agent pressed Retry on the failed run, for");
      if (process.env.MAIN_AGENT_RETRY_FILM === "1") await film(page, t8, "Pat's agent pressed Retry on the failed run, for", "2-agents-press");
    }

    // T8e: P turns the switch off while a press waits. The press is declined, nothing starts, and the page says so.
    const t8e = await stoppedTask("T8e");
    await pauseBuilder("T8e");
    const declinedKey = randomUUID();
    record("T8e SP presses", await press(sp, t8e, declinedKey));
    record("T8e the switch off", await switchTo(false));
    record("T8e the board resumes the builder", (await read(await request.post(`/api/agents/${B.id}/resume`, { data: {} }))).status);
    const DECLINED = "Pat's agent pressed Retry for";
    await expect.poll(async () => (await runView(t8e.issueId)).find(item => item.runId === t8e.runId)?.pendingRetry?.summary ?? "",
      { timeout: 120_000, message: "T8e: the waiting press is declined" }).toMatch(/It was declined and started nothing\. /);
    record("T8e the run view", 0, (await runView(t8e.issueId)).find(item => item.runId === t8e.runId)?.pendingRetry ?? null);
    await film(page, t8e, DECLINED, "5-declined");
    await expect.soft(page.getByText(/It was declined and started nothing\./).first()).toBeVisible();
    record("T8e the switch on again", await switchTo(true));
    const repeated = await press(sp, t8e, declinedKey);
    record("T8e the same key again", repeated, repeated.answer);
    expect.soft([repeated.status, repeated.answer.accepted]).toEqual([200, false]);

    // T17: an automatic retry of the run SP's press started reads "automatic"; a receipt with no presser reads "unknown".
    if (t1Run) {
      const [context] = await sql`select context_snapshot from heartbeat_runs where id = ${t1Run.id}`;
      // The run automatic recovery writes: an automation run that retries the run and keeps its copied context.
      const [automatic] = await sql`insert into heartbeat_runs (company_id, agent_id, issue_id, status, finished_at,
        invocation_source, trigger_detail, responsible_user_id, retry_of_run_id, context_snapshot)
        values (${cid}, ${B.id}, ${t1.issueId}, 'failed', now(), 'automation', 'system', ${PERSON}, ${t1Run.id},
        ${sql.json(context!.context_snapshot)}) returning id`;
      const shown = (await runView(t1.issueId)).find(item => item.runId === automatic!.id);
      record("T17 an automatic retry: the run view", 0, shown?.retriedBy ?? null);
      expect.soft(shown?.retriedBy?.kind).toBe("automatic");
      if (process.env.MAIN_AGENT_RETRY_FILM === "1") await film(page, t1, "Paperclip retried the failed run automatically", "3-automatic");
    }
    const old = await stoppedTask("T17 old receipt");
    const own = await read(await request.post(`/api/issues/${old.issueId}/retry`, { data: { idempotencyKey: randomUUID(), observedRunId: old.runId } }));
    record("T17 P's own Retry", own);
    if (own.status === 202 || own.status === 200) {
      const [receipt] = (await rows(old.issueId)).receipts;
      const ownRun = await startedRun(String(receipt!.id));
      record("T17 P's own Retry: the run view", 0, (await runView(old.issueId)).find(item => item.runId === ownRun.id)?.retriedBy ?? null);
      // The same Retry as the earlier build recorded it: no presser on the receipt, the dispatch or the run.
      await sql`update agent_wakeup_requests set payload = jsonb_set(payload, '{taskRetry}', (payload->'taskRetry') - 'pressedBy') where id = ${receipt!.id}`;
      await sql`update agent_wakeup_requests set payload = payload - 'taskRetryPressedBy' where id = ${ownRun.wakeup_request_id}`;
      await sql`update heartbeat_runs set context_snapshot = context_snapshot - 'taskRetryPressedBy' where id = ${ownRun.id}`;
      const shown = (await runView(old.issueId)).find(item => item.runId === ownRun.id);
      record("T17 the same Retry with no recorded presser: the run view", 0, shown?.retriedBy ?? null);
      expect.soft(shown?.retriedBy?.kind).toBe("unknown");
      if (process.env.MAIN_AGENT_RETRY_FILM === "1") await film(page, old, "The record does not show who pressed it.", "4-unknown");
    }
  } finally {
    for (const runId of running) await request.post(`/api/heartbeat-runs/${runId}/cancel`, { data: {} }).catch(() => undefined);
    for (const undo of restore) await undo().catch(() => undefined);
    const out = process.env.MAIN_AGENT_RETRY_RESULTS ?? test.info().outputPath("steps.json");
    fs.mkdirSync(path.dirname(out), { recursive: true });
    fs.writeFileSync(out, JSON.stringify({ build: process.env.MAIN_AGENT_RETRY_BUILD ?? null, steps }, null, 2));
    await sql.end();
  }
});

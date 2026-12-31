import { fork } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { createDb, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, toolConnections } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import request from "supertest";
import { expect, it, onTestFinished } from "vitest";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { accountAnswered, noteRefusal } from "../services/heartbeat/account-refusal.js";
import { connectionServer, other, owner } from "./helpers/connection-wait.js";

const connection = connectionServer();
type Fixture = Awaited<ReturnType<typeof connection>>;
type Work = Awaited<ReturnType<Fixture["task"]>>;
const MODEL = "anthropic/claude-opus-5-5";
const minute = 60_000;

type Turn = { model?: string; code?: string; message?: string; status?: number; category?: string; grantId?: string; task?: Work; scope?: "board" | "chat" };
const profile = (model = MODEL) => ({ nativeExecutionInput: { provider: { provider: "pi_rpc", model } } });
const refusal = (turn: Turn) => ({ schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", message: turn.message ?? "Sign in",
  providerCode: turn.code ?? "account_refused", category: turn.category ?? "authentication", httpStatus: turn.status ?? 401, retryability: "requires_action" });
const contextOf = (f: Fixture, issueId: string, turn: Turn = {}) => ({ issueId, aiConnection: { grantId: turn.grantId ?? f.grantId } });

/** A turn that ended so many minutes ago, saved and noted as the server does at its end. */
async function past(f: Fixture, minutes: number, outcome: "answered" | "refused", turn: Turn = {}, note = true) {
  const { companyId, issueId, agentId } = turn.task ?? await f.task(turn.scope ?? "board");
  const at = new Date(Date.now() - minutes * minute), failed = outcome === "refused";
  const [run] = await f.db.insert(heartbeatRuns).values({ companyId, issueId, agentId, scopeKind: "issue", invocationSource: "assignment",
    triggerDetail: "system", status: failed ? "failed" : "succeeded", createdAt: at, startedAt: at, finishedAt: at,
    contextSnapshot: contextOf(f, issueId, turn), runnerProfileJson: profile(turn.model), resultJson: failed ? { providerFailure: refusal(turn) } : {} }).returning();
  if (note) await (!failed ? accountAnswered : (turn.code ?? "account_refused") === "account_refused" ? noteRefusal : async () => {})(f.db, companyId, run!.id);
  return run!;
}

/** An answer 45 minutes ago, then three tasks refused. */
async function refusedAccount(f: Fixture, minutes = [22, 8, 2], turn: Turn = {}) {
  await past(f, 45, "answered");
  for (const ago of minutes) await past(f, ago, "refused", turn);
}

/** A turn at work, whose saved events the server may not have seen yet. */
async function atWork(f: Fixture, task?: Work) {
  const { companyId, issueId, agentId } = task ?? await f.task("board");
  const [run] = await f.db.insert(heartbeatRuns).values({ companyId, issueId, agentId, scopeKind: "issue", invocationSource: "assignment", triggerDetail: "system",
    status: "running", startedAt: new Date(), processStartedAt: new Date(), lastOutputAt: new Date(), contextSnapshot: contextOf(f, issueId), runnerProfileJson: profile() }).returning();
  let seq = 0;
  return async (payload: Record<string, unknown>, ago = 0) => {
    await f.db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: run!.id, seq: ++seq, stream: "system", createdAt: new Date(Date.now() - ago * minute),
      eventType: payload.kind ? "item.completed" : payload.runDelta ? "usage.reported" : payload.error ? "turn.failed" : "turn.completed", payload: { prpEvent: { sourceKind: "runner", payload } } });
    if (!payload.error) return () => accountAnswered(f.db, companyId, run!.id, seq);
    await f.db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), resultJson: payload.error as Record<string, unknown> }).where(eq(heartbeatRuns.id, run!.id));
    return () => noteRefusal(f.db, companyId, run!.id);
  };
}
const output = (outputTokens: number) => ({ provider: "pi_rpc", runDelta: { requests: 1, outputTokens } });

/** The account's worker of a server that starts now and goes on working until it is stopped. With `f.heartbeat` it also runs what it lets go on. */
async function serverAtWork(f: Fixture, heartbeat?: Fixture["heartbeat"]) {
  // A worker checks 25 accounts at once, and those of the earlier cases are still in this database.
  await f.db.execute(sql`update tool_connections set config = config - 'aiRefusals' where company_id <> ${f.companyId} and config ? 'aiRefusals'`);
  const db = createDb(f.connectionString);
  const errors: unknown[] = [];
  const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
  const stop = async () => {
    await coordinator.stop();
    await db.$client.end({ timeout: 5 });
  };
  try {
    await (heartbeat ?? heartbeatService(db)).registerProviderLimitResumeWork(coordinator, () => true).ready;
    expect(errors).toEqual([]);
  } catch (error) {
    await stop();
    throw error;
  }
  return stop;
}
const worker = async (f: Fixture, heartbeat?: Fixture["heartbeat"]) => (await serverAtWork(f, heartbeat))();

const state = async (f: Fixture) => ((await f.db.select().from(toolConnections).where(eq(toolConnections.id, f.connectionId)))[0]!.config
  .aiRefusals as Record<string, { open?: boolean; next?: number; since?: number }> | undefined)?.[f.grantId];
const testIsDue = (f: Fixture) => f.db.execute(sql`update tool_connections set config = jsonb_set(config,
  array['aiRefusals', ${f.grantId}::text, 'next'], '1'::jsonb) where id = ${f.connectionId}`);
const waiting = { status: "scheduled_retry", scheduledRetryAt: null, errorCode: "account_refused_wait" };

async function wait(f: Fixture, count: number, scope: "board" | "chat" = "board", agentId?: string) {
  const work: Work[] = [];
  for (let i = 0; i < count; ++i) {
    const t = await f.task(scope, agentId);
    work.push(t);
    await t.dispatch();
    expect(await t.settled()).toMatchObject(waiting);
  }
  return work;
}

/** Every turn that starts from now on stays at work until the returned function lets it answer. */
async function keepAtWork(f: Fixture) {
  const directory = mkdtempSync(join(tmpdir(), "account-answer-")), gate = join(directory, "open");
  onTestFinished(() => rmSync(directory, { recursive: true }));
  await f.db.execute(sql`update agents set adapter_config = jsonb_set(adapter_config, '{extraArgs}',
    (adapter_config->'extraArgs') || ${JSON.stringify(["--gate", gate])}::jsonb) where company_id = ${f.companyId}`);
  return async () => {
    writeFileSync(gate, "");
    await f.heartbeat.drainActiveRunExecutions();
  };
}

async function starts(f: Fixture) {
  const t = await f.task("board");
  await t.dispatch();
  expect((await t.settled()).status).toBe("succeeded");
}

async function notices(f: Fixture, viewer = owner, view = "mine") {
  const { body } = await request(f.app).get(`/api/companies/${f.companyId}/attention?view=${view}`)
    .set(viewer === other ? { "X-Member-Of": f.companyId } : {}).expect(200);
  return body.items.filter((item: { dedupKey: string }) => item.dedupKey.startsWith("account-refusal:"));
}

const UNKNOWN = { message: "400 unknown provider for model claude-opus-5-5", status: 400, category: "invalid_request" };
it.each<[string, string, (f: Fixture) => Promise<unknown>]>([
  ["NEW", "an account that never worked", async f => { for (const ago of [22, 8, 2]) await past(f, ago, "refused"); }],
  ["NAM", "an unknown model that never answered here, whatever else did", async f => refusedAccount(f, [22, 8, 2], { ...UNKNOWN, model: "anthropic/claude-opsu" })],
  ["UNK", "an unknown model while something on the account answered since", async f => { await refusedAccount(f, [22, 8, 2], UNKNOWN); await past(f, 1, "answered", { model: "other" }); }],
  ["LEG", "failures without the driver's type", async f => refusedAccount(f, [22, 8, 2], { code: "legacy" })],
  ["OUT", "an outage", async f => refusedAccount(f, [22, 8, 2], { code: "provider_unavailable" })],
  ["REQ", "broken requests", async f => refusedAccount(f, [22, 8, 2], { code: "invalid_request" })],
  ["ONE", "one task", async f => { const task = await f.task("board"); await past(f, 45, "answered"); for (const ago of [22, 8, 2]) await past(f, ago, "refused", { task }); }],
  ["AGE", "refusals of the last twelve minutes", async f => refusedAccount(f, [12, 8, 2])],
  ["SUC", "an answer after the refusals", async f => { await refusedAccount(f); await past(f, 1, "answered"); }],
  ["BTW", "an answer between the refusals", async f => { await past(f, 45, "answered"); await past(f, 22, "refused"); await past(f, 8, "refused"); await past(f, 5, "answered"); await past(f, 2, "refused"); }],
])("%s: does not hold %s", async (prefix, _name, history) => {
  const f = await connection(prefix);
  await history(f);
  await starts(f);
  expect(await notices(f)).toEqual([]);
}, 60_000);

it("counts only the refusals of the same account", async () => {
  const f = await connection("ISO");
  const elsewhere = await f.account("Second");
  await past(f, 45, "answered");
  for (const ago of [22, 8]) await past(f, ago, "refused");
  await past(f, 2, "refused", { grantId: elsewhere.grantId });
  await starts(f);
}, 60_000);

it("starts on unreadable refusals but never under a hold by hand", async () => {
  const f = await connection("HIS");
  const refusals = [1, 2, 3].map(n => ({ run: `run-${n}`, task: `task-${n}`, model: MODEL, at: "no time" }));
  await f.db.execute(sql`update tool_connections set config = config || jsonb_build_object('aiRefusals',
    jsonb_build_object(${f.grantId}::text, ${JSON.stringify({ refusals })}::jsonb)) where id = ${f.connectionId}`);
  await starts(f);
  await f.settings({ onHold: true }).expect(200);
  const held = await f.task("board");
  await held.dispatch();
  expect(await held.settled()).toMatchObject({ status: "scheduled_retry", errorCode: "connection_on_hold" });
}, 60_000);

it("a start after one odd refusal waits for nobody, and the next answer clears the note", async () => {
  const f = await connection("ODD");
  await past(f, 45, "answered");
  await past(f, 2, "refused");
  const t = await f.task("board");
  await f.db.transaction(async tx => {
    // Somebody holds the connection's row all the while.
    await tx.select().from(toolConnections).where(eq(toolConnections.id, f.connectionId)).for("update");
    await t.dispatch();
    await expect.poll(t.turns, { timeout: 20_000 }).toBe(1);
  });
  await f.heartbeat.drainActiveRunExecutions();
  await past(f, 0, "answered");
  expect(await state(f)).toBeUndefined();
}, 60_000);

it("a refusal that is noted after a later answer counts for nothing", async () => {
  const f = await connection("LAT");
  await past(f, 45, "answered");
  const late = await past(f, 22, "refused", {}, false);
  await past(f, 20, "answered");
  await noteRefusal(f.db, f.companyId, late.id);
  for (const ago of [8, 2]) await past(f, ago, "refused");
  await starts(f);
  expect(await notices(f)).toEqual([]);
}, 60_000);

it("an answer that cannot get to the connection holds up nothing and ends the wait afterwards", async () => {
  const f = await connection("LCK");
  await refusedAccount(f);
  const [t] = await wait(f, 1);
  const answer = await (await atWork(f))(output(4));
  await f.db.transaction(async tx => {
    await tx.select().from(toolConnections).where(eq(toolConnections.id, f.connectionId)).for("update");
    let done = false;
    const told = answer().then(() => { done = true; });
    await expect.poll(() => done, { timeout: 15_000 }).toBe(true);
    await told;
  });
  await worker(f);
  expect(await notices(f)).toEqual([]);
  await f.work(new Date(Date.now() + minute));
  expect(t!.turns()).toBe(1);
}, 60_000);

it("every answer of a long turn counts, not only its first", async () => {
  const f = await connection("LNG");
  const says = await atWork(f);
  await says(output(9), 40);
  for (const ago of [22, 8, 2]) await past(f, ago, "refused");
  const [t] = await wait(f, 1);
  await (await says({ kind: "agentMessage", text: "Next step" }))();
  expect((await t!.settled()).scheduledRetryAt).not.toBeNull();
  expect(await notices(f)).toEqual([]);
}, 60_000);

it("does not take a report without output, or a person's Stop, for an answer", async () => {
  const f = await connection("STO");
  await refusedAccount(f);
  const [t] = await wait(f, 1);
  const says = await atWork(f);
  for (const payload of [output(0), { kind: "agentMessage", text: " " }, { kind: "agentMessage", text: "Stopped." }]) await (await says(payload))();
  await worker(f);
  expect(await t!.settled()).toMatchObject(waiting);
  expect(await notices(f)).toHaveLength(1);
}, 60_000);

it("releases each waiting turn once after an answer that only the saved events know, chats first", async () => {
  const f = await connection("ANS");
  await refusedAccount(f);
  const work: Work[] = [];
  for (let i = 0; i < 15; ++i) work.push(...await wait(f, 1, i < 12 ? "board" : "chat", work[i % 4]?.agentId));
  expect(await notices(f)).toMatchObject([{ relatedIssue: null, whyNow: expect.stringMatching(/^Tasks and chats waiting: 15\. About every 15 minutes/) }]);
  // The server ended after it saved this answer and before it reacted.
  await (await atWork(f))(output(4));
  await Promise.all([worker(f), worker(f)]);
  expect(await notices(f)).toHaveLength(0);
  const due = await Promise.all(work.map(async t => (await t.settled()).scheduledRetryAt!.getTime()));
  const start = Math.min(...due);
  expect(due.slice(12)).toEqual([start, start, start]);
  expect(due.filter(at => at === start)).toHaveLength(10);
  for (const at of [start, start + minute]) {
    await f.work(new Date(at + 1));
    expect(work.reduce((sum, t) => sum + t.turns(), 0)).toBe(at === start ? 10 : 15);
  }
  for (const t of work) expect(t.turns()).toBe(1);
}, 180_000);

it("an answer under a hold by hand releases nothing, not even after the lift", async () => {
  const f = await connection("MAN");
  await refusedAccount(f);
  const [t] = await wait(f, 1, "chat");
  await f.settings({ onHold: true }).expect(200);
  await (await (await atWork(f))(output(10)))();
  await worker(f);
  expect((await t!.settled()).errorCode).toBe("connection_on_hold");
  await f.settings({ onHold: false }).expect(200);
  await worker(f);
  expect(await t!.settled()).toMatchObject(waiting);
}, 60_000);

it.each([false, true])("tells the right person about the account and nobody about its work (personal: %s)", async personal => {
  const f = await connection(personal ? "OWN" : "ORG", personal);
  await refusedAccount(f);
  const [t] = await wait(f, 1);
  const recipient = personal ? other : owner;
  const items = await notices(f, recipient);
  expect(items).toMatchObject([{ audience: { userId: recipient }, relatedIssue: null }]);
  expect(items[0]).toMatchObject({ detail: null, subject: { title: "The AI account “Plan” refuses every call" }, whyNow: "Tasks and chats waiting: 1. "
    + "About every 15 minutes, Paperclip tries one of them. Once the account answers, they all continue by themselves. "
    + "If it keeps refusing, reconnect it or switch to another account." });
  expect(JSON.stringify(items)).not.toMatch(new RegExp(`${t!.issueId}|Continue work`));
  expect(await notices(f, personal ? owner : other)).toEqual([]);
  if (personal) expect(await notices(f, owner, "all")).toEqual([]);
}, 60_000);

it.each(["a service account", "somebody who has left"])("tells the decision owner about the account of %s, or else shows it as unassigned", async who => {
  const f = await connection(who === "a service account" ? "SVC" : "LFT", true);
  await refusedAccount(f);
  await wait(f, 1);
  await f.db.execute(who === "a service account" ? sql`update companies set service_account_user_ids = array[${other}] where id = ${f.companyId}`
    : sql`update company_memberships set status = 'suspended' where company_id = ${f.companyId} and principal_id = ${other}`);
  expect(await notices(f)).toMatchObject([{ audience: { userId: owner } }]);
  await f.db.execute(sql`update companies set default_decision_owner_user_id = null where id = ${f.companyId}`);
  expect(await notices(f)).toEqual([]);
  expect(await notices(f, owner, "unassigned")).toHaveLength(1);
}, 60_000);

it.each([false, true])("work of a refused account goes on when its agent gets another one (the refused one was removed: %s)", async removed => {
  const f = await connection(removed ? "RMV" : "MOV");
  const second = await f.account("Second");
  await refusedAccount(f);
  const [t] = await wait(f, 1);
  if (removed) await request(f.app).delete(`/api/tool-connections/${f.connectionId}`).expect(200);
  await worker(f);
  await f.work();
  expect(t!.turns()).toBe(0);
  await t!.move(second);
  await f.work();
  expect(t!.turns()).toBe(1);
}, 60_000);

it("does not start a stopped waiter when the account answers", async () => {
  const f = await connection("STP");
  await refusedAccount(f);
  const [t] = await wait(f, 1);
  const parked = await t!.settled();
  await request(f.app).post(`/api/heartbeat-runs/${parked.id}/cancel`).send({}).expect(200);
  await (await (await atWork(f))(output(2)))();
  await f.work(new Date(Date.now() + minute));
  expect((await t!.runs()).find(r => r.id === parked.id)?.status).toBe("cancelled");
  expect(t!.turns()).toBe(0);
}, 60_000);

it("delivers a reply that comes together with the answer once", async () => {
  const f = await connection("RCE");
  await refusedAccount(f);
  const [t] = await wait(f, 1);
  const answer = await (await atWork(f))(output(2));
  await Promise.all([answer(), worker(f), t!.reply("Continue now")]);
  await f.work(new Date(Date.now() + minute));
  expect(t!.turns()).toBe(1);
}, 60_000);

it("tests another task when the chosen one is stopped before it starts", async () => {
  const f = await connection("NXT");
  await refusedAccount(f);
  const [chosen, next] = await wait(f, 2);
  await testIsDue(f);
  await worker(f);
  const picked = await chosen!.settled();
  expect(picked.scheduledRetryAt).not.toBeNull();
  await request(f.app).post(`/api/heartbeat-runs/${picked.id}/cancel`).send({}).expect(200);
  await worker(f);
  await f.work();
  expect([chosen!.turns(), next!.turns()]).toEqual([0, 1]);
}, 60_000);

it("tests the task of a free agent when another one is busy", async () => {
  const f = await connection("BSY");
  await refusedAccount(f);
  const [busy, free] = await wait(f, 2);
  await f.db.execute(sql`update agents set runtime_config = jsonb_set(runtime_config, '{heartbeat,maxConcurrentRuns}', '1'::jsonb) where id = ${busy!.agentId}`);
  await atWork(f, await f.task("board", busy!.agentId));
  await testIsDue(f);
  await worker(f);
  await f.work();
  expect([busy!.turns(), free!.turns()]).toEqual([0, 1]);
}, 60_000);

it("lets a second task test when the first one finds no free place", async () => {
  const f = await connection("STK");
  await refusedAccount(f);
  const [first, second] = await wait(f, 2);
  await testIsDue(f);
  await worker(f);
  expect((await first!.settled()).scheduledRetryAt).not.toBeNull();
  // Its agent has got other work since. The worker's next check asks another task as well, and the first one that starts is the test.
  await worker(f);
  expect((await second!.settled()).scheduledRetryAt).not.toBeNull();
  await f.work();
  expect(first!.turns() + second!.turns()).toBe(1);
}, 60_000);

it("nominates only one test from two servers", async () => {
  const f = await connection("TWO");
  await refusedAccount(f);
  const work = [...await wait(f, 1), ...await wait(f, 1, "chat")];
  await testIsDue(f);
  const second = fork(fileURLToPath(new URL("./fixtures/account-controller.ts", import.meta.url)), [], {
    execArgv: ["--import", fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
  });
  try {
    expect((await once(second, "message"))[0]).toBe("ready");
    const checked = once(second, "message");
    second.send(f.connectionString);
    await worker(f);
    expect((await checked)[0]).toBe("checked");
  } finally {
    if (second.exitCode === null && second.signalCode === null) {
      const stopped = once(second, "exit");
      second.kill();
      await stopped;
    }
  }
  await f.work();
  expect(work.reduce((sum, t) => sum + t.turns(), 0)).toBe(1);
}, 60_000);

it.each(["message", "Retry", "press on the page"])("a person's %s starts its task at once, also during a test, and leaves the next test where it is", async action => {
  const f = await connection({ message: "MSG", Retry: "RTY" }[action] ?? "PRS");
  await refusedAccount(f);
  const [test, asked, idle] = await wait(f, 3);
  // The test is under way: its run has the slot and hasn't been answered.
  const parked = await test!.settled();
  await f.db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), processStartedAt: new Date(), lastOutputAt: new Date() }).where(eq(heartbeatRuns.id, parked.id));
  await f.db.execute(sql`update tool_connections set config = jsonb_set(config, array['aiRefusals', ${f.grantId}::text],
    (config#>array['aiRefusals', ${f.grantId}::text]) || ${JSON.stringify({ probe: parked.id })}::jsonb) where id = ${f.connectionId}`);
  await f.db.update(heartbeatRuns).set({ resultJson: { accountProbe: parked.id } }).where(eq(heartbeatRuns.id, parked.id));
  const next = (await state(f))!.next;
  const answer = await keepAtWork(f);
  let page: unknown;
  try {
    await (action === "message" ? asked!.reply("Please go on") : action === "Retry" ? asked!.retry() : asked!.press());
    await expect.poll(async () => {
      await f.heartbeat.promoteDueScheduledRetries(new Date());
      await f.heartbeat.resumeQueuedRunsForAgent(f.companyId, asked!.agentId);
      return (await asked!.runs()).map(r => r.status);
    }, { timeout: 20_000 }).toContain("running");
    expect(await state(f)).toMatchObject({ open: true, next });
    expect(await idle!.settled()).toMatchObject(waiting);
    page = await idle!.shown();
  } finally {
    await answer();
  }
  expect(asked!.turns()).toBe(1);
  expect(page).toMatchObject({ canRetry: true, setupWait: { state: "waiting", message: expect.stringContaining("refuses every call") } });
}, 60_000);

/** The account refuses a task that the wait has let go, so many minutes after it began. */
async function refuseAgain(f: Fixture, t: Work, model = MODEL, minutes = 0.02) {
  const run = await t.settled();
  expect(run.scheduledRetryAt).not.toBeNull();
  if (minutes > 1) await f.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: t.agentId, runId: run.id, seq: 900, stream: "system",
    createdAt: new Date(Date.now() - minute), eventType: "usage.reported", payload: { prpEvent: { sourceKind: "runner", payload: output(3) } } });
  await f.db.update(heartbeatRuns).set({ status: "failed", startedAt: new Date(Date.now() - minutes * minute), finishedAt: new Date(), contextSnapshot: contextOf(f, t.issueId),
    runnerProfileJson: profile(model), resultJson: { ...run.resultJson, providerFailure: refusal({}) }, scheduledRetryAt: null }).where(eq(heartbeatRuns.id, run.id));
  await f.db.execute(sql`update issues set execution_run_id = null where id = ${t.issueId}`);
  await noteRefusal(f.db, f.companyId, run.id);
}

it("tasks of the last group wait again when the account refuses them again", async () => {
  const f = await connection("AGN");
  await refusedAccount(f);
  const [t] = await wait(f, 1);
  await (await (await atWork(f))(output(2)))();
  await refuseAgain(f, t!);
  // The second attempt of the same task, and other work.
  await t!.dispatch();
  await expect.poll(async () => (await t!.runs()).map(r => r.errorCode), { timeout: 20_000 }).toContain("account_refused_wait");
  await wait(f, 1);
  expect(await notices(f)).toHaveLength(1);
}, 60_000);

/** One answer as a turn leaves it: its usage, its text, and its usage once more at the end of the turn, which the account can still refuse. */
async function answeredOnce(f: Fixture, end: Record<string, unknown> = {}) {
  const says = await atWork(f);
  for (const payload of [{ kind: "usage", usage: output(7) }, { kind: "agentMessage", text: "Done" }, { kind: "usage", usage: output(7) }, end]) await (await says(payload))();
}

it.each(["a task that never waited", "the answered task itself"])("one more refusal after the only answer brings the wait back, also from %s", async from => {
  const f = await connection(from === "the answered task itself" ? "ONS" : "ONC");
  await refusedAccount(f);
  const [t] = await wait(f, 1);
  if (from === "the answered task itself") await answeredOnce(f, { error: { providerFailure: refusal({}) } });
  else {
    await answeredOnce(f);
    expect((await t!.settled()).scheduledRetryAt).not.toBeNull();
    await past(f, 0, "refused");
  }
  // The rest of the group and new work wait again.
  expect(await t!.settled()).toMatchObject(waiting);
  await wait(f, 1);
  expect(await notices(f)).toHaveLength(1);
}, 60_000);

it.each(["another task", "another model", "the same task"])("one more refusal holds nothing once %s has been answered since the wait ended", async who => {
  const f = await connection({ "another task": "TWT", "another model": "TWM" }[who] ?? "TWS");
  await refusedAccount(f);
  const [refused, next] = await wait(f, 2);
  if (who === "the same task") {
    const says = await atWork(f);
    for (const payload of [{ kind: "usage", usage: output(7) }, { kind: "usage", usage: output(12) }, { kind: "usage", usage: output(12) }, {}]) await (await says(payload))();
  } else {
    await answeredOnce(f);
    await past(f, 0, "answered", who === "another model" ? { model: "anthropic/claude-other" } : {});
  }
  await refuseAgain(f, refused!);
  expect(await notices(f)).toEqual([]);
  expect((await next!.settled()).scheduledRetryAt).not.toBeNull();
  await starts(f);
}, 60_000);

it.each([["one refusal holds nothing", []], ["three refused tasks hold the account as always", [22, 8]]])("after a hold by hand on an account that was never refused, %s", async (_name, earlier) => {
  const f = await connection(earlier.length ? "HNT" : "HND");
  await past(f, 45, "answered");
  await f.settings({ onHold: true }).expect(200);
  const held = await f.task("board");
  await held.dispatch();
  expect(await held.settled()).toMatchObject({ errorCode: "connection_on_hold" });
  await f.settings({ onHold: false }).expect(200);
  for (const ago of earlier) await past(f, ago, "refused");
  await refuseAgain(f, held);
  await (earlier.length ? wait(f, 1) : starts(f));
  expect(await notices(f)).toHaveLength(earlier.length ? 1 : 0);
}, 60_000);

it("after a hold by hand on an account that was refused before it, one task tests first", async () => {
  const f = await connection("HNR");
  await refusedAccount(f);
  const work = await wait(f, 3);
  await f.settings({ onHold: true }).expect(200);
  expect((await notices(f))[0].whyNow).toBe("Tasks and chats waiting: 3. New work on this account is on hold, so Paperclip doesn't try it again until the hold is lifted.");
  await f.settings({ onHold: false }).expect(200);
  for (const t of work) expect(await t.settled()).toMatchObject(waiting);
  await testIsDue(f);
  await worker(f);
  const answer = await keepAtWork(f);
  try {
    await expect.poll(async () => {
      await f.heartbeat.promoteDueScheduledRetries(new Date());
      for (const t of work) await f.heartbeat.resumeQueuedRunsForAgent(f.companyId, t.agentId);
      return (await Promise.all(work.map(t => t.runs()))).flat().map(r => r.status).filter(status => status !== "cancelled").sort();
    }, { timeout: 20_000 }).toEqual(["running", "scheduled_retry", "scheduled_retry"]);
  } finally {
    await answer();
  }
  await f.work(new Date(Date.now() + minute));
  expect(work.map(t => t.turns())).toEqual([1, 1, 1]);
}, 60_000);

/** A task whose last attempt began so many minutes ago, was refused just now and has blocked it, with a card for a person. */
async function blockedByRefusal(f: Fixture, began: number) {
  const t = await f.task("board");
  const run = await past(f, 0, "refused", { task: t }, false);
  await f.db.update(heartbeatRuns).set({ responsibleUserId: owner, startedAt: new Date(Date.now() - began * minute) }).where(eq(heartbeatRuns.id, run.id));
  await noteRefusal(f.db, f.companyId, run.id);
  const [issue] = await f.db.update(issues).set({ status: "blocked" }).where(eq(issues.id, t.issueId)).returning();
  await f.db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog", ownerType: "board", cause: "native_run_failed",
    fingerprint: run.id, nextAction: "Check the account", evidence: { runId: run.id, nativeFailureBlock: { runId: run.id, statusVersion: Number(issue!.statusVersion) } } });
  return { ...t, status: async () => (await f.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status };
}

it("a task that a refusal of the wait blocked goes on, also when the account answers before the worker looks", async () => {
  const f = await connection("BLK");
  await refusedAccount(f);
  await wait(f, 1);
  const before = await blockedByRefusal(f, 1);
  await answeredOnce(f);
  await (await (await atWork(f))(output(9)))();
  await worker(f, f.heartbeat);
  expect(await before.status()).toBe("in_progress");
  // This attempt was at the provider when the wait ended, and its refusal comes after that.
  const during = await blockedByRefusal(f, 1);
  // This one began afterwards. It is an ordinary failure, and a person decides.
  const after = await blockedByRefusal(f, 0);
  await worker(f, f.heartbeat);
  expect([await during.status(), await after.status()]).toEqual(["in_progress", "blocked"]);
  await f.work(new Date(Date.now() + minute));
  expect([before.turns(), during.turns(), after.turns()]).toEqual([1, 1, 0]);
  expect(await notices(f)).toEqual([]);
  // A quarter of an hour later nothing is kept of the wait.
  await f.db.execute(sql`update tool_connections set config = jsonb_set(config #- array['aiRefusals', ${f.grantId}::text, 'refusals'],
    array['aiRefusals', ${f.grantId}::text, 'blocked', 'until'], ${JSON.stringify(Date.now() - 16 * minute)}::jsonb) where id = ${f.connectionId}`);
  await worker(f);
  expect(await state(f)).toBeUndefined();
}, 60_000);

it.each(["disconnected", "switched off", "removed"])("tests nothing on an account that was %s while the server is at work, until its agents have another one", async how => {
  const f = await connection({ disconnected: "GDC", "switched off": "GOF" }[how] ?? "GRM");
  await refusedAccount(f);
  const work = await wait(f, 3);
  // Another account of the same server is due a moment later. When its test is asked, the worker has passed the first one.
  const other = await f.account("Second"), mark = await f.task("board");
  await mark.move(other);
  await past(f, 45, "answered", { grantId: other.grantId });
  for (const ago of [22, 8, 2]) await past(f, ago, "refused", { grantId: other.grantId });
  await mark.dispatch();
  expect(await mark.settled()).toMatchObject(waiting);
  const due = (account: { connectionId: string; grantId: string }, ms: number) => f.db.execute(sql`update tool_connections set config = jsonb_set(config,
    array['aiRefusals', ${account.grantId}::text, 'next'], ${JSON.stringify(Date.now() + ms)}::jsonb) where id = ${account.connectionId}`);
  await due(f, 2_000);
  await due(other, 3_000);
  const stop = await serverAtWork(f);
  try {
    if (how === "switched off") await request(f.app).patch(`/api/tool-connections/${f.connectionId}`).send({ enabled: false }).expect(200);
    else await request(f.app).delete(`/api/tool-connections/${f.connectionId}${how === "removed" ? "" : `/grants/${f.grantId}`}`).expect(200);
    await expect.poll(async () => (await mark.settled()).scheduledRetryAt, { timeout: 20_000 }).not.toBeNull();
    await f.work();
  } finally {
    await stop();
  }
  for (const t of work) {
    expect((await t.runs()).filter(r => r.status !== "cancelled")).toMatchObject([{ status: "scheduled_retry", scheduledRetryAt: null }]);
    // Trying it now could only fail, so the page doesn't offer it.
    expect(await t.shown()).toMatchObject({ canRetry: false, setupWait: { message: "The AI connection was removed or disconnected. This work continues when its agent uses another one." } });
  }
  expect((await request(f.app).get(`/api/companies/${f.companyId}/attention?view=all`).expect(200)).body.items
    .filter((item: { relatedIssue?: { id: string } }) => work.some(t => t.issueId === item.relatedIssue?.id))).toEqual([]);
  const third = await f.account("Third");
  for (const t of work) await t.move(third);
  await f.work();
  expect(work.map(t => t.turns())).toEqual([1, 1, 1]);
}, 90_000);

it("an automatic release follows the new account before either server promotes the due turn", async () => {
  const f = await connection("NEWB"), next = await f.account("Second");
  await refusedAccount(f);
  const [task] = await wait(f, 1);
  await answeredOnce(f);
  expect((await task!.settled()).scheduledRetryAt).not.toBeNull();
  await task!.move(next);
  await request(f.app).patch(`/api/tool-connections/${f.connectionId}`).send({ enabled: false }).expect(200);
  const second = heartbeatService(f.db);
  const later = new Date(Date.now() + minute);
  await Promise.all([second.promoteDueScheduledRetries(later), f.heartbeat.promoteDueScheduledRetries(later)]);
  await f.work(later);
  await second.drainActiveRunExecutions();
  expect(task!.turns()).toBe(1);
  expect(await task!.settled()).toMatchObject({ status: "succeeded", contextSnapshot: { aiConnection: { grantId: next.grantId } } });
}, 60_000);

it("a reply and a stale Retry during disconnection keep waiting until sign-in", async () => {
  const f = await connection("DISC");
  await refusedAccount(f);
  const tasks = await wait(f, 3);
  await request(f.app).delete(`/api/tool-connections/${f.connectionId}/grants/${f.grantId}`).expect(200);
  await tasks[0]!.reply("Please go on");
  await tasks[1]!.retry();
  await f.work(new Date(Date.now() + minute));
  for (const task of tasks) {
    expect(task.turns()).toBe(0);
    expect(await task.settled()).toMatchObject({ status: "scheduled_retry", scheduledRetryAt: null });
    expect(await task.shown()).toMatchObject({ canRetry: false });
  }
  await f.account("Plan", null, f.connectionId);
  await worker(f);
  await f.work(new Date(Date.now() + minute));
  await f.work(new Date(Date.now() + 2 * minute));
  expect(tasks.map(t => t.turns())).toEqual([1, 1, 1]);
}, 90_000);

it("work that an answer has let go waits on when the account is disconnected before it starts", async () => {
  const f = await connection("GRP");
  await refusedAccount(f);
  const [t] = await wait(f, 1);
  await answeredOnce(f);
  expect((await t!.settled()).scheduledRetryAt).not.toBeNull();
  await request(f.app).delete(`/api/tool-connections/${f.connectionId}/grants/${f.grantId}`).expect(200);
  await f.work(new Date(Date.now() + minute));
  expect(await t!.settled()).toMatchObject({ status: "scheduled_retry", scheduledRetryAt: null });
  await f.account("Plan", null, f.connectionId);
  await f.work(new Date(Date.now() + minute));
  expect(t!.turns()).toBe(1);
}, 60_000);

it.each(["refused", "disconnected meanwhile"])("tests at once after a person has signed in again on the account (%s)", async how => {
  const f = await connection(how === "refused" ? "SGN" : "SGD");
  await refusedAccount(f);
  const work = await wait(f, 2);
  // The last test is still at work on the old sign-in.
  const old = await f.task("board");
  await atWork(f, old);
  await f.db.execute(sql`update tool_connections set config = jsonb_set(config, array['aiRefusals', ${f.grantId}::text, 'probe'], to_jsonb(${(await old.runs())[0]!.id}::text)) where id = ${f.connectionId}`);
  if (how !== "refused") await request(f.app).delete(`/api/tool-connections/${f.connectionId}/grants/${f.grantId}`).expect(200);
  await f.account("Plan", null, f.connectionId);
  for (const t of work) expect(await t.settled()).toMatchObject(waiting);
  await worker(f);
  expect((await Promise.all(work.map(t => t.settled()))).filter(run => run.scheduledRetryAt)).toHaveLength(1);
  await f.work();
  expect(work.reduce((sum, t) => sum + t.turns(), 0)).toBe(1);
  await f.work(new Date(Date.now() + minute));
  expect(work.map(t => t.turns())).toEqual([1, 1]);
}, 60_000);

it("one task with a dead model doesn't bring the wait back while the account answers others", async () => {
  const f = await connection("DED");
  await past(f, 50, "answered", { model: "anthropic/claude-gone" });
  await refusedAccount(f);
  const [t] = await wait(f, 1);
  const says = await atWork(f);
  await (await says(output(2)))();
  await (await says(output(3)))();
  await refuseAgain(f, t!, "anthropic/claude-gone");
  await starts(f);
}, 60_000);

it("one odd refusal of a task that has worked for an hour since doesn't bring the wait back", async () => {
  const f = await connection("HOU");
  await refusedAccount(f);
  const [t] = await wait(f, 1);
  await (await (await atWork(f))(output(2), 61))();
  await f.db.execute(sql`update tool_connections set config = config #- array['aiRefusals', ${f.grantId}::text] where id = ${f.connectionId}`);
  await f.db.execute(sql`update heartbeat_runs set scheduled_retry_at = now() where id = ${(await t!.settled()).id}`);
  await refuseAgain(f, t!, MODEL, 60);
  await starts(f);
}, 60_000);

it("the task that comes long after the last refusal is the test", async () => {
  const f = await connection("OLD");
  await past(f, 5 * 24 * 60, "answered");
  for (const days of [3.2, 3.1, 3]) await past(f, days * 24 * 60, "refused");
  await starts(f);
}, 60_000);

it("only one of several tasks is that test, and its answer lets the others go", async () => {
  const f = await connection("OLT");
  await past(f, 5 * 24 * 60, "answered");
  for (const days of [3.2, 3.1, 3]) await past(f, days * 24 * 60, "refused");
  const work: Work[] = [];
  for (let i = 0; i < 4; ++i) work.push(await f.task("board"));
  const answerAll = await keepAtWork(f);
  const statuses = async () => (await Promise.all(work.map(t => t.runs()))).flat().map(r => r.status).filter(status => status !== "cancelled").sort();
  try {
    await Promise.all(work.map(t => t.dispatch()));
    await expect.poll(statuses, { timeout: 20_000 }).toEqual(["running", "scheduled_retry", "scheduled_retry", "scheduled_retry"]);
  } finally {
    await answerAll();
  }
  await f.work(new Date(Date.now() + minute));
  expect(work.map(t => t.turns())).toEqual([1, 1, 1, 1]);
}, 60_000);

const responses: [number, string, string][] = [
  [400, "invalid_request", "This organization has been disabled."],
  [401, "authentication", "Invalid authentication credentials"],
  [503, "overloaded", "auth_not_found: no auth available (providers=claude, model=claude-opus-5-5)"],
  [403, "permission", "OAuth authentication is currently not allowed for this organization."],
  [503, "overloaded", "auth_unavailable: no auth available (last upstream error: permission_error: OAuth authentication is currently not allowed for this organization.)"],
  [400, "invalid_request", "unknown provider for model claude-opus-5-5"],
];
for (const scope of ["board", "chat"] as const) {
  it.each(responses.map(([status, category, message], index) => ({ status, category, message, index })))(
    scope + " work waits after the typed refusal $index on an account that worked before", async ({ index, ...turn }) => {
      const f = await connection((scope === "chat" ? "CH" : "BD") + "ABCDEF"[index]);
      await past(f, 30, "answered", { scope });
      for (const ago of [20, 10, 1]) await past(f, ago, "refused", { ...turn, scope });
      await wait(f, 1, scope);
      expect(await notices(f)).toHaveLength(1);
    }, 60_000);
}

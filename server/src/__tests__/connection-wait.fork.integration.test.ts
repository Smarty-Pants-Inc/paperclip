import { randomUUID } from "node:crypto";
import { fileURLToPath } from "node:url";
import { heartbeatRuns, plugins, toolConnections } from "@paperclipai/db";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { eq, sql } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import { accessService } from "../services/access.js";
import { aiConnectionRouterService } from "../services/ai-connection-router.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { connectionServer, other, owner } from "./helpers/connection-wait.js";

const connection = connectionServer();
type Fixture = Awaited<ReturnType<typeof connection>>;
type Work = Awaited<ReturnType<Fixture["task"]>>;
const later = () => new Date(Date.now() + 3_600_000);

async function waiting(f: Fixture, scopes: ("board" | "chat")[], ...rest: [string?, Record<string, unknown>?]) {
  const work: Work[] = [];
  for (const scope of scopes) {
    const t = await f.task(scope, ...rest);
    work.push(t);
    await t.dispatch();
    expect(await t.settled()).toMatchObject({ status: "scheduled_retry", scheduledRetryAt: null, errorCode: "connection_on_hold" });
  }
  return work;
}

it("holds tasks and chats without a deadline, then delivers each once", async () => {
  const f = await connection("HLD");
  await f.settings({ onHold: true }).expect(200);
  const work = await waiting(f, ["board", "chat"]);
  await f.work(later());
  expect(work.map(t => t.turns())).toEqual([0, 0]);
  for (const t of work) expect(await t.shown()).toMatchObject({ canRetry: false,
    setupWait: { state: "waiting", message: "New work on this AI account is on hold, set by Operator. This work continues once the hold is lifted. Replies wait too." } });
  await f.settings({ onHold: false }).expect(200);
  await f.work();
  for (const t of work) {
    expect((await t.runs()).filter(r => r.status !== "cancelled").map(r => r.status)).toEqual(["succeeded"]);
    expect(t.turns()).toBe(1);
  }
}, 60_000);

it("keeps a person's Retry waiting and releases chats before the next batch of tasks", async () => {
  const f = await connection("BCH");
  await f.settings({ onHold: true, usePaidCredits: true }).expect(400);
  await f.settings({ onHold: true }).expect(200);
  const work: Work[] = [];
  for (let i = 0; i < 15; ++i) work.push(...await waiting(f, [i < 12 ? "board" : "chat"], work[i % 4]?.agentId));
  expect((await work[0]!.settled()).error).toContain("Operator");
  expect((await work[0]!.retry()).body).toMatchObject({ outcome: "waiting", message: expect.stringContaining("set by Operator") });
  await f.work(later());
  expect(await work[0]!.settled()).toMatchObject({ scheduledRetryAt: null });
  await f.settings({ onHold: false }).expect(200);
  const due = await Promise.all(work.map(async t => (await t.settled()).scheduledRetryAt!.getTime()));
  const first = Math.min(...due);
  expect(due.slice(12)).toEqual([first, first, first]);
  expect(due.filter(at => at === first)).toHaveLength(10);
  expect(due.filter(at => at === first + 60_000)).toHaveLength(5);
  for (const at of [first, first + 60_000]) {
    await f.work(new Date(at + 1));
    expect(work.reduce((sum, t) => sum + t.turns(), 0)).toBe(at === first ? 10 : 15);
  }
  for (const t of work) expect(t.turns()).toBe(1);
}, 180_000);

it("takes back the groups that haven't started when the hold is set again", async () => {
  const f = await connection("AGN");
  await f.settings({ onHold: true }).expect(200);
  const [t] = await waiting(f, ["board"]);
  await f.settings({ onHold: false }).expect(200);
  expect((await t!.settled()).scheduledRetryAt).not.toBeNull();
  await f.settings({ onHold: true }).expect(200);
  expect(await t!.settled()).toMatchObject({ scheduledRetryAt: null, errorCode: "connection_on_hold" });
  await f.work(later());
  expect(t!.turns()).toBe(0);
}, 60_000);

it("starts waiting work when its agent moves to an account that isn't on hold", async () => {
  const f = await connection("MOV");
  const second = await f.account("Second"), third = await f.account("Third");
  for (const id of [f.connectionId, third.connectionId]) await f.settings({ onHold: true }, id).expect(200);
  const [task, chat, still] = await waiting(f, ["board", "chat", "board"]);
  await task!.move(second);
  await chat!.move(second);
  await still!.move(third);
  await f.work();
  expect([task!, chat!, still!].map(t => t.turns())).toEqual([1, 1, 0]);
  expect(await still!.settled()).toMatchObject({ status: "scheduled_retry", scheduledRetryAt: null, errorCode: "connection_on_hold" });
  // What went on elsewhere is not moved by the old account's hold any more.
  await f.settings({ onHold: false }).expect(200);
  await f.work(later());
  expect([task!, chat!, still!].map(t => t.turns())).toEqual([1, 1, 0]);
}, 90_000);

it.each(["stays on hold", "is removed first", "is removed afterwards"])("waiting work goes over to its agent's next account on hold, and that one's lift starts it (the first account %s)", async first => {
  const f = await connection({ "stays on hold": "HTH", "is removed first": "RTH" }[first] ?? "HTR");
  const second = await f.account("Second");
  for (const id of [f.connectionId, second.connectionId]) await f.settings({ onHold: true }, id).expect(200);
  const work = await waiting(f, ["board", "chat"]);
  const remove = () => request(f.app).delete(`/api/tool-connections/${f.connectionId}`).expect(200);
  if (first === "is removed first") await remove();
  for (const t of work) await t.move(second);
  await f.work();
  if (first === "is removed afterwards") await remove();
  await f.work(later());
  expect(work.map(t => t.turns())).toEqual([0, 0]);
  const waited = await Promise.all(work.map(t => t.settled()));
  await f.settings({ onHold: false }, second.connectionId).expect(200);
  await f.work();
  expect(work.map(t => t.turns())).toEqual([1, 1]);
  for (const run of waited) expect(run).toMatchObject({ status: "scheduled_retry", scheduledRetryAt: null, errorCode: "connection_on_hold",
    error: expect.stringMatching(/^New work on this AI account is on hold/) });
  // The first account has nothing to say about them any more.
  if (first === "stays on hold") await f.settings({ onHold: false }).expect(200);
  await f.work(later());
  expect(work.map(t => t.turns())).toEqual([1, 1]);
}, 90_000);

it("waiting work goes over to a person's next default on hold, and starts at its lift or at the default after it", async () => {
  const f = await connection("DDD");
  const [mine, next, third] = [await f.account("Mine", owner), await f.account("Next", owner), await f.account("Third", owner)];
  const choose = (grantId: string) => request(f.app).put(`/api/companies/${f.companyId}/ai-connections/default`).send({ grantId }).expect(200);
  const own = [undefined, { mode: "responsible_user", provider: "anthropic", method: "api_key" }] as const;
  await choose(mine.grantId);
  for (const { connectionId } of [mine, next]) await f.settings({ onHold: true }, connectionId).expect(200);
  const [lifted] = await waiting(f, ["board"], ...own);
  await choose(next.grantId);
  await f.work();
  expect(lifted!.turns()).toBe(0);
  await f.settings({ onHold: false }, next.connectionId).expect(200);
  await f.work();
  expect(lifted!.turns()).toBe(1);
  await f.settings({ onHold: true }, next.connectionId).expect(200);
  const [moved] = await waiting(f, ["board"], ...own);
  await choose(mine.grantId);
  await f.work();
  expect(moved!.turns()).toBe(0);
  await choose(third.grantId);
  await f.work();
  expect(moved!.turns()).toBe(1);
}, 90_000);

it("the work of an account that is gone starts neither after a lift nor when it is already in line, and goes on when the account is connected again", async () => {
  const f = await connection("BCK");
  for (const [away, back] of [
    [() => request(f.app).delete(`/api/tool-connections/${f.connectionId}/grants/${f.grantId}`), async () => { await f.account("Plan", null, f.connectionId); }],
    [() => request(f.app).patch(`/api/tool-connections/${f.connectionId}`).send({ enabled: false }), () => request(f.app).patch(`/api/tool-connections/${f.connectionId}`).send({ enabled: true }).expect(200)],
  ] as const) {
    await f.settings({ onHold: true }).expect(200);
    const [t] = await waiting(f, ["board"]);
    await away().expect(200);
    await f.settings({ onHold: false }).expect(200);
    await f.work(later());
    expect(t!.turns()).toBe(0);
    expect(await t!.settled()).toMatchObject({ status: "scheduled_retry", scheduledRetryAt: null, error: expect.stringContaining("when its agent uses another one") });
    expect(await t!.shown()).toMatchObject({ canRetry: false });
    await back();
    await f.work();
    expect(t!.turns()).toBe(1);
    // Let go by the lift, and already in line for its agent when the account goes.
    await f.settings({ onHold: true }).expect(200);
    const [line] = await waiting(f, ["board"]);
    await f.settings({ onHold: false }).expect(200);
    await f.db.update(heartbeatRuns).set({ status: "queued" }).where(eq(heartbeatRuns.id, (await line!.settled()).id));
    await away().expect(200);
    await f.work(later());
    expect(line!.turns()).toBe(0);
    expect(await line!.settled()).toMatchObject({ status: "scheduled_retry", scheduledRetryAt: null, error: expect.stringContaining("when its agent uses another one") });
    await back();
    await f.work();
    expect(line!.turns()).toBe(1);
  }
}, 90_000);

it("the work of an account whose owner has left says so, and goes on with another one", async () => {
  const f = await connection("LFT", true);
  await request(f.app).patch(`/api/companies/${f.companyId}/ai-connections/${f.connectionId}/settings`).set("X-Member-Of", f.companyId).send({ onHold: true }).expect(200);
  const [t] = await waiting(f, ["board"]);
  const [member] = await f.db.execute(sql`select id from company_memberships where company_id = ${f.companyId} and principal_id = ${other}`);
  await accessService(f.db).archiveMember(f.companyId, String(member!.id));
  expect(await t!.settled()).toMatchObject({ status: "scheduled_retry", scheduledRetryAt: null, error: expect.stringContaining("when its agent uses another one") });
  await t!.move(await f.account("Mine", owner));
  await f.work();
  expect(t!.turns()).toBe(1);
}, 60_000);

it("an old pool choice in a run's context doesn't get it past a hold", async () => {
  const f = await connection("OPC");
  await f.settings({ onHold: true }).expect(200);
  // The run began in a pool. Since then its agent has moved to one fixed account.
  const t = await f.task("board");
  await t.dispatch({ aiRouterTaskKey: t.issueId, aiRouterSelection: { poolId: randomUUID(), memberId: randomUUID(), notes: [],
    binding: { mode: "shared", provider: "anthropic", method: "api_key", ...await f.account("Second") }, runtimeConfig: {} } });
  expect(await t.settled()).toMatchObject({ status: "scheduled_retry", scheduledRetryAt: null, errorCode: "connection_on_hold" });
  expect(t.turns()).toBe(0);
  await f.settings({ onHold: false }).expect(200);
  await f.work();
  expect(t.turns()).toBe(1);
}, 60_000);

it.each(["removed", "disconnected"])("keeps the work of a %s account waiting, says what helps, and starts it on the agent's next account", async how => {
  const f = await connection(how === "removed" ? "RMV" : "DSC");
  const second = await f.account("Second");
  await f.settings({ onHold: true }).expect(200);
  const work = await waiting(f, ["board", "chat"]);
  await request(f.app).delete(`/api/tool-connections/${f.connectionId}${how === "removed" ? "" : `/grants/${f.grantId}`}`).expect(200);
  await f.work(later());
  for (const t of work) expect(await t.settled()).toMatchObject({ status: "scheduled_retry", error: expect.stringContaining("when its agent uses another one") });
  for (const t of work) await t.move(second);
  await f.work();
  expect(work.map(t => t.turns())).toEqual([1, 1]);
}, 90_000);

it("starts waiting work when a person chooses another default account", async () => {
  const f = await connection("DEF");
  const mine = await f.account("Mine", owner), next = await f.account("Next", owner);
  const choose = (grantId: string) => request(f.app).put(`/api/companies/${f.companyId}/ai-connections/default`).send({ grantId }).expect(200);
  await choose(mine.grantId);
  await f.settings({ onHold: true }, mine.connectionId).expect(200);
  const [t] = await waiting(f, ["board"], undefined, { mode: "responsible_user", provider: "anthropic", method: "api_key" });
  await choose(next.grantId);
  await f.work();
  expect(t!.turns()).toBe(1);
}, 60_000);

it.each(["message", "Retry"])("a person's %s checks the account again: held work waits on, other work starts once", async action => {
  const f = await connection(action === "message" ? "MSG" : "RTY");
  const second = await f.account("Second");
  await f.settings({ onHold: true }).expect(200);
  const [held, free] = await waiting(f, ["board", "board"]);
  // The agent uses another account, but nothing told the waiting task.
  await f.db.execute(sql`update agents set runtime_config = jsonb_set(runtime_config, '{aiConnection}',
    (runtime_config->'aiConnection') || ${JSON.stringify(second)}::jsonb) where id = ${free!.agentId}`);
  for (const t of [held!, free!]) await (action === "message" ? t.reply("Please go on") : t.retry());
  await f.work(later());
  expect([held!, free!].map(t => t.turns())).toEqual([0, 1]);
  await f.settings({ onHold: false }).expect(200);
  await f.work();
  expect([held!, free!].map(t => t.turns())).toEqual([1, 1]);
}, 90_000);

it("shows a hold only to those who can lift it, also after an edit", async () => {
  const f = await connection("SEE");
  const theirs = await f.account("Theirs", other);
  await f.settings({ onHold: true }).expect(200);
  await request(f.app).patch(`/api/companies/${f.companyId}/ai-connections/${theirs.connectionId}/settings`)
    .set("X-Member-Of", f.companyId).send({ onHold: true }).expect(200);
  for (const { connectionId } of [f, theirs]) {
    // Refusals are saved in the same place.
    await f.db.execute(sql`update tool_connections set config = config || '{"aiRefusals":{"some-account":{"since":1}}}'::jsonb where id = ${connectionId}`);
    await request(f.app).patch(`/api/tool-connections/${connectionId}`)
      .set(connectionId === theirs.connectionId ? { "X-Member-Of": f.companyId } : {}).send({ name: "Renamed" }).expect(200);
  }
  const pages = [`/api/companies/${f.companyId}/tools/connections`, `/api/tool-connections/${f.connectionId}`,
    `/api/tool-connections/${theirs.connectionId}`, `/api/companies/${f.companyId}/tools/apps/attention`];
  for (const headers of [{}, { "X-Member-Of": f.companyId }] as Record<string, string>[]) for (const page of pages) {
    const { text } = await request(f.app).get(page).set(headers);
    expect(text).not.toMatch(/aiWorkHold|aiRefusals|some-account/);
  }
  const holds = async (headers: Record<string, string>) => Object.fromEntries((await request(f.app)
    .get(`/api/companies/${f.companyId}/ai-connections`).set(headers).expect(200)).body.connections
    .map((account: { id: string; workHold?: unknown }) => [account.id === f.connectionId ? "shared" : "theirs", account.workHold]));
  expect(await holds({})).toEqual({ shared: { by: "Operator", since: expect.any(String) } });
  expect(await holds({ "X-Member-Of": f.companyId })).toEqual({ shared: undefined, theirs: { by: "Second", since: expect.any(String) } });
}, 60_000);

it("keeps the hold when somebody renames the connection at the same moment", async () => {
  const f = await connection("REN");
  let answers: Promise<request.Response[]>;
  await f.db.transaction(async tx => {
    await tx.select().from(toolConnections).where(eq(toolConnections.id, f.connectionId)).for("update");
    const hold = f.settings({ onHold: true }).then(response => response);
    await f.inLine(1);
    // The rename has read the settings without the hold, and writes after it.
    const rename = request(f.app).patch(`/api/tool-connections/${f.connectionId}`).send({ name: "Renamed" }).then(response => response);
    await f.inLine(2);
    answers = Promise.all([hold, rename]);
  });
  expect((await answers!).map(response => response.status)).toEqual([200, 200]);
  const [row] = await f.db.select().from(toolConnections).where(eq(toolConnections.id, f.connectionId));
  expect(row).toMatchObject({ name: "Renamed", config: { aiWorkHold: { by: "Operator" }, ai: { provider: "anthropic" } } });
}, 60_000);

/** The plugin of a connection pool, and what saves a pool of these accounts. */
async function poolPlugin(f: Fixture) {
  const pluginId = randomUUID(), pluginKey = `test.pool-router.${f.companyId}`, worker = "pool-router.mjs";
  const manifest: PaperclipPluginManifestV1 = { id: pluginKey, apiVersion: 1, version: "0.1.0", displayName: "Pool", description: "Pool", author: "Tests",
    categories: ["connector"], capabilities: ["ai.connections.route"], entrypoints: { worker },
    aiConnectionRouter: { name: "AI connection pool", description: "Use saved connections" } };
  await f.db.insert(plugins).values({ id: pluginId, pluginKey, packageName: pluginKey, version: "0.1.0", manifestJson: manifest, status: "ready" });
  await f.workers.startWorker(pluginId, { entrypointPath: fileURLToPath(new URL(`./fixtures/${worker}`, import.meta.url)), manifest, config: {},
    instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, apiVersion: 1, hostHandlers: {} });
  await instanceSettingsService(f.db).updateExperimental({ enableAiConnectionRouters: true });
  const save = async (accounts: { connectionId: string; grantId: string }[], id?: string, expectedRevision?: number) => (await aiConnectionRouterService(f.db, f.workers)
    .save(pluginKey, { companyId: f.companyId, id, expectedRevision, config: { name: "Pool", enabled: true, mode: "round_robin", thresholdPercent: 90,
      members: accounts.map(({ connectionId, grantId }) => ({ id: randomUUID(),
        binding: { mode: "shared" as const, provider: "anthropic" as const, method: "api_key" as const, connectionId, grantId },
        profile: { provider: "acpx" as const, acpxAgent: "claude" as const, model: "claude-sonnet-5" } })) } }, owner)).id;
  return { save };
}

it("a pool with every account on hold gets a free one, and its waiting tasks go on", async () => {
  const f = await connection("PFR");
  const { save } = await poolPlugin(f);
  const second = await f.account("Second");
  const poolId = await save([f, second]);
  const binding = { mode: "router", connectionId: poolId };
  const tied = await f.task("board", undefined, binding);
  await tied.dispatch();
  await f.work();
  expect(tied.turns()).toBe(1);
  for (const { connectionId } of [f, second]) await f.settings({ onHold: true }, connectionId).expect(200);
  await tied.reply("One thing more");
  const [t, other] = await waiting(f, ["board", "chat"], undefined, binding);
  // Another account on hold changes nothing.
  const third = await f.account("Third"), free = await f.account("Free");
  await f.settings({ onHold: true }, third.connectionId).expect(200);
  await save([f, second, third], poolId, 1);
  await f.work();
  expect([t!, other!].map(w => w.turns())).toEqual([0, 0]);
  expect(await t!.settled()).toMatchObject({ status: "scheduled_retry", scheduledRetryAt: null, errorCode: "connection_on_hold" });
  await save([f, second, third, free], poolId, 2);
  await f.work();
  expect([t!, other!].map(w => w.turns())).toEqual([1, 1]);
  // Let go by one lift, a task keeps its turn when that account is held again, because the pool has another one.
  await f.settings({ onHold: true }, free.connectionId).expect(200);
  const [again] = await waiting(f, ["board"], undefined, binding);
  for (const { connectionId } of [free, third]) await f.settings({ onHold: false }, connectionId).expect(200);
  await f.settings({ onHold: true }, free.connectionId).expect(200);
  await f.work();
  expect(again!.turns()).toBe(1);
  // The tied task keeps its account and goes on waiting for it.
  expect(tied.turns()).toBe(1);
  expect((await tied.runs()).find(r => r.status === "scheduled_retry")).toMatchObject({ errorCode: "connection_on_hold", scheduledRetryAt: null });
}, 120_000);

it("an edit of the pool at the moment when a task begins to wait is not missed", async () => {
  const f = await connection("PRC");
  const { save } = await poolPlugin(f);
  const free = await f.account("Free"), poolId = await save([f]);
  await f.settings({ onHold: true }).expect(200);
  const t = await f.task("board", undefined, { mode: "router", connectionId: poolId });
  let saved: Promise<string>;
  await f.db.transaction(async tx => {
    await tx.select().from(toolConnections).where(eq(toolConnections.id, poolId)).for("update");
    saved = save([f, free], poolId, 1);
    await f.inLine(1);
    // The task has looked at the pool as it was, and saves its wait after the edit.
    await t.dispatch();
    await f.inLine(2);
  });
  await saved!;
  await f.heartbeat.drainActiveRunExecutions();
  await f.work();
  expect(t.turns()).toBe(1);
}, 60_000);

it("a due turn follows its new account even if the old one is removed before dispatch", async () => {
  const f = await connection("DUE"), next = await f.account("Second");
  await f.settings({ onHold: true }).expect(200);
  await f.settings({ onHold: true }, next.connectionId).expect(200);
  const [task, chat] = await waiting(f, ["board", "chat"]);
  await f.settings({ onHold: false }).expect(200);
  for (const t of [task!, chat!]) {
    expect((await t.settled()).scheduledRetryAt).not.toBeNull();
    await t.move(next);
  }
  await request(f.app).delete(`/api/tool-connections/${f.connectionId}`).expect(200);
  await f.work(later());
  expect([task!.turns(), chat!.turns()]).toEqual([0, 0]);
  await f.settings({ onHold: false }, next.connectionId).expect(200);
  await f.work(later());
  expect([task!.turns(), chat!.turns()]).toEqual([1, 1]);
}, 90_000);

it("a pinned reply survives a revoke and lift, then resumes only on its own account", async () => {
  const f = await connection("PIN"), otherAccount = await f.account("Second");
  const poolId = await (await poolPlugin(f)).save([f, otherAccount]);
  const task = await f.task("board", undefined, { mode: "router", connectionId: poolId });
  await task.dispatch();
  await f.work();
  const grants = async () => (await task.runs()).filter(r => r.status === "succeeded")
    .map(r => (r.contextSnapshot?.aiConnection as { grantId: string }).grantId);
  expect(await grants()).toEqual([f.grantId]);
  await f.settings({ onHold: true }).expect(200);
  await task.reply("Another question");
  await f.work();
  expect((await task.shown()).canRetry).toBe(false);
  await request(f.app).delete(`/api/tool-connections/${f.connectionId}/grants/${f.grantId}`).expect(200);
  await f.settings({ onHold: false }).expect(200);
  await f.work(later());
  expect(task.turns()).toBe(1);
  await f.account("Plan", null, f.connectionId);
  await f.work(later());
  expect(await grants()).toEqual([f.grantId, f.grantId]);
  expect(task.turns()).toBe(2);
}, 90_000);

it("a pool passes over an account on hold, and a task that is tied to it waits", async () => {
  const f = await connection("POL");
  const second = await f.account("Second"), pool = { id: await (await poolPlugin(f)).save([f, second]) };
  const used = async (t: Work) => (await t.runs()).filter(r => r.status === "succeeded")
    .map(r => (r.contextSnapshot?.aiConnection as { grantId?: string })?.grantId === f.grantId ? "first" : "second");
  const tied = await f.task("board", undefined, { mode: "router", connectionId: pool.id });
  await tied.dispatch();
  await f.work();
  expect(await used(tied)).toEqual(["first"]);
  await f.settings({ onHold: true }).expect(200);
  await tied.reply("One thing more");
  const free = await f.task("board", tied.agentId);
  await free.dispatch();
  await f.work(later());
  expect(await used(tied)).toEqual(["first"]);
  expect((await tied.runs()).find(r => r.status === "scheduled_retry")).toMatchObject({ errorCode: "connection_on_hold", scheduledRetryAt: null });
  expect(await used(free)).toEqual(["second"]);
  // With every account on hold a new task waits too, and any lift frees it.
  await f.settings({ onHold: true }, second.connectionId).expect(200);
  const [none] = await waiting(f, ["board"], tied.agentId);
  await f.settings({ onHold: false }, second.connectionId).expect(200);
  await f.work(later());
  expect(await used(none!)).toEqual(["second"]);
  expect(await used(tied)).toEqual(["first"]);
  await f.settings({ onHold: false }).expect(200);
  await f.work();
  expect(await used(tied)).toEqual(["first", "first"]);
}, 120_000);

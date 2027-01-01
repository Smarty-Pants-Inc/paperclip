// test-budget:allow-standalone-db: the permission change needs exclusive control of the event writer and drain
import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, heartbeatRuns,
  instanceUserRoles, issueComments } from "@paperclipai/db";
import type { ProviderTraceMetadata } from "@paperclipai/shared";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
const a = randomUUID();
const b = randomUUID();
const previousSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
const previousHome = process.env.PAPERCLIP_HOME;

beforeAll(async () => {
  process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
  server = await startRunnerApiTestServer({ humanSessions: true });
  process.env.PAPERCLIP_HOME = server.root;
  for (const id of [a, b]) {
    await server.db.insert(authUsers).values({ id, name: id, email: `${id}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await server.db.insert(instanceUserRoles).values({ userId: id, role: "instance_admin" });
    await server.humanSession(id);
  }
}, 90_000);

afterAll(async () => {
  if (previousSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
  else process.env.PAPERCLIP_AGENT_JWT_SECRET = previousSecret;
  if (previousHome === undefined) delete process.env.PAPERCLIP_HOME;
  else process.env.PAPERCLIP_HOME = previousHome;
  await server?.close();
});

async function api(path: string, method = "GET", data?: unknown, user = a) {
  const response = await fetch(`${server.apiUrl}/api${path}`, {
    method, headers: { cookie: await server.humanSession(user), origin: server.apiUrl, "content-type": "application/json" },
    body: JSON.stringify(data),
  });
  const body = await response.json();
  if (!response.ok) throw new Error(`${method} ${path}: ${response.status} ${body.error}`);
  return body;
}

const waitFor = (ready: () => Promise<boolean>) => expect.poll(ready, { timeout: 30_000 }).toBe(true);
const drain = () => api("/instance/task-drain", "POST", {});
const dispatch = () => api("/instance/task-drain", "DELETE");

// An event writer blocked by this very transaction marks the gap between admission and dispatch.
async function atFirstEvent(start: () => Promise<unknown>, act: () => Promise<void>) {
  await server.db.transaction(async tx => {
    await tx.execute(sql`lock table heartbeat_run_events in share mode`);
    await start();
    await waitFor(async () => (await tx.execute(sql`
      select 1 from pg_locks where relation = 'heartbeat_run_events'::regclass
        and mode = 'RowExclusiveLock' and not granted and pg_backend_pid() = any(pg_blocking_pids(pid))
    `)).length > 0);
    await act();
  });
}

async function setup(on: boolean) {
  const companyId = randomUUID();
  await server.db.insert(companies).values({ id: companyId, name: "Return", defaultResponsibleUserId: a,
    issuePrefix: "T" + companyId.slice(0, 6).toUpperCase(), requireBoardApprovalForNewAgents: false });
  for (const principalId of [a, b]) {
    await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId,
      membershipRole: "owner", status: "active" });
  }
  const command = join(server.root, companyId);
  await writeFile(command, "#!/bin/sh\nexit 0\n", { mode: 0o700 });
  const createAgent = (name: string) => api(`/companies/${companyId}/agents`, "POST", {
    name, adapterType: "process", adapterConfig: { command }, runtimeConfig: { debug: on ? { providerTrace: "raw" } : {} },
  });
  const { id: agentId } = await createAgent("Worker");
  const ready = () => waitFor(async () => (await api(`/agents/${agentId}`)).lifecycleState === "ready");
  await ready();
  const { id: issueId } = await api(`/companies/${companyId}/issues`, "POST", {
    title: "Answer the comments", status: "backlog", assigneeAgentId: agentId,
  });
  const runs = async () => (await server.db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status,
    error: heartbeatRuns.errorCode, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
    .where(eq(heartbeatRuns.agentId, agentId))).map(r => ({ ...r, ids: (r.context?.wakeCommentIds ?? []) as string[] }));
  const comment = async (user: typeof a) => (await api(`/issues/${issueId}/comments`, "POST", { body: "Please reply" }, user)).id as string;
  const wake = (user: typeof a, commentId?: string, trace = true) => api(`/agents/${agentId}/wakeup`, "POST", {
    source: "on_demand", triggerDetail: "manual", reason: trace ? "rerun_with_provider_trace" : "issue_commented",
    payload: { issueId, commentId }, ...(trace ? { debug: { providerTrace: "raw" } } : {}),
  }, user);
  // The ledger's "Rerun with raw trace" names the task, never a message.
  const press = (user: typeof a) => api(`/agents/${agentId}/wakeup`, "POST", { source: "on_demand", triggerDetail: "manual",
    reason: "rerun_with_provider_trace", payload: { issueId, taskId: issueId, taskKey: issueId }, debug: { providerTrace: "raw" } }, user);
  const saved = (id: string) => waitFor(async () => (await server.db.select({ payload: agentWakeupRequests.payload })
    .from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId))).some(({ payload }) => payload?.commentId === id));
  async function queued(during: () => Promise<void>) {
    await atFirstEvent(() => comment(a), async () => { await drain(); await during(); });
    await waitFor(async () => (await runs()).some(r => r.status === "queued"));
    // The first turn is over, so the next event is the waiting run's own.
    await waitFor(async () => (await api("/instance/task-drain")).quiescent);
  }
  async function check(ids: string[], by: string | null) {
    await waitFor(async () => (await runs()).some(r => r.status === "succeeded" && r.ids.includes(ids[0]!)));
    await waitFor(async () => (await api("/instance/task-drain")).quiescent);
    const matches = (await runs()).filter(r => r.status === "succeeded" && r.ids.some(id => ids.includes(id)));
    expect(matches.map(r => r.ids)).toEqual([ids]);
    const run = matches[0]!;
    const traces: ProviderTraceMetadata[] = await api(`/companies/${companyId}/provider-traces?runIds=${run.id}`);
    const activity: Array<{ runId: string; action: string; actorType: string; actorId: string }> =
      await api(`/companies/${companyId}/activity?entityType=heartbeat_run`);
    const audits = activity.filter(x => x.runId === run.id && x.action === "provider_trace.capture_requested")
      .map(x => [x.actorType, x.actorId]);
    const requests = traces.map(t => t.requestedBy);
    console.info("RETURN_PROOF", JSON.stringify({ run: run.id, ids, by, requests, audits }));
    expect.soft(requests).toEqual(by ? [by] : []);
    expect.soft(audits).toEqual(by ? [by === setting ? ["system", "system"] : ["user", by]] : []);
    expect.soft(run.context?.providerTraceRequestedBy ?? null).toBe(by);
  }
  /** "A1": A sends message 1. "A-1": A deletes it. "A!": A presses the button. The agent is busy, so each of them waits. */
  async function play(steps: string, ids: Record<string, string> = {}) {
    for (const [who, what, ...rest] of steps.split(" ")) {
      const user = who === "A" ? a : b;
      if (what === "!") await press(user);
      else if (what === "-") {
        await api(`/issues/${issueId}/comments/${ids[rest[0]!]}`, "DELETE", undefined, user);
        delete ids[rest[0]!];
      } else await saved(ids[what!] = await comment(user));
    }
    return ids;
  }
  const setting = `agent:${agentId}:debug-setting`;
  return { companyId, issueId, agentId, command, createAgent, ready, runs, comment, saved, wake, press, play, queued, check, setting };
}

it.each([
  { request: "A", on: false }, { request: "both", on: false }, { request: "A", on: true },
  { request: "wrong author", on: false }, { request: "ambiguous", on: false },
])("a denied agent note splits the batch: $request, setting on=$on", async ({ request, on }) => {
  const t = await setup(on);
  const sender = await t.createAgent("Sender");
  const [note] = await server.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId,
    authorType: "agent", authorAgentId: sender.id, body: "Agent note" }).returning();
  let first = "", second = "", last = "";
  await t.queued(async () => {
    first = await t.comment(a);
    await t.saved(first);
    if (request === "A" || request === "both") await t.wake(a, first);
    second = await t.comment(b);
    await t.saved(second);
    if (request === "both") await t.wake(b, second);
    if (request === "wrong author") await t.wake(a, second);
    last = await t.comment(a);
    await t.saved(last);
    if (request === "ambiguous") await t.wake(a);
    await t.wake(a, note!.id, false);
  });
  await atFirstEvent(dispatch, async () => {
    await server.db.update(agents).set({ permissions: sql`${agents.permissions} || '{"interactions":{"canReceiveCommentsFromAgents":false}}'::jsonb` })
      .where(eq(agents.id, t.agentId));
  });
  const fallback = on ? t.setting : null;
  await t.check([second], request === "both" ? b : fallback);
  await t.check([first], request === "A" || request === "both" ? a : fallback);
  await t.check([last], fallback);
  const denied = (await t.runs()).filter(r => r.error === "agent_interaction_delivery_denied");
  expect(denied.map(r => r.ids)).toEqual([[first, second, last, note!.id]]);
}, 90_000);

it.each(["same", "other"])("after Pause and Resume the %s author comments; both messages run together", async author => {
  const t = await setup(false);
  // Enable the Pi pre-dispatch Pause rule, retaining the local process as the actual adapter.
  await server.db.update(agents).set({ adapterConfig: { command: t.command, provider: "pi_rpc" } }).where(eq(agents.id, t.agentId));
  let old = "";
  await t.queued(async () => {
    old = await t.comment(a);
    await t.saved(old);
    await t.wake(a);
  });
  await api(`/agents/${t.agentId}/pause`, "POST", {});
  await dispatch();
  await api(`/agents/${t.agentId}/resume`, "POST", {});
  await t.ready();
  const fresh = await t.comment(author === "same" ? a : b);
  await t.check([old, fresh], a);
}, 90_000);

const person: Record<string, string> = { A: a, B: b };
// `apart`: whose trace each message's own run has after a split. Together, the last person who pressed has it.
const rows: Array<{ steps: string; apart: Record<string, "A" | "B" | null>; together?: "B" }> = [
  { steps: "A1 A!", apart: { 1: "A" } },
  { steps: "A1 A2 A!", apart: { 1: null, 2: null } },
  { steps: "A! A1 A2", apart: { 1: null, 2: null } },
  { steps: "A1 A! A2 A!", apart: { 1: "A", 2: null } },
  { steps: "B1 A!", apart: { 1: null } },
  { steps: "A! B1", apart: { 1: null } },
  { steps: "A1 B2 A!", apart: { 1: "A", 2: null } },
  { steps: "A1 A! A2 A-1", apart: { 2: null } },
  { steps: "A! A1 A2 B3", apart: { 1: null, 2: null, 3: null } },
  { steps: "B1 A! A2", apart: { 1: null, 2: null } },
  { steps: "A1 B2 A! B!", together: "B", apart: { 1: "A", 2: "B" } },
];
it.each(rows)("keeps the button's request with the whole batch: $steps", async ({ steps, together = "A" }) => {
  const t = await setup(false);
  let ids: Record<string, string> = {};
  await t.queued(async () => { ids = await t.play(steps); });
  await dispatch();
  await t.check(Object.values(ids), person[together]!);
}, 90_000);

it.each(rows)("gives the button's request only to the presser's one certain message after a split: $steps", async ({ steps, apart }) => {
  const t = await setup(false);
  const sender = await t.createAgent("Sender");
  const [note] = await server.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId,
    authorType: "agent", authorAgentId: sender.id, body: "Agent note" }).returning();
  let ids: Record<string, string> = {};
  await t.queued(async () => {
    ids = await t.play(steps);
    await t.wake(a, note!.id, false);
  });
  await atFirstEvent(dispatch, async () => {
    await server.db.update(agents).set({ permissions: sql`${agents.permissions} || '{"interactions":{"canReceiveCommentsFromAgents":false}}'::jsonb` })
      .where(eq(agents.id, t.agentId));
  });
  for (const [message, by] of Object.entries(apart)) await t.check([ids[message]!], by && person[by]!);
  const denied = (await t.runs()).filter(r => r.error === "agent_interaction_delivery_denied");
  expect(denied.map(r => r.ids)).toEqual([[...Object.values(ids), note!.id]]);
}, 90_000);

it.each<{ before: string; after: string; back?: string; by?: null }>([
  { before: "A1", after: "A!" },
  { before: "A1 A2", after: "A!" },
  { before: "B1", after: "A!" },
  { before: "A1 A2 A!", after: "B3" },
  { before: "B1 A!", after: "B2" },
  // This Pause gives back only the messages of the last person who wrote.
  { before: "B1 A2 A!", after: "B3", back: "2" },
  { before: "A1 B2 A!", after: "B3", back: "2", by: null },
])("keeps the button's request over a Pause and Resume: $before, then $after", async ({ before, after, back, by = a }) => {
  const t = await setup(false);
  await server.db.update(agents).set({ adapterConfig: { command: t.command, provider: "pi_rpc" } }).where(eq(agents.id, t.agentId));
  let ids: Record<string, string> = {};
  await t.queued(async () => { ids = await t.play(before); });
  await api(`/agents/${t.agentId}/pause`, "POST", {});
  await dispatch();
  await drain();
  await api(`/agents/${t.agentId}/resume`, "POST", {});
  await t.ready();
  const together = back ? [ids[back]!] : Object.values(ids);
  if (after === "A!") await t.press(a);
  else together.push(await t.comment(b));
  await dispatch();
  await t.check(together, by);
}, 90_000);

it("does not take an agent's note that the queue refuses for a split", async () => {
  const t = await setup(false);
  const sender = await t.createAgent("Sender");
  const [note] = await server.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId,
    authorType: "agent", authorAgentId: sender.id, body: "Agent note" }).returning();
  let ids: Record<string, string> = {};
  await t.queued(async () => {
    ids = await t.play("B1 A!");
    await t.wake(a, note!.id, false);
  });
  await server.db.update(agents).set({ permissions: sql`${agents.permissions} || '{"interactions":{"canReceiveCommentsFromAgents":false}}'::jsonb` })
    .where(eq(agents.id, t.agentId));
  await dispatch();
  await t.check(Object.values(ids), a);
}, 90_000);

it.each(["older button", "named comment"])("A withdraws the first of two messages after B's request: %s", async kind => {
  const t = await setup(true);
  const ids: Record<string, string> = {};
  await t.queued(async () => {
    await t.play("A1", ids);
    if (kind === "older button") await t.press(b);
    else await t.wake(b, ids["1"]);
    const waiting = sql`${agentWakeupRequests.agentId} = ${t.agentId}
      and ${agentWakeupRequests.status} = 'deferred_issue_execution' and ${agentWakeupRequests.runId} is null`;
    const merged = (count: number) => waitFor(async () =>
      (await server.db.select().from(agentWakeupRequests).where(waiting)).some(r => r.coalescedCount === count));
    await merged(1);
    if (kind === "older button") {
      // Before the update a waiting receipt kept B's name, the setting's source and no request list.
      await server.db.update(agentWakeupRequests).set({
        payload: sql`jsonb_set(${agentWakeupRequests.payload} #- '{_paperclipWakeContext,providerTraceCommentRequests}',
          '{_paperclipWakeContext,providerTraceRequestSource}', '"agent_debug_setting"')`,
      }).where(waiting);
    }
    await api(`/agents/${t.agentId}`, "PATCH", { runtimeConfig: { debug: {} } });
    await t.play("A2", ids);
    await merged(2);
    await t.play("A-1", ids);
  });
  await dispatch();
  await t.check([ids["2"]!], kind === "older button" ? b : null);
}, 90_000);

it.each(["activity", "metadata", "directory"])("continues without a trace or activity on a refused %s write", async fault => {
  const t = await setup(false);
  await drain();
  const { id } = await t.press(a);
  const previous = process.env.PROVIDER_TRACE_BASE_PATH;
  try {
    // Refuse only this new run's insert in the isolated test database, after admission.
    if (fault === "activity") {
      await server.db.execute(sql`alter table activity_log add constraint refuse_capture_activity
        check (run_id <> ${id} or action <> 'provider_trace.capture_requested') not valid`.inlineParams());
    } else if (fault === "metadata") {
      await server.db.execute(sql`alter table provider_trace_records add constraint refuse_capture_metadata
        check (run_id <> ${id}) not valid`.inlineParams());
    } else {
      const dir = join(server.root, "read-only-traces");
      await mkdir(dir, { mode: 0o500 });
      process.env.PROVIDER_TRACE_BASE_PATH = dir;
    }
    await dispatch();
    await waitFor(async () => (await t.runs()).some(r => r.id === id && r.status === "succeeded"));
    await waitFor(async () => (await api("/instance/task-drain")).quiescent);
    const traces = await api(`/companies/${t.companyId}/provider-traces?runIds=${id}`);
    const activity: Array<{ runId: string; action: string }> = await api(`/companies/${t.companyId}/activity?entityType=heartbeat_run`);
    const entries = activity.filter(x => x.runId === id && x.action === "provider_trace.capture_requested");
    console.info("CAPTURE_PROOF", JSON.stringify({ fault, id, traces: traces.length, entries: entries.length }));
    expect(traces).toEqual([]);
    expect(entries).toEqual([]);
  } finally {
    if (previous === undefined) delete process.env.PROVIDER_TRACE_BASE_PATH;
    else process.env.PROVIDER_TRACE_BASE_PATH = previous;
  }
}, 90_000);

it("reports the button's request with the run that takes it, and not on a run that never starts", async () => {
  const t = await setup(false);
  await drain();
  const never = await t.press(a);
  await api(`/heartbeat-runs/${never.id}/cancel`, "POST", {});
  const taken = await t.press(a);
  const message = await t.comment(b);
  await dispatch();
  await t.check([message], a);
  expect((await t.runs()).find(r => r.ids.includes(message))!.id).toBe(taken.id);
  const activity: Array<{ runId: string; action: string }> = await api(`/companies/${t.companyId}/activity?entityType=heartbeat_run`);
  expect(activity.filter(x => x.action === "provider_trace.capture_requested").map(x => x.runId)).toEqual([taken.id]);
}, 90_000);

// test-budget:allow-standalone-db: the permission change needs exclusive control of the event writer and drain
import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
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
  const saved = (id: string) => waitFor(async () => (await server.db.select({ payload: agentWakeupRequests.payload })
    .from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId))).some(({ payload }) => payload?.commentId === id));
  async function queued(during: () => Promise<void>) {
    await atFirstEvent(() => comment(a), async () => { await drain(); await during(); });
    await waitFor(async () => (await runs()).some(r => r.status === "queued"));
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
  const setting = `agent:${agentId}:debug-setting`;
  return { companyId, issueId, agentId, command, createAgent, ready, runs, comment, saved, wake, queued, check, setting };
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
